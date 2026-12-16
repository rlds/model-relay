// Package relay 是 model-relay 的统一门面：单机版（SQLite + 本地调度）与
// server 内嵌版（MySQL + 多实例共享状态）都通过 Service 装配同一份 relay
// 核心代码。
//
// 单一状态源：StateMode 在装配期二选一，禁止“本地内存 + 共享状态”叠加。
package relay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"
	"time"

	relayapi "github.com/rlds/model-relay/api"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
)

// StateMode 决定调度/熔断状态源。
type StateMode int

const (
	// StateLocal 纯进程内状态（单机版语义；单实例部署）。
	StateLocal StateMode = iota
	// StateShared 使用 store 实现的 MySQL 共享状态（多实例 active-active）。
	StateShared
)

// Options 是 Service 装配参数；由两个宿主的 adapter 分别提供。
type Options struct {
	// Settings 配置来源（server: system_configs；单机版: config.json 适配器）。
	Settings SettingsProvider
	// OpenStore 打开数据存储（server: OpenMySQLExisting；单机版: OpenSQLite）。
	OpenStore func(ctx context.Context) (*store.Store, error)
	// StateMode 状态模式：Local 或 Shared。Shared 时把同一个 Store 同时作为
	// state.Shared 注入 Gateway（运维上即“共享表是唯一全局状态源”）。
	StateMode StateMode
	// InstanceID 多实例标识；为空时自动生成。Local 模式不写心跳。
	InstanceID string
	// Version 实例版本（写入心跳，便于排障）。
	Version string
	// HeartbeatEvery 心跳/租约清理周期；<=0 默认 30s，仅 Shared 模式生效。
	HeartbeatEvery time.Duration
	// MaintenanceEvery 日志保留期清理周期；<=0 默认 1h。
	MaintenanceEvery time.Duration
	// AsyncFailureLogs 为 true 时故障日志异步批量写（server 多实例默认；
	// 单机版默认同步，保证失败记录立即可查）。
	AsyncFailureLogs bool
	// RequireIntegration 为 true 时额外校验 server 集成字段
	// （public_base_url / token_encryption_key）；单机版保持 false。
	RequireIntegration bool
	// Logger 日志器；为空用 slog.Default()。
	Logger *slog.Logger
}

// Service 是 relay 生命周期入口。
type Service struct {
	opts Options
	log  *slog.Logger

	mu       sync.RWMutex
	active   bool
	st       *store.Store
	gw       *gateway.Gateway
	api      *relayapi.Server
	adminKey string
	cfg      Settings

	// reloadMu 串行化 Reload，避免并发打开 store/重建数据面。
	reloadMu sync.Mutex

	// 后台维护（日志保留期清理）生命周期。
	maintenanceStart sync.Once
	maintenanceOnce  sync.Once
	maintenanceStop  chan struct{}

	instanceID    string
	startedAt     string
	heartbeat     sync.Once
	heartbeatStop chan struct{}
}

// NewService 创建 Service（不打开存储，需调用 Init）。
func NewService(opts Options) *Service {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	id := opts.InstanceID
	if id == "" {
		id = newInternalAdminKey()
	}
	return &Service{
		opts:            opts,
		log:             opts.Logger,
		maintenanceStop: make(chan struct{}),
		heartbeatStop:   make(chan struct{}),
		instanceID:      id,
		startedAt:       time.Now().UTC().Format(time.RFC3339),
	}
}

// InstanceID 返回本实例标识（单机版也可用于日志）。
func (s *Service) InstanceID() string { return s.instanceID }

// Enabled 返回数据面当前是否可用。
func (s *Service) Enabled() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.active
}

// Store 返回当前 relay store；未启用/未初始化时返回 nil。
func (s *Service) Store() *store.Store {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.st
}

// Settings 返回最近一次生效的 relay 运行配置。
func (s *Service) Settings() Settings {
	if s == nil {
		return DefaultSettings()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// Init 在配置 enabled 时打开存储并建立 gateway/API；未启用时保持数据面 503。
func (s *Service) Init(ctx context.Context) error {
	cfg, err := s.opts.Settings.RelaySettings(ctx)
	if err != nil {
		return err
	}
	if !cfg.Enabled {
		return nil
	}
	if err := s.validate(cfg); err != nil {
		return err
	}
	st, err := s.openStore(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.st = st
	s.cfg = cfg
	s.buildLocked(cfg)
	s.mu.Unlock()
	s.startMaintenance()
	s.startHeartbeat()
	return nil
}

// validate 执行通用校验，server 模式下追加集成字段校验。
func (s *Service) validate(cfg Settings) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if s.opts.RequireIntegration {
		return cfg.ValidateIntegration()
	}
	return nil
}

// openStore 调用宿主的存储打开函数。
func (s *Service) openStore(ctx context.Context) (*store.Store, error) {
	if s.opts.OpenStore == nil {
		return nil, fmt.Errorf("relay: OpenStore 未配置")
	}
	st, err := s.opts.OpenStore(ctx)
	if err != nil {
		return nil, err
	}
	// 用量统计日期口径一次性重建（幂等，失败仅告警）。
	if err := st.RebuildUsageStatsLocal(); err != nil {
		s.log.Warn("模型中转用量统计本地日重建失败", "error", err)
	}
	return st, nil
}

// buildLocked 创建 gateway + API（调用方持锁）。
func (s *Service) buildLocked(cfg Settings) {
	rc := configFromSettings(cfg)
	if s.opts.StateMode == StateShared {
		// server 内嵌形态：内部 admin key 由 Service 生成，调用方（主站）
		// 完成鉴权后由 ServeAdmin 注入；不暴露给前端。
		if s.adminKey == "" {
			s.adminKey = newInternalAdminKey()
		}
		rc.AdminKey = s.adminKey
	}
	gw := gateway.New(s.st, rc, s.log)
	if s.opts.AsyncFailureLogs {
		gw.EnableAsyncFailureLogs()
	}
	if s.opts.StateMode == StateShared {
		// *store.Store 实现 state.Shared（MySQL 共享表）。
		gw.Shared = s.st
		gw.InstanceID = s.instanceID
	}
	srv := relayapi.NewServer(rc, s.st, gw, s.log)
	if s.opts.StateMode == StateShared {
		// 多实例：管理面实时槽位以共享表为全局事实源。
		srv.SetSharedSnapshot(s.st)
	}
	s.gw, s.api, s.adminKey, s.active = gw, srv, rc.AdminKey, true
}

// Reload 重新读取配置并热更新数据面。
//
// 语义：
//   - enabled=false：数据面立即 503；store/gateway 保留，重新启用时复用；
//   - 启动时 disabled、之后开启：通过 OpenStore 热打开存储（server 无需重启）；
//   - 数据面参数未变化：只刷新 active，不重建，避免清空 AIMD/熔断学习值；
//   - 数据面参数变化：重建 gateway/API（复用 store 与内部 admin key）。
func (s *Service) Reload(ctx context.Context) error {
	cfg, err := s.opts.Settings.RelaySettings(ctx)
	if err != nil {
		return err
	}
	if err := s.validate(cfg); err != nil {
		s.mu.Lock()
		s.active = false
		s.mu.Unlock()
		return err
	}

	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()

	if !cfg.Enabled {
		s.mu.Lock()
		s.cfg = cfg
		s.active = false
		s.mu.Unlock()
		s.log.Info("模型中转已禁用，数据面返回 503", "public_base_url", cfg.PublicBaseURL)
		return nil
	}

	s.mu.RLock()
	st := s.st
	s.mu.RUnlock()
	if st == nil {
		opened, oerr := s.openStore(ctx)
		if oerr != nil {
			s.mu.Lock()
			s.cfg, s.active = cfg, false
			s.mu.Unlock()
			return fmt.Errorf("模型中转启用失败，无法打开 store: %w", oerr)
		}
		s.mu.Lock()
		if s.st == nil {
			s.st = opened
			st = opened
			opened = nil
		} else {
			st = s.st
		}
		s.mu.Unlock()
		if opened != nil {
			_ = opened.Close()
		}
	}

	s.mu.Lock()
	prevRC, nextRC := configFromSettings(s.cfg), configFromSettings(cfg)
	prevRC.LogRetentionDays, nextRC.LogRetentionDays = 0, 0
	unchanged := s.api != nil && *prevRC == *nextRC
	s.cfg = cfg
	if unchanged {
		s.active = true
		s.mu.Unlock()
		s.startMaintenance()
		s.startHeartbeat()
		return nil
	}

	oldGW := s.gw
	s.buildLocked(cfg)
	s.mu.Unlock()

	s.startMaintenance()
	s.startHeartbeat()
	if oldGW != nil {
		// 热更新替换时先冲刷异步故障日志再关闭连接池。
		oldGW.FlushFailureLogs(2 * time.Second)
		oldGW.Close()
	}
	s.log.Info("模型中转配置已热更新",
		"enabled", cfg.Enabled, "public_base_url", cfg.PublicBaseURL,
		"max_attempts", cfg.MaxAttempts, "initial_concurrency", cfg.InitialConcurrency,
		"max_concurrency", cfg.MaxConcurrency)
	return nil
}

// newInternalAdminKey 生成内部管理密钥（不对外暴露；管理请求由 ServeAdmin
// 注入，单机版则由宿主的 admin key 直接鉴权）。
func newInternalAdminKey() string {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("relay-internal-%d", time.Now().UnixNano())
	}
	return "relay-internal-" + hex.EncodeToString(buf)
}

// startMaintenance 启动日志保留期清理循环（幂等）。
func (s *Service) startMaintenance() {
	if s == nil || s.maintenanceStop == nil {
		return
	}
	every := s.opts.MaintenanceEvery
	if every <= 0 {
		every = time.Hour
	}
	s.maintenanceStart.Do(func() {
		go func() {
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				select {
				case <-s.maintenanceStop:
					return
				case <-t.C:
					s.purgeOldLogs()
				}
			}
		}()
	})
}

// startHeartbeat 每 30 秒写实例心跳并清理过期租约；仅共享状态模式生效。
func (s *Service) startHeartbeat() {
	if s == nil || s.heartbeatStop == nil || s.opts.StateMode != StateShared {
		return
	}
	every := s.opts.HeartbeatEvery
	if every <= 0 {
		every = 30 * time.Second
	}
	version := s.opts.Version
	if version == "" {
		version = "embedded"
	}
	s.heartbeat.Do(func() {
		go func() {
			t := time.NewTicker(every)
			defer t.Stop()
			write := func() {
				s.mu.RLock()
				st, active := s.st, s.active
				s.mu.RUnlock()
				if st == nil || !active {
					return
				}
				_ = st.UpsertInstanceHeartbeat(&store.InstanceHeartbeat{
					InstanceID: s.instanceID, StartedAt: s.startedAt,
					Version: version, Ready: true,
				})
				_, _ = st.CleanupExpiredSchedulerLeases(context.Background(), 200)
			}
			write()
			for {
				select {
				case <-s.heartbeatStop:
					return
				case <-t.C:
					write()
				}
			}
		}()
	})
}

// purgeOldLogs 按当前配置的保留天数清理过期请求/故障日志。
func (s *Service) purgeOldLogs() {
	s.mu.RLock()
	st, days, active := s.st, s.cfg.LogRetentionDays, s.active
	s.mu.RUnlock()
	if st == nil || !active || days <= 0 {
		return
	}
	n, err := st.PurgeOldLogs(days)
	if err != nil {
		s.log.Warn("模型中转清理旧日志失败", "days", days, "err", err)
		return
	}
	if n > 0 {
		s.log.Info("模型中转清理旧日志", "days", days, "rows", n)
	}
}

// Stop 停止后台维护/心跳循环（幂等；Close 会调用）。
func (s *Service) Stop() {
	if s == nil {
		return
	}
	if s.maintenanceStop != nil {
		s.maintenanceOnce.Do(func() { close(s.maintenanceStop) })
	}
	// 心跳 stop 可能未启动；直接关闭通道同样幂等。
	select {
	case <-s.heartbeatStop:
	default:
		close(s.heartbeatStop)
	}
}

// StartConfigWatcher 每 30 秒 Reload 一次，支持 enabled/参数热更新。
func (s *Service) StartConfigWatcher(ctx context.Context) {
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := s.Reload(ctx); err != nil {
					s.log.Warn("模型中转配置热更新失败", "err", err)
				}
			}
		}
	}()
}
