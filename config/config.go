// Package config loads model-relay server configuration.
//
// Precedence: CLI flags > environment variables > config file > defaults.
package config

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Config is the full server configuration.
type Config struct {
	// Listen is the HTTP listen address, e.g. "127.0.0.1:8397".
	Listen string `json:"listen"`
	// DataDir stores the SQLite database, admin key and state files.
	DataDir string `json:"data_dir"`
	// AdminKey is the bearer key guarding the /admin API. If empty at
	// startup a random key is generated and persisted to <DataDir>/admin.key.
	AdminKey string `json:"admin_key"`
	// MaxAttempts is the maximum number of upstream channels tried per request.
	MaxAttempts int `json:"max_attempts"`
	// BreakerThreshold: consecutive retryable failures before a channel is
	// circuit-opened.
	BreakerThreshold int `json:"breaker_threshold"`
	// BreakerCooldownSec: seconds an open breaker waits before allowing a
	// half-open probe request.
	BreakerCooldownSec int `json:"breaker_cooldown_sec"`
	// LogRetentionDays: request/failure logs older than this are purged
	// (0 = keep forever).
	LogRetentionDays int `json:"log_retention_days"`
	// UpstreamTimeoutSec default per-channel timeout in seconds, with
	// two-phase semantics: it caps (a) waiting for a NON-STREAM upstream's
	// first response bytes (the generation window is unobservable, so this
	// is the only guard there) and (b) nothing else. There is deliberately
	// NO overall request/stream cap — as long as the upstream keeps
	// producing output, the request is never aborted by a timeout.
	UpstreamTimeoutSec int `json:"upstream_timeout_sec"`
	// UpstreamIdleTimeoutSec caps the silent gap between two consecutive
	// pieces of data once a response started (streaming frames or
	// non-stream body chunks); it also caps waiting for a STREAMING
	// upstream's response headers, which should arrive immediately.
	// Detectable "no output" is therefore judged fast (default 30s)
	// instead of waiting the full channel timeout. 0 disables it.
	UpstreamIdleTimeoutSec int `json:"upstream_idle_timeout_sec"`
	// InitialConcurrency 每个渠道×模型并发槽的初始上限。渠道×模型的
	// 实际并发上限由调度器 AIMD 自动学习（429 → -1，成功且饱和 → +1）。
	InitialConcurrency int `json:"initial_concurrency"`
	// MaxConcurrency 渠道×模型并发上限的自适应封顶。
	MaxConcurrency int `json:"max_concurrency"`
	// QueueWaitSec 全部候选渠道并发满载/TPM 配额等待时，请求排队等待的
	// 最长秒数；超时返回 429（congested，未触达上游）。0 = 不排队。
	// 默认 65s：TPM 是分钟级滚动窗口，需要等满一个窗口才能确认无可用容量
	// （15s 会在窗口尚未滑出时误判为不可用 → 大量 congested）。
	QueueWaitSec int `json:"queue_wait_sec"`
	// RateLimitCooldownSec 渠道×模型收到上游 429 后的槽位冷却秒数：
	// 冷却期内该渠道×模型不接新请求（把请求让给空闲渠道）。
	RateLimitCooldownSec int `json:"rate_limit_cooldown_sec"`
	// SpendLimitCooldownSec 限费（上游 402/420 额度用尽）后的槽位冷却
	// 秒数（默认 120s）。402/420 多为“当日费用/额度”类限制，短时间不会
	// 自愈；冷却 2 分钟把请求让给其他渠道，避免每 10s 反复命中同一个耗尽
	// 源。只冷却，不熔断、不判不可用。0 = 跟随 rate_limit_cooldown_sec。
	// 注意：无论冷却多久，上游返回的原始错误（状态码/响应体/响应头）始终
	// 原样透传，不做改写。
	SpendLimitCooldownSec int `json:"spend_limit_cooldown_sec"`
	// SchedulerRecentSec 并发调度页只展示「最近 1 小时内被请求过」的
	// 渠道×模型槽位（长期无请求的不在界面占位）；处于有负载/冷却中的
	// 槽位无论多久都会展示。0 = 展示全部历史槽位。
	SchedulerRecentSec int `json:"scheduler_recent_sec"`
	// DefaultTPM 渠道未单独配置 tpm_limit（=0）时的自动 TPM 起始值：
	// 默认 3；运行中由调度器根据成功/429 自适应升降，硬上限取
	// MaxConcurrency*4。渠道显式 tpm_limit>0 时使用固定上限；
	// 全局 0 = 全部不限。
	DefaultTPM int `json:"default_tpm"`
	// AutoImportClaude scans ~/.claude/settings*.json at startup and
	// upserts one anthropic channel per upstream found there.
	AutoImportClaude bool `json:"auto_import_claude"`
	// ClaudeDir overrides the Claude Code config directory
	// (defaults to ~/.claude).
	ClaudeDir string `json:"claude_dir"`
}

func Defaults() *Config {
	return &Config{
		Listen:             "127.0.0.1:8397",
		DataDir:            "./data",
		AdminKey:           "",
		MaxAttempts:        3,
		BreakerThreshold:   3,
		BreakerCooldownSec: 30,
		LogRetentionDays:   30,
		UpstreamTimeoutSec: 120,
		// 流式上游停流/无响应头属于"可检测的无输出"，30s 内无任何数据
		// 即判失败；Anthropic 思考期间会发 ping 事件保活，正常生成不受影响。
		UpstreamIdleTimeoutSec: 30,
		// 渠道×模型并发调度：初始 2、封顶 16、排队 65s（覆盖 TPM 分钟窗口）、
		// 429 冷却 5s
		InitialConcurrency:   2,
		MaxConcurrency:       16,
		QueueWaitSec:         65,
		RateLimitCooldownSec: 5,
		// 限费冷却 120s：402/420 通常是当日额度类限制，2 分钟内不再重试
		// 同一耗尽源；瞬时故障退避上限取 breaker 冷却 30s
		SpendLimitCooldownSec: 120,
		// 并发调度页默认只展示最近 1 小时有请求的槽位
		SchedulerRecentSec: 3600,
		// TPM 自动：渠道未配置 tpm_limit 时从 3 请求/分钟起步，
		// 运行中自适应升降（显式 tpm_limit 的渠道按配置固定上限）
		DefaultTPM:       3,
		AutoImportClaude: false, // 仅通过管理台按钮手动导入，启动不自动执行
		ClaudeDir:        "",
	}
}

// Load parses flags, env and the config file and returns the final config.
func Load(args []string) (*Config, error) {
	cfg := Defaults()

	fs := flag.NewFlagSet("model-relay", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	cfgPath := fs.String("config", "", "path to config.json")
	listen := fs.String("listen", "", "http listen address")
	dataDir := fs.String("data-dir", "", "data directory (sqlite db, admin key)")
	adminKey := fs.String("admin-key", "", "admin API bearer key (generated if empty)")
	claudeDir := fs.String("claude-dir", "", "Claude Code config dir (default ~/.claude)")
	noImport := fs.Bool("no-claude-import", false, "disable ~/.claude auto import")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	if *cfgPath == "" {
		if v := os.Getenv("RELAY_CONFIG"); v != "" {
			*cfgPath = v
		}
	}
	if *cfgPath != "" {
		raw, err := os.ReadFile(*cfgPath)
		if err != nil {
			return nil, fmt.Errorf("read config: %w", err)
		}
		if err := json.Unmarshal(raw, cfg); err != nil {
			return nil, fmt.Errorf("parse config %s: %w", *cfgPath, err)
		}
	}

	// Environment overrides.
	if v := os.Getenv("RELAY_LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("RELAY_DATA_DIR"); v != "" {
		cfg.DataDir = v
	}
	if v := os.Getenv("RELAY_ADMIN_KEY"); v != "" {
		cfg.AdminKey = v
	}
	if v := os.Getenv("RELAY_CLAUDE_DIR"); v != "" {
		cfg.ClaudeDir = v
	}

	// Flag overrides.
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
	}
	if *adminKey != "" {
		cfg.AdminKey = *adminKey
	}
	if *claudeDir != "" {
		cfg.ClaudeDir = *claudeDir
	}
	if *noImport {
		cfg.AutoImportClaude = false
	}

	cfg.DataDir = strings.TrimSpace(cfg.DataDir)
	if cfg.DataDir == "" {
		cfg.DataDir = "./data"
	}
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 1
	}
	if cfg.BreakerThreshold < 1 {
		cfg.BreakerThreshold = 1
	}
	if cfg.BreakerCooldownSec < 1 {
		cfg.BreakerCooldownSec = 1
	}
	if cfg.UpstreamTimeoutSec < 1 {
		cfg.UpstreamTimeoutSec = 120
	}
	if cfg.UpstreamIdleTimeoutSec < 0 {
		cfg.UpstreamIdleTimeoutSec = 0
	}
	if cfg.InitialConcurrency < 1 {
		cfg.InitialConcurrency = 2
	}
	if cfg.MaxConcurrency < cfg.InitialConcurrency {
		cfg.MaxConcurrency = cfg.InitialConcurrency
	}
	if cfg.QueueWaitSec < 0 {
		cfg.QueueWaitSec = 0
	}
	if cfg.RateLimitCooldownSec < 0 {
		cfg.RateLimitCooldownSec = 0
	}
	if cfg.DefaultTPM < 0 {
		cfg.DefaultTPM = 0
	}
	if cfg.SpendLimitCooldownSec < 0 {
		cfg.SpendLimitCooldownSec = 0
	}
	if cfg.SchedulerRecentSec < 0 {
		cfg.SchedulerRecentSec = 0
	}
	cfg.ClaudeDir = strings.TrimSpace(cfg.ClaudeDir)
	return cfg, nil
}

// ResolvedClaudeDir returns the effective Claude config directory.
func (c *Config) ResolvedClaudeDir() string {
	if c.ClaudeDir != "" {
		return c.ClaudeDir
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".claude")
}

// DBPath is the SQLite database location inside DataDir.
func (c *Config) DBPath() string {
	return filepath.Join(c.DataDir, "relay.db")
}

// AdminKeyPath is where a generated admin key is persisted.
func (c *Config) AdminKeyPath() string {
	return filepath.Join(c.DataDir, "admin.key")
}
