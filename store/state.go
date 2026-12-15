package store

// 多实例共享状态（任务书 §4.2.1/§4.2.2）的最小 CRUD：
//   scheduler_state / scheduler_leases / breaker_state /
//   rate_limit_state / instance_heartbeat
//
// R1 只提供持久化读写；原子抢占、AIMD、熔断半开探测、崩溃清理的并发正确性
// 由 R11 的 state/** 在这些表上实现（短事务 + SELECT ... FOR UPDATE +
// 死锁重试）。时间字段统一 RFC3339 UTC 字符串，窗口/过期比较用 UTC。
//
// 表名不带前缀，由 mysql.go 的方言适配层翻译成 model_relay_*。

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// SchedulerState 单 (channel_id, model) 的调度/并发共享状态。
type SchedulerState struct {
	ChannelID        int64  `json:"channel_id"`
	Model            string `json:"model"`
	Inflight         int    `json:"inflight"`
	Limit            int    `json:"limit"` // DB 列 limit_（规避 LIMIT 关键字）
	Successes        int64  `json:"successes"`
	Failures         int64  `json:"failures"`
	RateLimitedUntil string `json:"rate_limited_until,omitempty"`
	LastIncreaseAt   string `json:"last_increase_at,omitempty"`
	UpdatedAt        string `json:"updated_at"`
}

// SchedulerLease 每请求租约：实例崩溃后由 expires_at 清理兜底，避免 inflight 泄漏。
type SchedulerLease struct {
	LeaseID    string `json:"lease_id"`
	ChannelID  int64  `json:"channel_id"`
	Model      string `json:"model"`
	InstanceID string `json:"instance_id"`
	AcquiredAt string `json:"acquired_at"`
	ExpiresAt  string `json:"expires_at"`
	ReleasedAt string `json:"released_at,omitempty"`
}

// BreakerState 单 (channel_id, model) 熔断状态。
type BreakerState struct {
	ChannelID           int64  `json:"channel_id"`
	Model               string `json:"model"`
	State               string `json:"state"` // closed|open|half_open
	ConsecutiveFailures int    `json:"consecutive_failures"`
	OpenUntil           string `json:"open_until,omitempty"`
	ProbeLeaseUntil     string `json:"probe_lease_until,omitempty"`
	UpdatedAt           string `json:"updated_at"`
}

// RateLimitState 分钟窗口限流计数。
type RateLimitState struct {
	ChannelID    int64  `json:"channel_id"`
	Model        string `json:"model"`
	WindowStart  string `json:"window_start"`
	RequestCount int    `json:"request_count"`
	Limit        int    `json:"limit"` // DB 列 limit_
}

// InstanceHeartbeat 实例心跳（管理台识别僵尸实例，不参与正确性判断）。
type InstanceHeartbeat struct {
	InstanceID string `json:"instance_id"`
	StartedAt  string `json:"started_at"`
	LastSeenAt string `json:"last_seen_at"`
	Version    string `json:"version"`
	Ready      bool   `json:"ready"`
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func scanNullString(v sql.NullString) string {
	if !v.Valid {
		return ""
	}
	return v.String
}

// GetSchedulerState 读取调度状态；不存在返回 ErrNotFound。
func (s *Store) GetSchedulerState(channelID int64, model string) (*SchedulerState, error) {
	var st SchedulerState
	var rlu, lia sql.NullString
	err := s.db.QueryRow(`SELECT channel_id,model,inflight,limit_,successes,failures,
		rate_limited_until,last_increase_at,updated_at FROM scheduler_state
		WHERE channel_id=? AND model=?`, channelID, model).
		Scan(&st.ChannelID, &st.Model, &st.Inflight, &st.Limit, &st.Successes, &st.Failures,
			&rlu, &lia, &st.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	st.RateLimitedUntil, st.LastIncreaseAt = scanNullString(rlu), scanNullString(lia)
	return &st, nil
}

// UpsertSchedulerState 写入/更新调度状态（R11 负责在事务内做原子增减）。
func (s *Store) UpsertSchedulerState(st *SchedulerState) error {
	if st == nil || st.Model == "" {
		return fmt.Errorf("scheduler state incomplete")
	}
	if st.UpdatedAt == "" {
		st.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	_, err := s.db.Exec(`INSERT INTO scheduler_state
		(channel_id,model,inflight,limit_,successes,failures,rate_limited_until,last_increase_at,updated_at)
		VALUES(?,?,?,?,?,?,?,?,?)
		ON CONFLICT(channel_id, model) DO UPDATE SET
		 inflight=excluded.inflight, limit_=excluded.limit_,
		 successes=excluded.successes, failures=excluded.failures,
		 rate_limited_until=excluded.rate_limited_until, last_increase_at=excluded.last_increase_at,
		 updated_at=excluded.updated_at`,
		st.ChannelID, st.Model, st.Inflight, st.Limit, st.Successes, st.Failures,
		nullIfEmpty(st.RateLimitedUntil), nullIfEmpty(st.LastIncreaseAt), st.UpdatedAt)
	return err
}

// CreateSchedulerLease 写入一条 active 租约（调用方在事务内与 inflight+1 一起提交）。
func (s *Store) CreateSchedulerLease(lease *SchedulerLease) error {
	if lease == nil || lease.LeaseID == "" || lease.Model == "" {
		return fmt.Errorf("scheduler lease incomplete")
	}
	if lease.AcquiredAt == "" {
		lease.AcquiredAt = now()
	}
	_, err := s.db.Exec(`INSERT INTO scheduler_leases
		(lease_id,channel_id,model,instance_id,acquired_at,expires_at,released_at)
		VALUES(?,?,?,?,?,?,NULL)`,
		lease.LeaseID, lease.ChannelID, lease.Model, lease.InstanceID, lease.AcquiredAt, lease.ExpiresAt)
	return err
}

// ReleaseSchedulerLease 标记租约已释放；幂等（重复释放只影响 1 次）。
// 返回是否本次真正释放（false = 已释放/不存在）。
func (s *Store) ReleaseSchedulerLease(leaseID string) (bool, error) {
	res, err := s.db.Exec(`UPDATE scheduler_leases SET released_at=?
		WHERE lease_id=? AND released_at IS NULL`, now(), leaseID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// GetSchedulerLease 读取一条租约；不存在返回 ErrNotFound。
func (s *Store) GetSchedulerLease(leaseID string) (*SchedulerLease, error) {
	var l SchedulerLease
	var rel sql.NullString
	err := s.db.QueryRow(`SELECT lease_id,channel_id,model,instance_id,acquired_at,expires_at,released_at
		FROM scheduler_leases WHERE lease_id=?`, leaseID).
		Scan(&l.LeaseID, &l.ChannelID, &l.Model, &l.InstanceID, &l.AcquiredAt, &l.ExpiresAt, &rel)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	l.ReleasedAt = scanNullString(rel)
	return &l, nil
}

// ListExpiredSchedulerLeases 列出未释放且已过期的租约（崩溃恢复清理用）。
func (s *Store) ListExpiredSchedulerLeases(limit int) ([]*SchedulerLease, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.db.Query(`SELECT lease_id,channel_id,model,instance_id,acquired_at,expires_at,released_at
		FROM scheduler_leases
		WHERE released_at IS NULL AND expires_at < ?
		ORDER BY expires_at ASC LIMIT ?`, now(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*SchedulerLease
	for rows.Next() {
		var l SchedulerLease
		var rel sql.NullString
		if err := rows.Scan(&l.LeaseID, &l.ChannelID, &l.Model, &l.InstanceID,
			&l.AcquiredAt, &l.ExpiresAt, &rel); err != nil {
			return nil, err
		}
		l.ReleasedAt = scanNullString(rel)
		out = append(out, &l)
	}
	return out, rows.Err()
}

// GetBreakerState 读取熔断状态；不存在返回 ErrNotFound（调用方视为 closed）。
func (s *Store) GetBreakerState(channelID int64, model string) (*BreakerState, error) {
	var b BreakerState
	var openUntil, probe sql.NullString
	err := s.db.QueryRow(`SELECT channel_id,model,state,consecutive_failures,open_until,
		probe_lease_until,updated_at FROM breaker_state WHERE channel_id=? AND model=?`,
		channelID, model).
		Scan(&b.ChannelID, &b.Model, &b.State, &b.ConsecutiveFailures, &openUntil, &probe, &b.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	b.OpenUntil, b.ProbeLeaseUntil = scanNullString(openUntil), scanNullString(probe)
	return &b, nil
}

// UpsertBreakerState 写入/更新熔断状态（半开探测租约的原子抢占由 R11 实现）。
func (s *Store) UpsertBreakerState(b *BreakerState) error {
	if b == nil || b.Model == "" {
		return fmt.Errorf("breaker state incomplete")
	}
	if b.State == "" {
		b.State = "closed"
	}
	if b.UpdatedAt == "" {
		b.UpdatedAt = now()
	}
	_, err := s.db.Exec(`INSERT INTO breaker_state
		(channel_id,model,state,consecutive_failures,open_until,probe_lease_until,updated_at)
		VALUES(?,?,?,?,?,?,?)
		ON CONFLICT(channel_id, model) DO UPDATE SET
		 state=excluded.state, consecutive_failures=excluded.consecutive_failures,
		 open_until=excluded.open_until, probe_lease_until=excluded.probe_lease_until,
		 updated_at=excluded.updated_at`,
		b.ChannelID, b.Model, b.State, b.ConsecutiveFailures,
		nullIfEmpty(b.OpenUntil), nullIfEmpty(b.ProbeLeaseUntil), b.UpdatedAt)
	return err
}

// GetRateLimitState 读取某分钟窗口的限流计数；不存在返回 ErrNotFound。
func (s *Store) GetRateLimitState(channelID int64, model, windowStart string) (*RateLimitState, error) {
	var r RateLimitState
	err := s.db.QueryRow(`SELECT channel_id,model,window_start,request_count,limit_
		FROM rate_limit_state WHERE channel_id=? AND model=? AND window_start=?`,
		channelID, model, windowStart).
		Scan(&r.ChannelID, &r.Model, &r.WindowStart, &r.RequestCount, &r.Limit)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// UpsertRateLimitState 写入/替换窗口计数（原子递增由 R11 用 UPDATE ... +1 实现）。
func (s *Store) UpsertRateLimitState(r *RateLimitState) error {
	if r == nil || r.Model == "" || r.WindowStart == "" {
		return fmt.Errorf("rate limit state incomplete")
	}
	_, err := s.db.Exec(`INSERT INTO rate_limit_state
		(channel_id,model,window_start,request_count,limit_) VALUES(?,?,?,?,?)
		ON CONFLICT(channel_id, model, window_start) DO UPDATE SET
		 request_count=excluded.request_count, limit_=excluded.limit_`,
		r.ChannelID, r.Model, r.WindowStart, r.RequestCount, r.Limit)
	return err
}

// UpsertInstanceHeartbeat 写入/刷新实例心跳。
func (s *Store) UpsertInstanceHeartbeat(h *InstanceHeartbeat) error {
	if h == nil || h.InstanceID == "" {
		return fmt.Errorf("instance heartbeat incomplete")
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	if h.StartedAt == "" {
		h.StartedAt = ts
	}
	h.LastSeenAt = ts
	_, err := s.db.Exec(`INSERT INTO instance_heartbeat
		(instance_id,started_at,last_seen_at,version,ready) VALUES(?,?,?,?,?)
		ON CONFLICT(instance_id) DO UPDATE SET
		 last_seen_at=excluded.last_seen_at, version=excluded.version, ready=excluded.ready`,
		h.InstanceID, h.StartedAt, h.LastSeenAt, h.Version, boolInt(h.Ready))
	return err
}

// GetInstanceHeartbeat 读取实例心跳；不存在返回 ErrNotFound。
func (s *Store) GetInstanceHeartbeat(instanceID string) (*InstanceHeartbeat, error) {
	var h InstanceHeartbeat
	var ready int
	err := s.db.QueryRow(`SELECT instance_id,started_at,last_seen_at,version,ready
		FROM instance_heartbeat WHERE instance_id=?`, instanceID).
		Scan(&h.InstanceID, &h.StartedAt, &h.LastSeenAt, &h.Version, &ready)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	h.Ready = ready != 0
	return &h, nil
}

// ListInstanceHeartbeats 列出所有实例心跳（管理台排障）。
func (s *Store) ListInstanceHeartbeats() ([]*InstanceHeartbeat, error) {
	rows, err := s.db.Query(`SELECT instance_id,started_at,last_seen_at,version,ready
		FROM instance_heartbeat ORDER BY last_seen_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*InstanceHeartbeat
	for rows.Next() {
		var h InstanceHeartbeat
		var ready int
		if err := rows.Scan(&h.InstanceID, &h.StartedAt, &h.LastSeenAt, &h.Version, &ready); err != nil {
			return nil, err
		}
		h.Ready = ready != 0
		out = append(out, &h)
	}
	return out, rows.Err()
}

// DeleteStaleInstanceHeartbeats 删除超过 ttl 未上报的实例心跳（排障用）。
func (s *Store) DeleteStaleInstanceHeartbeats(ttl time.Duration) (int64, error) {
	if ttl <= 0 {
		return 0, nil
	}
	cutoff := time.Now().Add(-ttl).UTC().Format(time.RFC3339)
	res, err := s.db.Exec(`DELETE FROM instance_heartbeat WHERE last_seen_at < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
