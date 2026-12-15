package store

// R11 共享状态原子操作：scheduler lease / breaker。所有操作使用短事务 +
// SELECT ... FOR UPDATE，调用方不做长事务；跨实例通过 MySQL 行锁协调。

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

func newLeaseID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func nowRFC() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// AcquireSchedulerSlot 获取 channel×model 全局并发槽；返回 leaseID。
// limit <=0 时不限制并发。state 行不存在时惰性初始化。
func (s *Store) AcquireSchedulerSlot(ctx context.Context, channelID int64, model, instanceID string, limit int, ttl time.Duration) (string, error) {
	if channelID <= 0 || model == "" {
		return "", fmt.Errorf("invalid scheduler slot")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	leaseID := newLeaseID()
	now := time.Now().UTC()
	tx, err := s.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO scheduler_state
		(channel_id,model,inflight,limit_,successes,failures,rate_limited_until,last_increase_at,updated_at)
		VALUES(?,?,0,?,0,0,NULL,NULL,?)
		ON CONFLICT(channel_id, model) DO NOTHING`, channelID, model, maxInt(limit, 1), now.Format(time.RFC3339Nano)); err != nil {
		return "", err
	}
	var inflight, lim int
	var rateUntil sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT inflight,limit_,rate_limited_until FROM scheduler_state
		WHERE channel_id=? AND model=? FOR UPDATE`, channelID, model).Scan(&inflight, &lim, &rateUntil)
	if err != nil {
		return "", err
	}
	if rateUntil.Valid && rateUntil.String != "" {
		if t, e := time.Parse(time.RFC3339Nano, rateUntil.String); e == nil && t.After(now) {
			return "", nil
		}
	}
	// limit 参数是初始/兜底上限；AIMD 运行中会把 limit_ 在 DB 里升/降，
	// 共享槽位必须按当前 limit_ 比较，否则多实例并发永远被 initial 卡死
	// （本地调度器已升到 max_concurrency，却被共享租约拒绝 → 误判 congested）。
	effectiveLimit := lim
	if effectiveLimit <= 0 {
		effectiveLimit = limit
	}
	if effectiveLimit > 0 && inflight >= effectiveLimit {
		return "", nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scheduler_state SET inflight=inflight+1,updated_at=? WHERE channel_id=? AND model=?`, now.Format(time.RFC3339Nano), channelID, model); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO scheduler_leases
		(lease_id,channel_id,model,instance_id,acquired_at,expires_at,released_at)
		VALUES(?,?,?,?,?,?,NULL)`, leaseID, channelID, model, instanceID,
		now.Format(time.RFC3339Nano), now.Add(ttl).Format(time.RFC3339Nano)); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return leaseID, nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// ReleaseSchedulerSlot 释放并发槽（幂等）；仅真正释放时 decrement inflight。
func (s *Store) ReleaseSchedulerSlot(ctx context.Context, leaseID string) error {
	if leaseID == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var chID int64
	var model string
	var released sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT channel_id,model,released_at FROM scheduler_leases WHERE lease_id=? FOR UPDATE`, leaseID).Scan(&chID, &model, &released)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if released.Valid {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scheduler_leases SET released_at=? WHERE lease_id=?`, nowRFC(), leaseID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scheduler_state SET inflight=GREATEST(inflight-1,0),updated_at=? WHERE channel_id=? AND model=?`, nowRFC(), chID, model); err != nil {
		return err
	}
	return tx.Commit()
}

// CleanupExpiredSchedulerLeases 回收实例崩溃遗留的租约；幂等。
func (s *Store) CleanupExpiredSchedulerLeases(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `SELECT lease_id FROM scheduler_leases
		WHERE released_at IS NULL AND expires_at < ? ORDER BY expires_at ASC LIMIT ?`, nowRFC(), limit)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	n := 0
	for _, id := range ids {
		if err := s.ReleaseSchedulerSlot(ctx, id); err == nil {
			n++
		}
	}
	return n, nil
}

// AllowBreaker 原子判断并抢占 half-open 探测；state 不存在视为 closed。
func (s *Store) AllowBreaker(ctx context.Context, channelID int64, model string, cooldown time.Duration) (allowed, isProbe bool, err error) {
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	now := time.Now().UTC()
	tx, err := s.db.Begin()
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO breaker_state
		(channel_id,model,state,consecutive_failures,open_until,probe_lease_until,updated_at)
		VALUES(?,?, 'closed',0,NULL,NULL,?)
		ON CONFLICT(channel_id, model) DO NOTHING`, channelID, model, now.Format(time.RFC3339Nano)); err != nil {
		return false, false, err
	}
	var state string
	var openUntil, probe sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT state,open_until,probe_lease_until FROM breaker_state
		WHERE channel_id=? AND model=? FOR UPDATE`, channelID, model).Scan(&state, &openUntil, &probe)
	if err != nil {
		return false, false, err
	}
	switch state {
	case "closed":
		return true, false, tx.Commit()
	case "open":
		if openUntil.Valid {
			if t, e := time.Parse(time.RFC3339Nano, openUntil.String); e == nil && t.After(now) {
				return false, false, tx.Commit()
			}
		}
		if probe.Valid && probe.String != "" {
			if t, e := time.Parse(time.RFC3339Nano, probe.String); e == nil && t.After(now) {
				return false, false, tx.Commit()
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE breaker_state SET state='half_open',probe_lease_until=?,updated_at=? WHERE channel_id=? AND model=?`, now.Add(cooldown).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return false, false, err
		}
		return true, true, tx.Commit()
	case "half_open":
		if probe.Valid && probe.String != "" {
			if t, e := time.Parse(time.RFC3339Nano, probe.String); e == nil && t.After(now) {
				return false, false, tx.Commit()
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE breaker_state SET probe_lease_until=?,updated_at=? WHERE channel_id=? AND model=?`, now.Add(cooldown).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return false, false, err
		}
		return true, true, tx.Commit()
	}
	return true, false, tx.Commit()
}

// RecordBreakerResult 原子更新全局熔断状态。
func (s *Store) RecordBreakerResult(ctx context.Context, channelID int64, model string, success bool, threshold int, cooldown time.Duration) (action string, err error) {
	if threshold < 1 {
		threshold = 1
	}
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	now := time.Now().UTC()
	tx, err := s.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO breaker_state
		(channel_id,model,state,consecutive_failures,open_until,probe_lease_until,updated_at)
		VALUES(?,?, 'closed',0,NULL,NULL,?)
		ON CONFLICT(channel_id, model) DO NOTHING`, channelID, model, now.Format(time.RFC3339Nano)); err != nil {
		return "", err
	}
	var state string
	var failures int
	if err := tx.QueryRowContext(ctx, `SELECT state,consecutive_failures FROM breaker_state WHERE channel_id=? AND model=? FOR UPDATE`, channelID, model).Scan(&state, &failures); err != nil {
		return "", err
	}
	if success {
		action = ""
		if state != "closed" {
			action = "circuit_recovered"
		}
		if _, err := tx.ExecContext(ctx, `UPDATE breaker_state SET state='closed',consecutive_failures=0,open_until=NULL,probe_lease_until=NULL,updated_at=? WHERE channel_id=? AND model=?`, now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return "", err
		}
		return action, tx.Commit()
	}
	failures++
	if state == "half_open" {
		action = "circuit_probe_failed"
	} else if failures >= threshold {
		action = "circuit_opened"
	}
	if action != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE breaker_state SET state='open',consecutive_failures=?,open_until=?,probe_lease_until=NULL,updated_at=? WHERE channel_id=? AND model=?`, failures, now.Add(cooldown).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return "", err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `UPDATE breaker_state SET consecutive_failures=?,updated_at=? WHERE channel_id=? AND model=?`, failures, now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return "", err
		}
	}
	return action, tx.Commit()
}

// RecordSchedulerOutcome 把成功/失败反馈写入共享 AIMD 状态：
// - success 每 5 次提升 1 个并发（不超过 maxLimit）；
// - rate_limited / spend_limit 将 limit 减半并设置共享冷却时间；
// - 其他失败只累计计数，不改变 limit。
// 多实例的并发槽读取同一 limit_，因此升降限全局生效。
func (s *Store) RecordSchedulerOutcome(ctx context.Context, channelID int64, model, kind string, maxLimit int, cooldown time.Duration) error {
	if channelID <= 0 || model == "" {
		return nil
	}
	if cooldown <= 0 {
		cooldown = 60 * time.Second
	}
	now := time.Now().UTC()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO scheduler_state
		(channel_id,model,inflight,limit_,successes,failures,rate_limited_until,last_increase_at,updated_at)
		VALUES(?,?,0,?,0,0,NULL,NULL,?)
		ON CONFLICT(channel_id, model) DO NOTHING`, channelID, model, maxInt(maxLimit, 1), now.Format(time.RFC3339Nano)); err != nil {
		return err
	}
	var limit, successes, failures int
	if err := tx.QueryRowContext(ctx, `SELECT limit_,successes,failures FROM scheduler_state WHERE channel_id=? AND model=? FOR UPDATE`, channelID, model).Scan(&limit, &successes, &failures); err != nil {
		return err
	}
	if kind == "" {
		successes++
		if successes >= 5 {
			if maxLimit <= 0 || limit < maxLimit {
				limit++
			}
			successes = 0
		}
		if _, err := tx.ExecContext(ctx, `UPDATE scheduler_state SET limit_=?,successes=?,updated_at=? WHERE channel_id=? AND model=?`, limit, successes, now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return err
		}
		return tx.Commit()
	}
	if limit <= 0 {
		limit = 1
	}
	if kind == "rate_limited" || kind == "rate_limited_cloud" || kind == "rate_limited_channel" || kind == "spend_limit" || kind == "congested" {
		limit = maxInt(limit/2, 1)
		successes = 0
		if _, err := tx.ExecContext(ctx, `UPDATE scheduler_state SET limit_=?,successes=0,rate_limited_until=?,updated_at=? WHERE channel_id=? AND model=?`, limit, now.Add(cooldown).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), channelID, model); err != nil {
			return err
		}
		return tx.Commit()
	}
	failures++
	if _, err := tx.ExecContext(ctx, `UPDATE scheduler_state SET failures=?,updated_at=? WHERE channel_id=? AND model=?`, failures, now.Format(time.RFC3339Nano), channelID, model); err != nil {
		return err
	}
	return tx.Commit()
}

// RenewSchedulerLease 续期全局租约；流式长请求在传输期间周期调用。
func (s *Store) RenewSchedulerLease(ctx context.Context, leaseID string, ttl time.Duration) error {
	if leaseID == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	_, err := s.db.ExecContext(ctx, `UPDATE scheduler_leases SET expires_at=? WHERE lease_id=? AND released_at IS NULL`,
		time.Now().UTC().Add(ttl).Format(time.RFC3339Nano), leaseID)
	return err
}

// TakeRateLimitToken 原子占用一次 channel×model 分钟窗口配额；limit<=0 不限流。
func (s *Store) TakeRateLimitToken(ctx context.Context, channelID int64, model, windowStart string, limit int) (bool, error) {
	if channelID <= 0 || model == "" {
		return true, nil
	}
	if limit <= 0 {
		return true, nil
	}
	if windowStart == "" {
		windowStart = time.Now().UTC().Truncate(time.Minute).Format(time.RFC3339)
	}
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO rate_limit_state
		(channel_id,model,window_start,request_count,limit_)
		VALUES(?,?,?,0,?)
		ON CONFLICT(channel_id, model, window_start) DO NOTHING`, channelID, model, windowStart, limit); err != nil {
		return false, err
	}
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT request_count FROM rate_limit_state
		WHERE channel_id=? AND model=? AND window_start=? FOR UPDATE`, channelID, model, windowStart).Scan(&count); err != nil {
		return false, err
	}
	if count >= limit {
		return false, tx.Rollback()
	}
	if _, err := tx.ExecContext(ctx, `UPDATE rate_limit_state SET request_count=request_count+1
		WHERE channel_id=? AND model=? AND window_start=?`, channelID, model, windowStart); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
