package store

// MySQL 共享状态的全局快照读取（管理面展示用）。
// *Store 同时实现 state.Snapshotter / state.InstanceLister。

import (
	"context"
	"database/sql"
	"time"

	"github.com/rlds/model-relay/state"
)

// SchedulerSlots 读取共享 scheduler_state 的全局槽位快照。
func (s *Store) SchedulerSlots(ctx context.Context) ([]state.SlotState, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT channel_id,model,inflight,limit_,successes,failures,
		rate_limited_until,updated_at FROM scheduler_state ORDER BY channel_id, model`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []state.SlotState
	for rows.Next() {
		var st state.SlotState
		var until, updated sql.NullString
		if err := rows.Scan(&st.ChannelID, &st.Model, &st.InFlight, &st.Limit,
			&st.Successes, &st.Failures, &until, &updated); err != nil {
			return nil, err
		}
		if until.Valid {
			if t, e := time.Parse(time.RFC3339Nano, until.String); e == nil {
				st.RateLimitedUntil = t
			}
		}
		if updated.Valid {
			if t, e := time.Parse(time.RFC3339Nano, updated.String); e == nil {
				st.UpdatedAt = t
			}
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// Instances 读取存活实例心跳（按最近活跃倒序）。
func (s *Store) Instances(ctx context.Context) ([]state.InstanceState, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT instance_id,started_at,last_seen_at,version,ready
		FROM instance_heartbeat ORDER BY last_seen_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []state.InstanceState
	for rows.Next() {
		var it state.InstanceState
		var ready int
		if err := rows.Scan(&it.InstanceID, &it.StartedAt, &it.LastSeenAt, &it.Version, &ready); err != nil {
			return nil, err
		}
		it.Ready = ready != 0
		out = append(out, it)
	}
	return out, rows.Err()
}
