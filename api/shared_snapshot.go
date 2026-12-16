package api

// 多实例共享状态与管理面合并：本地调度器快照只含本实例在途/学习值，
// 共享表（scheduler_state）才是全局事实源。合并规则：
//   - 全局字段（在途/上限/成功失败累计/冷却状态/恢复倒计时）以共享快照为准；
//   - 本地字段（TPM 学习值、健康惩罚、最近使用时间、失败原因）保留本地；
//   - 共享表存在但本地无槽位的行补入（进程重启后本地内存为空）。

import (
	"context"
	"fmt"
	"time"

	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/state"
)

// slotSnapshot 返回管理面槽位快照：本地 + 共享状态合并。
func (s *Server) slotSnapshot(ctx context.Context) []gateway.SlotStatus {
	local := s.gw.Sched.Snapshot()
	if s.sharedSnapshot == nil {
		return local
	}
	shared, err := s.sharedSnapshot.SchedulerSlots(ctx)
	if err != nil {
		if s.log != nil {
			s.log.Warn("shared scheduler snapshot failed; fallback to local", "error", err)
		}
		return local
	}
	return mergeSharedSlots(local, shared)
}

func slotKeyStr(channelID int64, model string) string {
	return fmt.Sprintf("%d|%s", channelID, model)
}

// mergeSharedSlots 用共享全局槽位覆盖本地快照的全局字段。
func mergeSharedSlots(local []gateway.SlotStatus, shared []state.SlotState) []gateway.SlotStatus {
	now := time.Now()
	out := make([]gateway.SlotStatus, len(local))
	copy(out, local)
	idx := make(map[string]int, len(out))
	for i := range out {
		idx[slotKeyStr(out[i].ChannelID, out[i].Model)] = i
	}
	for _, ss := range shared {
		merged := gateway.SlotStatus{
			ChannelID: ss.ChannelID, Model: ss.Model,
			InFlight: ss.InFlight, Limit: ss.Limit,
			Successes: ss.Successes, Failures: ss.Failures,
		}
		switch {
		case now.Before(ss.RateLimitedUntil):
			merged.State = "cooling"
			merged.RecoverInMS = ss.RateLimitedUntil.Sub(now).Milliseconds()
		case ss.InFlight == 0:
			merged.State = "idle"
		case ss.Limit > 0 && ss.InFlight >= ss.Limit:
			merged.State = "busy"
		default:
			merged.State = "active"
		}
		if merged.RecoverInMS < 0 {
			merged.RecoverInMS = 0
		}
		key := slotKeyStr(ss.ChannelID, ss.Model)
		if i, ok := idx[key]; ok {
			// 保留本地学习/展示字段，只覆盖全局字段。
			l := out[i]
			merged.CoolReason = l.CoolReason
			merged.TPM, merged.TPMUsed = l.TPM, l.TPMUsed
			merged.LearnedRPM, merged.AutoTPM = l.LearnedRPM, l.AutoTPM
			merged.HealthPenalty, merged.FailureStreak = l.HealthPenalty, l.FailureStreak
			merged.LastUsedAt, merged.LastUsedAgoMS = l.LastUsedAt, l.LastUsedAgoMS
			merged.LastFailureAt, merged.LastFailureAgoMS = l.LastFailureAt, l.LastFailureAgoMS
			out[i] = merged
			continue
		}
		out = append(out, merged)
	}
	return out
}
