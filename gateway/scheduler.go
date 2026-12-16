package gateway

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/rlds/model-relay/store"
)

// Scheduler 实现渠道×模型维度的并发调度（并发控制 + 空闲优先 + 上限自适应学习）。
//
// 背景：Router 只按 priority/weight 排候选，不看渠道当前负载；多用户并发请求
// 会随机压到同一渠道，超出上游并发/TPM 限制 → 持续 429。Scheduler 为每个
// （渠道, 上游模型）维护一个槽位状态：
//
//   - inFlight：当前在途请求数（并发占用）；
//   - limit：并发上限，AIMD 自动学习（成功且饱和 → +1，429 → -1，
//     下限 1、上限 cap）；
//   - state：idle（在途 0）/ active（0 < 在途 < limit）/ busy（在途 ≥ limit）
//     / cooling（429 后冷却期内，不接受新请求）。
//
// 同一渠道不同模型是不同的槽位状态：上游按模型限流，glm-5.3 被限不应影响
// deepseek-v4.1-flash。候选渠道排序时空闲（idle）渠道优先于未满载（active）
// 渠道优先于满载（busy）渠道优先于冷却（cooling）渠道，层内保持 Router
// 给出的优先级/权重序。全部候选满载时请求在队列中等待（带超时），任一
// 槽位释放即被唤醒重试，避免直接把并发打给上游触发限流。
type Scheduler struct {
	mu      sync.Mutex
	slots   map[slotKey]*modelSlot
	waitCh  chan struct{} // broadcast：槽位释放时关闭并重建，唤醒全部等待者
	waiters int

	initial      int           // 每槽位初始并发上限
	cap          int           // 自适应上限封顶
	rateCool     time.Duration // 429 后单槽位冷却时长
	defaultTPM   int           // 渠道未配置 tpm_limit（0）时的兜底每分钟请求数
	alignMinute  bool          // 429 冷却对齐分钟窗口（真实 TPM 上游）
	spendCool    time.Duration // 限费（402/420）后的冷却时长（额度外部恢复）
	maxTransient time.Duration // 瞬时故障退避上限（超时/连接/5xx/404）
	raiseIn      time.Duration // 两次升限的最小间隔（防抖）
	coolIn       time.Duration // 最近一次 429 后的升限冷却窗口
	nowFn        func() time.Time
}

// slotKey 唯一确定一个渠道×模型槽位。
type slotKey struct {
	channelID int64
	model     string // 实际发往上游的模型 id（resolveUpstreamModel 结果）
}

type modelSlot struct {
	inFlight    int
	limit       int
	saturated   bool // 自上次调整以来在途数达到过 limit（升限依据）
	successes   int64
	failures    int64
	rateLimited int64
	lastAdjust  time.Time // 上次 limit 调整时间
	last429     time.Time // 最近一次 429 时间
	coolUntil   time.Time // 槽位冷却截止（冷却期内不接受新请求）
	// coolReason 冷却原因：rate_limited / spend_limit / transient。
	// 都只是"短暂跳过"（自动恢复），不是渠道不可用——只有 token 失效
	// 才由 Breaker 标记为不可用（需人工换密钥）。
	coolReason string
	// transientStreak 连续瞬时故障（超时/连接/5xx/404）次数：指数退避
	// 2s→4s→8s… 封顶 maxTransient；成功即清零。
	transientStreak int
	// lastUsed 最近一次有请求占用该槽位的时间（用于"只展示最近被请求过的
	// 渠道×模型"，长期无请求的槽位不在界面上占位）。
	lastUsed time.Time

	// learnedRPM 自适应学习的每分钟可持续请求数：429 → ×0.7（下限 1），
	// 持续成功且接近上限 → +1（不超过 tpm 上限）。初始 = 配置 tpm_limit/兜底。
	learnedRPM int
	// rpmLast429 最近一次 429 时间；rpmLastRaise 上次升档时间（升档需持续成功）
	rpmLast429   time.Time
	rpmLastRaise time.Time
	// tpm：渠道×模型的每分钟请求数上限（滚动窗口令牌）。
	// tpm=0 不限；tpm>0 时记录最近一分钟的请求时间戳，窗口内次数
	// 达到 tpm 即进入 tpmWaitUntil（等窗口滑出最早一笔再放行）。
	tpm          int
	tpmWindow    []time.Time // 最近 60s 内的请求时间戳（有序）
	tpmWaitUntil time.Time   // TPM 窗口满时的放行时间（最早一笔 +60s）
	// autoTPM=true：渠道未配置 tpm_limit，tpm 是自动学习的硬上限，
	// learnedRPM 从 tpmInitial 起步，成功时逐步升、429 时降。
	autoTPM    bool
	tpmInitial int // 自动 TPM 的起始值（DefaultTPM）
	// healthPenalty 持续失败降权：连续失败达到阈值后递增，成功逐步恢复。
	// 惩罚带时间衰减（healthPenaltyDecay 每档），避免高 penalty 源在健康源
	// 始终可用时永远排不到前面、拿不到成功机会而无法恢复。
	healthPenalty   int
	healthPenaltyAt time.Time
	failureStreak   int
}

// healthPenaltyDecay 调度器持续失败降权的衰减步长：每过 1 分钟有效
// 惩罚 -1，最多 healthPenalty 点（8）在 8 分钟后自然归零。
const healthPenaltyDecay = time.Minute

// effectiveHealthPenalty 返回当前时刻生效的持续失败降权（按经过时间衰减）。
func (sl *modelSlot) effectiveHealthPenalty(now time.Time) int {
	if sl.healthPenalty <= 0 {
		return 0
	}
	if sl.healthPenaltyAt.IsZero() {
		return sl.healthPenalty
	}
	age := now.Sub(sl.healthPenaltyAt)
	if age < 0 {
		age = 0
	}
	p := sl.healthPenalty - int(age/healthPenaltyDecay)
	if p < 0 {
		return 0
	}
	return p
}

// SlotStatus 是管理 API 的快照条目。
type SlotStatus struct {
	ChannelID   int64  `json:"channel_id"`
	Model       string `json:"model"`
	State       string `json:"state"` // idle | active | busy | cooling | tpm_wait
	InFlight    int    `json:"in_flight"`
	Limit       int    `json:"limit"`
	Successes   int64  `json:"successes"`
	Failures    int64  `json:"failures"`
	RateLimited int64  `json:"rate_limited"`
	// TPM 每分钟请求数上限（0=不限），取渠道 tpm_limit 配置。
	TPM int `json:"tpm"`
	// TPMUsed 当前滚动窗口内已用请求数。
	TPMUsed int `json:"tpm_used"`
	// RecentSuccesses/RecentFailures/RecentRateLimited 是近 24h 日志统计，
	// 用于管理台展示，不参与调度器 AIMD 状态。
	RecentSuccesses   int64 `json:"recent_successes"`
	RecentFailures    int64 `json:"recent_failures"`
	RecentRateLimited int64 `json:"recent_rate_limited"`
	// AutoTPM 渠道未配置 tpm_limit，TPM 为运行中自适应（起始 DefaultTPM）。
	AutoTPM bool `json:"auto_tpm,omitempty"`
	// HealthPenalty 持续失败降权值（0=正常）。
	HealthPenalty int `json:"health_penalty,omitempty"`
	// FailureStreak 连续失败次数（成功清零）。
	FailureStreak int `json:"failure_streak,omitempty"`
	// LearnedRPM 自适应学习到的每分钟可持续请求数。
	LearnedRPM int `json:"learned_rpm"`
	// CoolReason 冷却原因（rate_limited|spend_limit|transient；非冷却为空）。
	CoolReason string `json:"cool_reason,omitempty"`
	// LastUsedAt 最近一次被请求的时间（RFC3339，空=从未使用）。
	LastUsedAt string `json:"last_used_at,omitempty"`
	// LastUsedAgoMS 距最近一次请求的毫秒数（用于"最近"过滤与展示）。
	LastUsedAgoMS int64 `json:"last_used_ago_ms,omitempty"`
	// LastFailureAt/LastFailureAgoMS 来自近 24h 失败日志的最近失败时间；
	// 调度器内存状态在 Server 重启后会清空，但失败历史仍可供管理台展示。
	LastFailureAt    string `json:"last_failure_at,omitempty"`
	LastFailureAgoMS int64  `json:"last_failure_ago_ms,omitempty"`
	// RecoverInMS cooling/tpm_wait 状态下距放行的毫秒数（其他状态为 0）。
	RecoverInMS int64 `json:"recover_in_ms,omitempty"`
}

// SchedulerOptions 调度器参数（来自 config）。
type SchedulerOptions struct {
	Initial      int           // 每槽位初始并发上限
	Max          int           // 自适应上限封顶
	RateCool     time.Duration // 429 限流冷却
	SpendCool    time.Duration // 限费（402/420）冷却：额度靠外部/次日恢复
	MaxTransient time.Duration // 瞬时故障退避上限（超时/连接/5xx/404）
	DefaultTPM   int           // 渠道未配置 tpm_limit 时的兜底每分钟请求数
	// AlignMinute 429 冷却是否对齐到分钟窗口末尾（真实 TPM 上游用 true：
	// 5s 后重试只会继续消耗配额、放大 429 风暴）；测试/慢性上游可关闭。
	AlignMinute bool
}

// NewScheduler 创建调度器（简版：限费冷却跟随限流、瞬时退避上限 30s）。
// initial<=0 视为 2；cap<=initial 视为 initial；rateCool<=0 视为 5s。
func NewScheduler(initial, cap int, rateCool time.Duration, defaultTPM int) *Scheduler {
	return NewSchedulerOpts(SchedulerOptions{
		Initial: initial, Max: cap, RateCool: rateCool,
		SpendCool: 60 * time.Second, MaxTransient: 30 * time.Second,
		DefaultTPM: defaultTPM,
	})
}

// NewSchedulerOpts 按 Options 创建调度器。
func NewSchedulerOpts(o SchedulerOptions) *Scheduler {
	if o.Initial < 1 {
		o.Initial = 2
	}
	if o.Max < o.Initial {
		o.Max = o.Initial
	}
	if o.RateCool <= 0 {
		o.RateCool = 5 * time.Second
	}
	if o.SpendCool <= 0 {
		o.SpendCool = o.RateCool // 限费与限流同为短时问题：默认同量级
	}
	if o.MaxTransient <= 0 {
		o.MaxTransient = 30 * time.Second
	}
	if o.DefaultTPM < 0 {
		o.DefaultTPM = 0
	}
	return &Scheduler{
		slots:        make(map[slotKey]*modelSlot),
		alignMinute:  o.AlignMinute,
		waitCh:       make(chan struct{}),
		initial:      o.Initial,
		cap:          o.Max,
		rateCool:     o.RateCool,
		spendCool:    o.SpendCool,
		maxTransient: o.MaxTransient,
		defaultTPM:   o.DefaultTPM,
		raiseIn:      10 * time.Second,
		coolIn:       30 * time.Second,
		nowFn:        time.Now,
	}
}

func (s *Scheduler) now() time.Time { return s.nowFn() }

// slot 返回（或惰性创建）渠道×模型槽位。调用方必须持锁。
// 新槽位的 tpm 取全局兜底值 defaultTPM（渠道 tpm_limit 在 Relay 里
// 经 SetTPM 显式同步覆盖）。
func (s *Scheduler) slot(k slotKey) *modelSlot {
	sl, ok := s.slots[k]
	if !ok {
		rpm := s.defaultTPM
		if rpm < 0 {
			rpm = 0
		}
		sl = &modelSlot{limit: s.initial, tpm: s.defaultTPM, learnedRPM: rpm, lastAdjust: s.now(), rpmLastRaise: s.now()}
		s.slots[k] = sl
	}
	return sl
}

// SetTPM 更新渠道×模型的每分钟请求数上限（渠道 tpm_limit 变更时调用；
// 管理台/API 修改后即时生效，不动其余学习状态）。
func (s *Scheduler) SetTPM(channelID int64, model string, tpm int) {
	if tpm < 0 {
		tpm = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slot(slotKey{channelID, model})
	prev := sl.tpm
	wasAuto := sl.autoTPM
	sl.tpm = tpm
	sl.autoTPM = false
	sl.tpmInitial = 0
	// 仅在上限值真正变化时重置学习值（relay 每次请求都会同步一次 TPM，
	// 无条件重置会让自适应学习永远回到起点）。从自动 TPM 切到显式配置
	// 即使数值相同也要重置学习状态。
	if tpm > 0 && prev == tpm && !wasAuto {
		return
	}
	if tpm > 0 {
		// 配置上限变化：常见配额区间（≤8/min）保守起步 3，之后按 429/成功
		// 自适应升降；明显是「压测/关闭限流」的大值（>8）直接按配置值起步。
		start := tpm
		if start > 8 {
			start = tpm
		} else if start > 3 {
			start = 3
		}
		sl.learnedRPM = start
		sl.rpmLast429 = time.Time{}
		sl.rpmLastRaise = s.now()
	} else {
		sl.learnedRPM = 0 // 不限流
	}
	if tpm == 0 {
		sl.tpmWindow = nil
		sl.tpmWaitUntil = time.Time{}
	}
}

// SetAutoTPM 配置“自动 TPM”：渠道未显式设置 tpm_limit 时，以 initial
// 作为起始每分钟请求数，运行中由 NoteSuccess/NoteFailure 自适应升降，
// hardMax 是自动学习的硬上限（通常取 MaxConcurrency 的若干倍）。
// 同一渠道×模型重复调用且参数未变时不会重置学习状态。
func (s *Scheduler) SetAutoTPM(channelID int64, model string, initial, hardMax int) {
	if initial < 1 {
		initial = 1
	}
	if hardMax < initial {
		hardMax = initial
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slot(slotKey{channelID, model})
	if sl.autoTPM && sl.tpm == hardMax && sl.tpmInitial == initial {
		return
	}
	sl.autoTPM = true
	sl.tpm = hardMax
	sl.tpmInitial = initial
	sl.learnedRPM = initial
	sl.rpmLast429 = time.Time{}
	sl.rpmLastRaise = s.now()
}

// EffectiveTPM 返回当前实际生效的每分钟请求数（0=不限）。
// 显式 tpm_limit 与自动 TPM 都按 learnedRPM 收敛到硬上限。
func (s *Scheduler) EffectiveTPM(channelID int64, model string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slot(slotKey{channelID, model})
	if sl.tpm <= 0 {
		return 0
	}
	eff := sl.learnedRPM
	if eff < 1 {
		eff = 1
	}
	if eff > sl.tpm {
		eff = sl.tpm
	}
	return eff
}

// TryAcquire 尝试占用一个并发槽：在途未达上限、不在 429 冷却期内、
// 且 TPM 滚动窗口未满才占用。
func (s *Scheduler) TryAcquire(channelID int64, model string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slot(slotKey{channelID, model})
	now := s.now()
	if now.Before(sl.coolUntil) {
		return false // 刚被上游限流：冷却期内不再打这个渠道×模型
	}
	if sl.inFlight >= sl.limit {
		sl.saturated = true // 需求达到当前上限：成功路径升限的依据
		return false
	}
	// TPM 滚动窗口：容量 = min(配置上限, 自适应学习值)；
	// 未配置上限（tpm=0）表示不限流（learnedRPM 不参与）。
	eff := 0
	if sl.tpm > 0 {
		eff = sl.learnedRPM
		if eff < 1 {
			eff = 1
		}
		if eff > sl.tpm {
			eff = sl.tpm
		}
	}
	if eff > 0 {
		if now.Before(sl.tpmWaitUntil) {
			return false // 本分钟配额已用完：等窗口滑出
		}
		s.trimTPMLocked(sl, now)
		if len(sl.tpmWindow) >= eff {
			// 窗口满：放行时间 = 最早一笔 +60s（该笔滑出窗口即有名额）
			sl.tpmWaitUntil = sl.tpmWindow[0].Add(time.Minute)
			return false
		}
		sl.tpmWindow = append(sl.tpmWindow, now)
	}
	sl.inFlight++
	sl.lastUsed = now
	if sl.inFlight >= sl.limit {
		sl.saturated = true
	}
	return true
}

// trimTPMLocked 滑出 60s 窗口外的时间戳。调用方必须持锁。
func (s *Scheduler) trimTPMLocked(sl *modelSlot, now time.Time) {
	cutoff := now.Add(-time.Minute)
	i := 0
	for i < len(sl.tpmWindow) && sl.tpmWindow[i].Before(cutoff) {
		i++
	}
	if i > 0 {
		sl.tpmWindow = sl.tpmWindow[i:]
	}
}

// Release 归还一个并发槽（在途 -1），并唤醒排队等待的请求。
// 幂等安全：只做一次实际减计（配合调用方保证不重复释放的前提下此处仍防御）。
func (s *Scheduler) Release(channelID int64, model string) {
	s.mu.Lock()
	sl := s.slot(slotKey{channelID, model})
	if sl.inFlight > 0 {
		sl.inFlight--
	}
	s.broadcastLocked()
	s.mu.Unlock()
}

// broadcastLocked 唤醒所有等待者（关闭并重建广播通道）。调用方必须持锁。
func (s *Scheduler) broadcastLocked() {
	if s.waiters > 0 {
		close(s.waitCh)
		s.waitCh = make(chan struct{})
	}
}

// NoteSuccess 记录一次成功，并在满足条件时把并发上限 +1（AIMD 的增方向）：
// 需求曾经饱和（在途达到 limit）+ 距上次调整超过间隔 + 429 冷却期已过。
func (s *Scheduler) NoteSuccess(channelID int64, model string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slot(slotKey{channelID, model})
	sl.successes++
	sl.transientStreak = 0 // 瞬时故障恢复
	sl.coolReason = ""
	sl.failureStreak = 0
	now := s.now()
	if eff := sl.effectiveHealthPenalty(now); eff > 0 {
		sl.healthPenalty = eff - 1 // 持续成功后逐步恢复权重
		sl.healthPenaltyAt = now
	}
	// 自适应升档：距上次 429 已超过 2 分钟、距上次升档 >30s 且本窗口已用满
	// 学习值时 +1（不超过配置 tpm 上限；无上限时封顶 maxRPM）
	if sl.tpm > 0 && now.Sub(sl.rpmLast429) > 60*time.Second && now.Sub(sl.rpmLastRaise) > 20*time.Second {
		s.trimTPMLocked(sl, now)
		if len(sl.tpmWindow) >= sl.learnedRPM {
			capRPM := sl.tpm
			if capRPM > 0 && sl.learnedRPM < capRPM {
				sl.learnedRPM++
			}
			sl.rpmLastRaise = now
		}
	}
	if !sl.saturated {
		return
	}
	if now.Sub(sl.lastAdjust) < s.raiseIn {
		return
	}
	if now.Sub(sl.last429) < s.coolIn {
		return
	}
	if sl.limit < s.cap {
		sl.limit++
	}
	sl.saturated = false
	sl.lastAdjust = now
}

// NoteFailure 记录一次失败，按失败类型决定"降温"方式——**任何失败都不会
// 把渠道标记为不可用**（那是 Breaker 的职责，且只有 token 失效才触发）：
//
//   - rate_limited（429）：并发上限 -1（AIMD 降方向）+ 冷却 rateCool，
//     分钟级配额恢复后自动重试；
//   - spend_limit（402/420 额度）：短冷却 spendCool（外部提高额度/次日
//     重置即恢复），不动并发上限（不是并发问题）；
//   - timeout/connection/http_5xx/http_error（瞬时故障）：指数退避
//     2s→4s→8s… 封顶 maxTransient，连续成功即清零（上游抖动/重启自愈）；
//   - auth（token 失效）：不在此处理——由 Breaker 标记不可用，需换密钥；
//   - bad_request/convert_error/client_canceled：不计（非渠道问题）。
func (s *Scheduler) NoteFailure(channelID int64, model string, kind string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slot(slotKey{channelID, model})
	sl.failures++
	now := s.now()
	// 健康降权：连续失败达到 2 次起逐次加重（上限 8），成功逐步恢复。
	// bad_request/convert_error 是请求本身问题，不计渠道健康。
	if kind != KindBadRequest && kind != KindConvertError && kind != KindClientCanceled {
		sl.failureStreak++
		if eff := sl.effectiveHealthPenalty(now); sl.failureStreak >= 2 && eff < 8 {
			sl.healthPenalty = eff + 1
			sl.healthPenaltyAt = now
		}
	}
	switch {
	case isRateLimitedKind(kind):
		sl.rateLimited++
		if sl.limit > 1 {
			sl.limit--
		}
		sl.saturated = false
		sl.last429 = now
		sl.lastAdjust = now
		sl.rpmLast429 = now
		// 自适应降档：每分钟可持续请求数 ×0.7（下限 1）
		if sl.learnedRPM > 1 {
			sl.learnedRPM = int(float64(sl.learnedRPM) * 0.8)
			if sl.learnedRPM < 1 {
				sl.learnedRPM = 1
			}
		}
		// 云端/网关限流是分钟级配额：冷却到本分钟窗口结束（最多 60s），
		// 避免 5s 后重试继续消耗其它配置的配额、放大 429 风暴
		sl.coolUntil = now.Add(s.rateCool)
		// 仅当该槽位「没有配置 TPM 上限」且明确是云端配额限流时，才把冷却
		// 对齐到分钟窗口末尾（无 TPM 配置时没有窗口令牌桶可依托）。
		// 配置了 tpm_limit 的槽位由自适应 RPM 降档 + 滚动窗口自然限速，
		// 保持短冷却以便上游恢复后快速重试。
		if s.alignMinute && sl.tpm == 0 && kind == "rate_limited_cloud" {
			if untilMinute := time.Duration(60-now.Second()) * time.Second; untilMinute > s.rateCool {
				sl.coolUntil = now.Add(untilMinute + time.Second)
			}
		}
		sl.coolReason = kind // 保留云端/网关细分原因
	case kind == KindSpendLimit:
		// 限费：额度问题，等外部恢复；不动并发上限
		sl.coolUntil = now.Add(s.spendCool)
		sl.coolReason = KindSpendLimit
	case kind == KindTimeout || kind == KindConnection || kind == KindHTTP5xx || kind == KindHTTPError:
		sl.transientStreak++
		backoff := 2 * time.Second << (sl.transientStreak - 1)
		if backoff > s.maxTransient || backoff <= 0 { // <=0 防溢出
			backoff = s.maxTransient
		}
		sl.coolUntil = now.Add(backoff)
		sl.coolReason = "transient"
	}
	s.broadcastLocked()
}

// OrderCandidates 按负载状态重排候选：空闲（在途 0）优先，其次未满载，
// 然后满载、TPM 窗口等待、429 冷却中；各层内部保持传入顺序（即 Router
// 的优先级/权重序）。reqModel 为客户端请求的模型名（用于解析各渠道的
// 上游模型 id）。
func (s *Scheduler) OrderCandidates(chs []*store.Channel, reqModel string) []*store.Channel {
	return s.OrderCandidatesWithHealth(chs, reqModel, nil)
}

// OrderCandidatesWithHealth 与 OrderCandidates 相同，另外用源健康度
// （静态 priority - 动态惩罚）作为排序键：它只在“同层且同负载”时生效，
// 不能覆盖空闲/配额使用率/LRU 轮转——否则一个刚失败过、尚待恢复的源
// 会被持续排到未降权源之后而永远拿不到请求（源饥饿，轮询退化为单源）。
// health 为空表示不做健康度降权（nil 与空 map 等价）。
func (s *Scheduler) OrderCandidatesWithHealth(chs []*store.Channel, reqModel string, health map[int64]int) []*store.Channel {
	if len(chs) < 2 {
		return chs
	}
	type tiered struct {
		ch   *store.Channel
		tier int
		// load 负载比（0~1）：同层内优先选「配额/并发使用率更低」的配置，
		// 让 6 个 key 的分钟配额均匀消耗、避免先把个别 key 打满触发 429。
		load float64
		// prio 有效优先级（静态 priority - 动态健康惩罚 - 调度器连续失败
		// healthPenalty）：仅作同层同负载时的次级排序键，避免健康度覆盖
		// 空闲/负载轮转（否则被降权源可能永久拿不到请求而无法恢复）。
		prio int
		// lastUsed 最近一次占用该槽位的时间：同层且同负载时最久未用优先
		// （LRU 轮询），保证多任务并发时各模型源被均匀轮转，而不是固定
		// 压在某几个源上。
		lastUsed time.Time
	}
	now := s.now()
	s.mu.Lock()
	tieredChs := make([]tiered, len(chs))
	for i, c := range chs {
		tier := 0
		load := 0.0
		var lastUsed time.Time
		healthPenalty := 0
		if sl, ok := s.slots[slotKey{c.ID, resolveUpstreamModelFor(c, reqModel)}]; ok {
			lastUsed = sl.lastUsed
			healthPenalty = sl.effectiveHealthPenalty(now)
			eff := sl.limit
			if sl.tpm > 0 {
				rpm := sl.learnedRPM
				if rpm < 1 {
					rpm = 1
				}
				load = float64(len(sl.tpmWindow)) / float64(rpm)
			} else if eff > 0 {
				load = float64(sl.inFlight) / float64(eff)
			} else {
				load = 1
			}
			if load > 1 {
				load = 1
			}
			switch {
			case now.Before(sl.coolUntil):
				tier = 4 // cooling：刚被上游限流
			case now.Before(sl.tpmWaitUntil):
				tier = 3 // tpm_wait：本分钟配额已用完
			case sl.inFlight == 0:
				tier = 0 // idle
			case sl.inFlight < sl.limit:
				tier = 1 // active（有余量）
			default:
				tier = 2 // busy（满载）
			}
		}
		prio := c.Priority - healthPenalty
		if health != nil {
			prio -= health[c.ID]
		}
		tieredChs[i] = tiered{ch: c, tier: tier, load: load, prio: prio, lastUsed: lastUsed}
	}
	s.mu.Unlock()
	sort.SliceStable(tieredChs, func(i, j int) bool {
		if tieredChs[i].tier != tieredChs[j].tier {
			return tieredChs[i].tier < tieredChs[j].tier
		}
		if tieredChs[i].load != tieredChs[j].load {
			return tieredChs[i].load < tieredChs[j].load // 同层按配额使用率升序
		}
		if tieredChs[i].prio != tieredChs[j].prio {
			return tieredChs[i].prio > tieredChs[j].prio // 健康度只做同负载次级参考
		}
		// 同层同负载：最久未被使用的源优先（LRU 轮询）。缺了这一步，
		// 相同负载下会一直保持输入顺序，负载均衡退化成固定偏好。
		if !tieredChs[i].lastUsed.Equal(tieredChs[j].lastUsed) {
			return tieredChs[i].lastUsed.Before(tieredChs[j].lastUsed)
		}
		return false
	})
	out := make([]*store.Channel, len(chs))
	for i, t := range tieredChs {
		out[i] = t.ch
	}
	return out
}

// Wait 等待槽位释放/窗口到期，最长 timeout。返回 true = 值得再试一轮
// （有槽位释放被唤醒，或 1s 片到期——TPM 窗口/冷却可能已到期，需重查）；
// false = 整体超时或 ctx 取消。
func (s *Scheduler) Wait(ctx context.Context, timeout time.Duration) bool {
	if timeout <= 0 {
		return false
	}
	deadline := time.Now().Add(timeout)
	s.mu.Lock()
	ch := s.waitCh
	s.waiters++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.waiters--
		s.mu.Unlock()
	}()

	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		slice := remaining
		if slice > time.Second {
			slice = time.Second
		}
		timer := time.NewTimer(slice)
		select {
		case <-ch:
			timer.Stop()
			return true // 槽位释放：立即重试
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		if time.Until(deadline) <= 0 {
			return false // 整体排队到期
		}
		return true // 片到期：让调用方重查（TPM 窗口/冷却可能已到期）
	}
}

// CongestInfo 汇总候选渠道×模型当前的"为什么不能接"与最早可用时间，
// 用于排队超时后给调用方可操作的错误文案（如 TPM 配额再等 42s）。
// 返回 (最早可用的等待时长, 原因代码)。原因代码：
// "tpm" 分钟配额用尽 / "cooldown" 刚被限流 / "busy" 并发满载 / "circuit" 熔断。
func (s *Scheduler) CongestInfo(chs []*store.Channel, reqModel string) (time.Duration, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	best := time.Duration(0)
	reason := ""
	for _, c := range chs {
		sl, ok := s.slots[slotKey{c.ID, resolveUpstreamModelFor(c, reqModel)}]
		if !ok {
			return 0, "busy"
		}
		var wait time.Duration
		r := "busy"
		switch {
		case now.Before(sl.coolUntil):
			wait, r = sl.coolUntil.Sub(now), sl.coolReason
			if r == "" {
				r = "cooldown"
			}
		case now.Before(sl.tpmWaitUntil):
			wait, r = sl.tpmWaitUntil.Sub(now), "tpm"
		case sl.inFlight >= sl.limit:
			wait, r = time.Second, "busy"
		default:
			return 0, "busy"
		}
		if reason == "" || wait < best {
			best, reason = wait, r
		}
	}
	return best, reason
}

// Waiting 返回当前排队等待并发槽的请求数（管理 API 展示用）。
func (s *Scheduler) Waiting() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waiters
}

// Snapshot 返回全部渠道×模型槽位状态（管理 API 用）。
func (s *Scheduler) Snapshot() []SlotStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	out := make([]SlotStatus, 0, len(s.slots))
	for k, sl := range s.slots {
		s.trimTPMLocked(sl, now)
		state := "idle"
		recoverAt := time.Time{}
		switch {
		case now.Before(sl.coolUntil):
			state, recoverAt = "cooling", sl.coolUntil
		case now.Before(sl.tpmWaitUntil):
			state, recoverAt = "tpm_wait", sl.tpmWaitUntil
		case sl.inFlight >= sl.limit:
			state = "busy"
		case sl.inFlight > 0:
			state = "active"
		}
		st := SlotStatus{
			ChannelID: k.channelID, Model: k.model, State: state,
			InFlight: sl.inFlight, Limit: sl.limit,
			Successes: sl.successes, Failures: sl.failures, RateLimited: sl.rateLimited,
			TPM: sl.tpm, TPMUsed: len(sl.tpmWindow), LearnedRPM: sl.learnedRPM,
			AutoTPM: sl.autoTPM, HealthPenalty: sl.effectiveHealthPenalty(now), FailureStreak: sl.failureStreak,
		}
		if state == "cooling" {
			st.CoolReason = sl.coolReason
		}
		if !sl.lastUsed.IsZero() {
			st.LastUsedAt = sl.lastUsed.UTC().Format(time.RFC3339)
			st.LastUsedAgoMS = now.Sub(sl.lastUsed).Milliseconds()
		}
		if !recoverAt.IsZero() {
			st.RecoverInMS = recoverAt.Sub(now).Milliseconds()
			if st.RecoverInMS < 0 {
				st.RecoverInMS = 0
			}
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ChannelID != out[j].ChannelID {
			return out[i].ChannelID < out[j].ChannelID
		}
		return out[i].Model < out[j].Model
	})
	return out
}

// Forget 清除一个渠道的全部槽位状态（渠道删除/编辑时）。
func (s *Scheduler) Forget(channelID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.slots {
		if k.channelID == channelID {
			delete(s.slots, k)
		}
	}
}

// String 用于日志。
func (s *Scheduler) String() string {
	return fmt.Sprintf("scheduler(initial=%d cap=%d)", s.initial, s.cap)
}
