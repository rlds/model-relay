package gateway

import (
	"strconv"
	"strings"
	"sync"
	"time"
)

// BreakerState enumerates circuit states per channel×model.
type BreakerState int

const (
	StateClosed BreakerState = iota
	StateOpen
	StateHalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

// BreakerStatus is a snapshot entry for the admin API.
type BreakerStatus struct {
	ChannelID int64  `json:"channel_id"`
	Model     string `json:"model"` // 上游模型 id：熔断按渠道×模型独立
	State     string `json:"state"`
	Failures  int    `json:"consecutive_failures"`
	// Reason 熔断原因：固定为 "auth"（token 失效/401/403）——只有这类
	// 失败才让渠道真实不可用；限流/限费/瞬时故障走调度器冷却，不熔断。
	Reason      string `json:"reason,omitempty"`
	OpenedAt    string `json:"opened_at,omitempty"`
	RecoverInMS int64  `json:"recover_in_ms,omitempty"`
}

type breakerEntry struct {
	failures int
	state    BreakerState
	openedAt time.Time
	probe    bool // a half-open probe is in flight
}

// Breaker implements per channel×model circuit breaking **for token
// invalidation only**: after `threshold` consecutive auth failures (401/403)
// the circuit opens for `cooldown`, then a single probe is allowed
// (half-open). Success closes it; failure re-opens.
//
// 设计：熔断 = "渠道真实不可用、需人工干预"。只有 token 失效符合（换密钥
// 才能恢复）。限流/限费/超时/连接/5xx 都是"暂时不可用但会自动或外部
// 恢复"，一律由 Scheduler 的冷却/退避处理，绝不熔断——否则多渠道会在
// 限流时被逐个打成不可用，反而放大故障。（借鉴 gpt-load 的冷却/黑名单思想）
//
// 熔断粒度为渠道×模型（key = "<channelID>|<upstreamModel>"）：上游限流是
// 按模型计的，glm-5.3 被限流熔断不应影响同渠道的 deepseek-v4.1-flash。
type Breaker struct {
	mu        sync.Mutex
	entries   map[string]*breakerEntry
	threshold int
	cooldown  time.Duration
	nowFn     func() time.Time
}

// NewBreaker creates a breaker with the given failure threshold and cooldown.
func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	if threshold < 1 {
		threshold = 1
	}
	return &Breaker{
		entries:   make(map[string]*breakerEntry),
		threshold: threshold,
		cooldown:  cooldown,
		nowFn:     time.Now,
	}
}

func breakerKey(channelID int64, model string) string {
	return strconv.FormatInt(channelID, 10) + "|" + model
}

// Allow reports whether a request to the channel×model may proceed. When an
// open circuit's cooldown has elapsed it transitions to half-open and admits
// exactly one probe; concurrent callers are rejected until the probe lands.
func (b *Breaker) Allow(channelID int64, model string) (allowed, isProbe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e := b.entries[breakerKey(channelID, model)]
	if e == nil {
		return true, false
	}
	switch e.state {
	case StateClosed:
		return true, false
	case StateOpen:
		if b.nowFn().Sub(e.openedAt) >= b.cooldown {
			e.state = StateHalfOpen
			e.probe = true
			return true, true
		}
		return false, false
	case StateHalfOpen:
		if e.probe {
			return false, false // a probe is already in flight
		}
		e.probe = true
		return true, true
	}
	return true, false
}

// RecordSuccess resets the channel×model (closing an open circuit). Returns
// "circuit_recovered" when the state actually changed.
func (b *Breaker) RecordSuccess(channelID int64, model string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	e := b.entries[breakerKey(channelID, model)]
	if e == nil {
		return ""
	}
	was := e.state
	e.failures, e.state, e.probe = 0, StateClosed, false
	if was != StateClosed {
		return "circuit_recovered"
	}
	return ""
}

// RecordFailure counts a retryable failure. Returns one of "", the returned
// action string is recorded into failure logs:
// "circuit_opened" | "circuit_probe_failed".
func (b *Breaker) RecordFailure(channelID int64, model string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := breakerKey(channelID, model)
	e := b.entries[k]
	if e == nil {
		e = &breakerEntry{}
		b.entries[k] = e
	}
	e.failures++
	switch e.state {
	case StateHalfOpen:
		e.state, e.openedAt, e.probe = StateOpen, b.nowFn(), false
		return "circuit_probe_failed"
	default:
		if e.failures >= b.threshold {
			e.state, e.openedAt = StateOpen, b.nowFn()
			return "circuit_opened"
		}
	}
	return ""
}

// Forget drops breaker state for every model of a channel (deleted or edited).
func (b *Breaker) Forget(channelID int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	prefix := strconv.FormatInt(channelID, 10) + "|"
	for k := range b.entries {
		if strings.HasPrefix(k, prefix) {
			delete(b.entries, k)
		}
	}
}

// Snapshot returns the current state of all tracked channel×model circuits.
func (b *Breaker) Snapshot() []BreakerStatus {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]BreakerStatus, 0, len(b.entries))
	for k, e := range b.entries {
		idStr, model, _ := strings.Cut(k, "|")
		id, _ := strconv.ParseInt(idStr, 10, 64)
		st := BreakerStatus{
			ChannelID: id,
			Model:     model,
			State:     e.state.String(),
			Failures:  e.failures,
			Reason:    "auth",
		}
		if e.state == StateOpen {
			st.OpenedAt = e.openedAt.UTC().Format(time.RFC3339)
			st.RecoverInMS = b.cooldown.Milliseconds() - b.nowFn().Sub(e.openedAt).Milliseconds()
			if st.RecoverInMS < 0 {
				st.RecoverInMS = 0
			}
		}
		out = append(out, st)
	}
	return out
}
