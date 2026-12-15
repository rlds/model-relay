package gateway

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// upstreamGuard 实现"首响应超时 + 空闲超时"两阶段超时语义：
//
//  1. 首响应阶段（等待上游响应头）：非流式上游要把内容全部生成完才返回
//     响应头，期间零字节可观测，用长超时 ttfb 兜底；流式上游的响应头
//     本就该秒回，等头阶段直接按短超时 idle 判定（等不到头 = 无输出）。
//  2. 传输阶段：响应开始后**没有总时长限制**——每收到一段数据就按 idle
//     重置空闲计时器，只要上游持续输出，请求永远不会因超时被掐断；
//     连续 idle 时长内没有任何新数据（真正的挂起）才判失败。
//
// ttfb/idle <= 0 分别表示对应阶段完全禁用超时。
type upstreamGuard struct {
	parent context.Context
	ctx    context.Context
	cancel context.CancelFunc
	ttfb   time.Duration // 等待响应头的上限（非流式）
	first  time.Duration // 响应头到达后、首段正文数据之前的等待上限（大 prompt 首字延迟）
	idle   time.Duration // 任意两段数据之间的最大间隔（也是流式等头的上限）

	mu    sync.Mutex
	timer *time.Timer // nil = 已停止或未启用

	fired atomic.Bool // 本守卫的超时计时器已触发（区别于 parent 被取消）
}

func newUpstreamGuard(parent context.Context, ttfb, idle time.Duration) *upstreamGuard {
	return newUpstreamGuardPhases(parent, ttfb, 0, idle)
}

// newUpstreamGuardPhases 三阶段守卫：等头 ttfb → 等首字节 first → 块间空闲 idle。
// first<=0 时退化为「等头后直接按 idle 判定」。
func newUpstreamGuardPhases(parent context.Context, ttfb, first, idle time.Duration) *upstreamGuard {
	ctx, cancel := context.WithCancel(parent)
	g := &upstreamGuard{parent: parent, ctx: ctx, cancel: cancel, ttfb: ttfb, first: first, idle: idle}
	if ttfb > 0 {
		g.timer = time.AfterFunc(ttfb, func() {
			g.fired.Store(true)
			g.cancel()
		})
	}
	return g
}

// Ctx returns the attempt context bound to this guard.
func (g *upstreamGuard) Ctx() context.Context { return g.ctx }

// TTFB returns the first-response timeout (<=0 means disabled).
func (g *upstreamGuard) TTFB() time.Duration { return g.ttfb }

// Idle returns the inter-byte idle timeout (<=0 means disabled).
func (g *upstreamGuard) Idle() time.Duration { return g.idle }

// afterHeaders switches the timer from the TTFB phase to the first-byte phase
// right after the upstream response headers arrived. 大上下文/推理模型的
// 首字节延迟可能远超块间空闲阈值（实测 60 万 token prompt 首字 >30s），
// 因此首字节阶段单独用更长的 first 超时。
func (g *upstreamGuard) afterHeaders() {
	d := g.first
	if d <= 0 {
		d = g.idle
	}
	if d <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.timer != nil {
		g.timer.Reset(d)
	}
}

// First 返回首字节阶段超时（<=0 表示沿用 idle）。
func (g *upstreamGuard) First() time.Duration {
	if g.first > 0 {
		return g.first
	}
	return g.idle
}

// onActivity restarts the idle timer; called on every body byte received.
func (g *upstreamGuard) onActivity() {
	if g.idle <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.timer != nil {
		g.timer.Reset(g.idle)
	}
}

// firedByTimeout reports whether the failure was caused by our own timeout
// (as opposed to the parent context being canceled by the client).
func (g *upstreamGuard) firedByTimeout() bool {
	return g.fired.Load() && g.parent.Err() == nil
}

// Cancel stops the timer and cancels the attempt context.
func (g *upstreamGuard) Cancel() {
	g.mu.Lock()
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
	g.mu.Unlock()
	g.cancel()
}

// activityBody wraps an upstream response body so that every successful
// read restarts the idle timer. 数据持续流动 = 永不超时。
type activityBody struct {
	io.ReadCloser
	guard *upstreamGuard
}

func (b activityBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.guard.onActivity()
	}
	return n, err
}
