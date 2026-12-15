// Package state 定义 model-relay 的调度/熔断状态后端抽象。
//
// 单一状态源原则：一次运行只能装配一种实现——
//   - 单机版：不注入 Shared（gateway.Shared == nil），调度/熔断完全在进程内；
//   - server 多实例：注入 MySQL 共享实现（*store.Store 满足本接口），
//     并发槽、AIMD、冷却、熔断、分钟配额跨实例一致。
//
// 禁止再出现“本地内存 + 共享状态同时作为决策源”的叠加模式。
package state

import (
	"context"
	"time"
)

// Shared 是多实例共享状态后端接口。
//
// 方法语义与原 model-relay/store 的 R11 原子操作保持一致；实现方必须
// 用短事务/行锁保证跨实例原子性。
type Shared interface {
	// AllowBreaker 原子判断熔断状态并抢占 half-open 探测额度。
	AllowBreaker(ctx context.Context, channelID int64, model string, cooldown time.Duration) (allowed, isProbe bool, err error)

	// RecordBreakerResult 记录一次熔断结果，返回状态变迁动作（可为空）。
	RecordBreakerResult(ctx context.Context, channelID int64, model string, success bool, threshold int, cooldown time.Duration) (action string, err error)

	// AcquireSchedulerSlot 获取 channel×model 全局并发槽，返回租约 ID。
	AcquireSchedulerSlot(ctx context.Context, channelID int64, model, instanceID string, limit int, ttl time.Duration) (leaseID string, err error)

	// ReleaseSchedulerSlot 释放并发槽（幂等）。
	ReleaseSchedulerSlot(ctx context.Context, leaseID string) error

	// RenewSchedulerLease 续期全局租约（长流场景）。
	RenewSchedulerLease(ctx context.Context, leaseID string, ttl time.Duration) error

	// RecordSchedulerOutcome 记录成功/失败反馈，驱动共享 AIMD 与冷却。
	RecordSchedulerOutcome(ctx context.Context, channelID int64, model, kind string, maxLimit int, cooldown time.Duration) error

	// TakeRateLimitToken 原子占用一次 channel×model 分钟窗口配额。
	TakeRateLimitToken(ctx context.Context, channelID int64, model, windowStart string, limit int) (bool, error)

	// CleanupExpiredSchedulerLeases 回收实例崩溃遗留的过期租约。
	CleanupExpiredSchedulerLeases(ctx context.Context, limit int) (int, error)
}

// SlotState 是共享状态的槽位快照（管理面全局展示用）。
type SlotState struct {
	ChannelID        int64
	Model            string
	InFlight         int
	Limit            int
	Successes        int64
	Failures         int64
	RateLimitedUntil time.Time
	UpdatedAt        time.Time
}

// Snapshotter 是可选接口：共享状态后端提供全局槽位快照。
// 单机版本地调度器的快照不走这里（直接读进程内 Scheduler）。
type Snapshotter interface {
	SchedulerSlots(ctx context.Context) ([]SlotState, error)
}

// InstanceState 是多实例存活信息（管理面展示/排障用）。
type InstanceState struct {
	InstanceID string
	StartedAt  string
	LastSeenAt string
	Version    string
	Ready      bool
}

// InstanceLister 是可选接口：共享状态后端可列出存活实例。
type InstanceLister interface {
	Instances(ctx context.Context) ([]InstanceState, error)
}
