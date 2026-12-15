package relay

import "testing"

// TestDefaultSettingsQueueWait 锁定数据面阻塞策略：满载/TPM 配额用尽时
// 默认排队 65s（覆盖分钟级配额窗口），而不是立即返回 429 congested。
func TestDefaultSettingsQueueWait(t *testing.T) {
	if got := DefaultSettings().QueueWaitSec; got != 65 {
		t.Fatalf("default queue_wait_sec = %d, want 65", got)
	}
	if got := DefaultSettings().SpendLimitCooldownSec; got != 120 {
		t.Fatalf("default spend_limit_cooldown_sec = %d, want 120", got)
	}
}
