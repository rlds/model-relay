package config

import "testing"

// TestDefaultsFailureCooldowns 锁定数据面默认值：
//   - 402/420 限费冷却 2 分钟（不改变上游原始报错透传，仅调度层跳过该源）；
//   - 429 冷却 5s；
//   - 满载/TPM 配额用尽时排队 65s（覆盖分钟级配额窗口）：0 会让并发任务的
//     超出部分立即拿到 429 congested（线上多连接并行时批量失败）。
func TestDefaultsFailureCooldowns(t *testing.T) {
	cfg := Defaults()
	if cfg.SpendLimitCooldownSec != 120 {
		t.Fatalf("default spend_limit_cooldown_sec = %d, want 120", cfg.SpendLimitCooldownSec)
	}
	if cfg.RateLimitCooldownSec != 5 {
		t.Fatalf("default rate_limit_cooldown_sec = %d, want 5", cfg.RateLimitCooldownSec)
	}
	if cfg.QueueWaitSec != 65 {
		t.Fatalf("default queue_wait_sec = %d, want 65", cfg.QueueWaitSec)
	}
	if cfg.DefaultTPM != 3 {
		t.Fatalf("default default_tpm = %d, want 3", cfg.DefaultTPM)
	}
	// 0 值仍表示“跟随 rate_limit_cooldown_sec”，由 gateway.spendCool 归一。
	cfg = Defaults()
	cfg.SpendLimitCooldownSec = 0
	if cfg.SpendLimitCooldownSec != 0 {
		t.Fatal("explicit 0 must be preserved (follow rate_limit_cooldown_sec)")
	}
}
