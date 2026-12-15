package store

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestSharedStateAtomics_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := int64(91001)
	model := "state-test-" + time.Now().Format("150405.000000000")

	lease, err := st.AcquireSchedulerSlot(ctx, ch, model, "inst-a", 1, time.Minute)
	if err != nil || lease == "" {
		t.Fatalf("acquire: %q %v", lease, err)
	}
	second, err := st.AcquireSchedulerSlot(ctx, ch, model, "inst-b", 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if second != "" {
		t.Fatal("global limit should reject second slot")
	}
	if err := st.ReleaseSchedulerSlot(ctx, lease); err != nil {
		t.Fatal(err)
	}
	third, err := st.AcquireSchedulerSlot(ctx, ch, model, "inst-b", 1, time.Minute)
	if err != nil || third == "" {
		t.Fatalf("reacquire: %v", err)
	}
	_ = st.ReleaseSchedulerSlot(ctx, third)

	allowed, probe, err := st.AllowBreaker(ctx, ch, model, time.Second)
	if err != nil || !allowed || probe {
		t.Fatalf("breaker allow: %v %v %v", allowed, probe, err)
	}
	action, err := st.RecordBreakerResult(ctx, ch, model, false, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if action != "circuit_opened" {
		t.Fatalf("action=%q", action)
	}
	allowed, _, err = st.AllowBreaker(ctx, ch, model, time.Second)
	if err != nil || allowed {
		t.Fatalf("breaker open should reject: %v %v", allowed, err)
	}
	time.Sleep(1100 * time.Millisecond)
	allowed, probe, err = st.AllowBreaker(ctx, ch, model, time.Second)
	if err != nil || !allowed || !probe {
		t.Fatalf("half-open probe: %v %v %v", allowed, probe, err)
	}
	if action, err = st.RecordBreakerResult(ctx, ch, model, true, 1, time.Second); err != nil || action != "circuit_recovered" {
		t.Fatalf("recover action=%q err=%v", action, err)
	}
}

func TestSharedAIMD_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := int64(91002)
	model := "aimd-" + time.Now().Format("150405.000000000")
	lease, err := st.AcquireSchedulerSlot(ctx, ch, model, "inst", 2, time.Minute)
	if err != nil || lease == "" {
		t.Fatalf("seed acquire: %v", err)
	}
	_ = st.ReleaseSchedulerSlot(ctx, lease)
	for i := 0; i < 5; i++ {
		if err := st.RecordSchedulerOutcome(ctx, ch, model, "", 10, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	state, err := st.GetSchedulerState(ch, model)
	if err != nil {
		t.Fatal(err)
	}
	if state.Limit != 3 {
		t.Fatalf("expected initial+1=3, got %d", state.Limit)
	}
	// AIMD limit_ 升到 3 后，共享槽位也必须允许 3 个并发（不能永远按 initial=2 卡死）。
	var held []string
	for i := 0; i < 3; i++ {
		lease, err := st.AcquireSchedulerSlot(ctx, ch, model, "inst", 2, time.Minute)
		if err != nil || lease == "" {
			t.Fatalf("AIMD 提升后第 %d 个共享槽位获取失败: lease=%q err=%v", i+1, lease, err)
		}
		held = append(held, lease)
	}
	if extra, err := st.AcquireSchedulerSlot(ctx, ch, model, "inst", 2, time.Minute); err != nil || extra != "" {
		t.Fatalf("超过 AIMD limit 应拒绝: lease=%q err=%v", extra, err)
	}
	for _, lease := range held {
		_ = st.ReleaseSchedulerSlot(ctx, lease)
	}
	if err := st.RecordSchedulerOutcome(ctx, ch, model, "rate_limited", 10, time.Second); err != nil {
		t.Fatal(err)
	}
	state, err = st.GetSchedulerState(ch, model)
	if err != nil {
		t.Fatal(err)
	}
	if state.Limit != 1 || state.RateLimitedUntil == "" {
		t.Fatalf("unexpected state %+v", state)
	}
}

func TestSharedRateLimit_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	ch := int64(91003)
	model := "rate-" + time.Now().Format("150405.000000000")
	window := time.Now().UTC().Truncate(time.Minute).Format(time.RFC3339)
	for i := 0; i < 2; i++ {
		ok, err := st.TakeRateLimitToken(ctx, ch, model, window, 2)
		if err != nil || !ok {
			t.Fatalf("take %d: %v %v", i, ok, err)
		}
	}
	ok, err := st.TakeRateLimitToken(ctx, ch, model, window, 2)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("third token should be rejected")
	}
}

func TestSharedStateTwoInstances_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	ctx := context.Background()
	a, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ch := int64(91004)
	model := "two-" + time.Now().Format("150405.000000000")
	lease, err := a.AcquireSchedulerSlot(ctx, ch, model, "inst-a", 1, time.Minute)
	if err != nil || lease == "" {
		t.Fatalf("a acquire: %v", err)
	}
	other, err := b.AcquireSchedulerSlot(ctx, ch, model, "inst-b", 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if other != "" {
		t.Fatal("instance B should see instance A slot")
	}
	_ = a.ReleaseSchedulerSlot(ctx, lease)
	other, err = b.AcquireSchedulerSlot(ctx, ch, model, "inst-b", 1, time.Minute)
	if err != nil || other == "" {
		t.Fatalf("b reacquire: %v", err)
	}
	_ = b.ReleaseSchedulerSlot(ctx, other)

	if _, err := a.RecordBreakerResult(ctx, ch, model, false, 1, time.Second); err != nil {
		t.Fatal(err)
	}
	allowed, _, err := b.AllowBreaker(ctx, ch, model, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("instance B should see breaker open from A")
	}
}
