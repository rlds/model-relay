package gateway

import (
	"context"
	"testing"
	"time"

	"model-relay/internal/store"
)

// TestSchedulerTryAcquireRelease：槽位占用/释放与渠道×模型隔离。
func TestSchedulerTryAcquireRelease(t *testing.T) {
	s := NewScheduler(2, 8, 50*time.Millisecond, 0)

	// 同渠道同模型：最多同时 initial=2 个
	if !s.TryAcquire(1, "glm") {
		t.Fatal("first acquire should succeed")
	}
	if !s.TryAcquire(1, "glm") {
		t.Fatal("second acquire should succeed")
	}
	if s.TryAcquire(1, "glm") {
		t.Fatal("third acquire must be rejected (limit 2)")
	}
	// 同渠道不同模型：独立槽位，不受 glm 占用影响
	if !s.TryAcquire(1, "deepseek") {
		t.Fatal("same channel different model must be independent")
	}
	// 不同渠道同模型：独立槽位
	if !s.TryAcquire(2, "glm") {
		t.Fatal("different channel must be independent")
	}
	// 释放后再取
	s.Release(1, "glm")
	if !s.TryAcquire(1, "glm") {
		t.Fatal("acquire after release should succeed")
	}
}

// TestSchedulerAIMDLearning：429 减限、成功且饱和升限、冷却窗口。
func TestSchedulerAIMDLearning(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	s := NewScheduler(4, 8, 5*time.Second, 0)
	s.nowFn = func() time.Time { return now }

	// 占满 4 个 → 饱和
	for i := 0; i < 4; i++ {
		if !s.TryAcquire(9, "m") {
			t.Fatal("acquire within limit should succeed")
		}
	}
	if s.TryAcquire(9, "m") {
		t.Fatal("beyond limit must be rejected")
	}
	// 429 → limit 4→3，槽位进入冷却
	s.NoteFailure(9, "m", KindRateLimited)
	if s.TryAcquire(9, "m") {
		t.Fatal("cooling slot must reject new requests")
	}
	// 冷却结束后（在途 4 ≥ limit 3）仍满载
	now = now.Add(6 * time.Second)
	if s.TryAcquire(9, "m") {
		t.Fatal("in-flight 4 >= reduced limit 3, must stay busy")
	}
	// 全部释放后可入
	for i := 0; i < 4; i++ {
		s.Release(9, "m")
	}
	if !s.TryAcquire(9, "m") {
		t.Fatal("after release acquire should succeed")
	}

	// 升限：需求饱和（3 个在途 = limit 3）+ 成功 + 超过防抖间隔 + 429 冷却已过（30s）
	now = now.Add(31 * time.Second)
	if !s.TryAcquire(9, "m") || !s.TryAcquire(9, "m") {
		t.Fatal("acquire to saturate limit 3")
	}
	s.NoteSuccess(9, "m")
	got := s.slotState(9, "m")
	if got.limit != 4 {
		t.Fatalf("saturated success should raise limit 3→4, got %d", got.limit)
	}

	// 未饱和的成功不升限
	for i := 0; i < 3; i++ {
		s.Release(9, "m")
	}
	now = now.Add(11 * time.Second)
	s.NoteSuccess(9, "m")
	if got := s.slotState(9, "m"); got.limit != 4 {
		t.Fatalf("unsaturated success must not raise limit, got %d", got.limit)
	}

	// 上限封顶：反复饱和成功不超 cap
	for i := 0; i < 20; i++ {
		now = now.Add(11 * time.Second)
		s.NoteSuccess(9, "m") // 每轮都视为饱和（saturated 保持）
	}
	if got := s.slotState(9, "m"); got.limit > 8 {
		t.Fatalf("limit must be capped at 8, got %d", got.limit)
	}
}

// TestSchedulerOrderCandidates：空闲优先 → 有余量 → 满载 → 冷却。
func TestSchedulerOrderCandidates(t *testing.T) {
	now := time.Unix(2_000_000, 0)
	s := NewScheduler(2, 8, 5*time.Second, 0)
	s.nowFn = func() time.Time { return now }

	a := &store.Channel{ID: 1, Name: "A", ModelName: "m", Enabled: true}
	b := &store.Channel{ID: 2, Name: "B", ModelName: "m", Enabled: true}
	c := &store.Channel{ID: 3, Name: "C", ModelName: "m", Enabled: true}
	d := &store.Channel{ID: 4, Name: "D", ModelName: "m", Enabled: true}

	// A 空闲；B 占 1（active）；C 占满 2（busy）；D 刚被限流（cooling）
	if !s.TryAcquire(2, "m") {
		t.Fatal("B acquire 1")
	}
	if !s.TryAcquire(3, "m") || !s.TryAcquire(3, "m") {
		t.Fatal("C acquire 2")
	}
	s.NoteFailure(4, "m", KindRateLimited)

	// Router 给的顺序是 [a,b,c,d]（priority 同层）；调度重排后期望
	// idle(A) → active(B) → busy(C) → cooling(D)
	got := s.OrderCandidates([]*store.Channel{a, b, c, d}, "m")
	names := ""
	for _, ch := range got {
		names += ch.Name
	}
	if names != "ABCD" {
		t.Fatalf("order want ABCD (idle→active→busy→cooling), got %s", names)
	}

	// B 也满载 → AB 变 busy 层，A 仍最前
	if !s.TryAcquire(2, "m") {
		t.Fatal("B acquire 2")
	}
	got = s.OrderCandidates([]*store.Channel{a, b, c, d}, "m")
	if got[0].Name != "A" || got[1].Name != "B" || got[2].Name != "C" {
		t.Fatalf("order wrong: %s", names)
	}

	// 释放 A 的槽 → 不影响（A 本来 idle）
	s.Release(3, "m")
	s.Release(3, "m")
	got = s.OrderCandidates([]*store.Channel{a, b, c, d}, "m")
	if got[0].Name != "A" || got[1].Name != "C" {
		t.Fatalf("released C should come before busy B: %v", got)
	}

	// 快照状态正确（快照只含出现过槽位的渠道：B busy / C active / D cooling；
	// A 从未占用 → 不在快照里，排序时按 idle 对待）
	snap := s.Snapshot()
	byKey := map[string]SlotStatus{}
	for _, st := range snap {
		byKey[st.Model+"@"+string(rune('0'+st.ChannelID))] = st
	}
	if byKey["m@2"].State != "busy" {
		t.Fatalf("B want busy, got %+v", byKey["m@2"])
	}
	if byKey["m@3"].State != "idle" {
		t.Fatalf("C want idle (both slots released), got %+v", byKey["m@3"])
	}
	if byKey["m@4"].State != "cooling" {
		t.Fatalf("D want cooling, got %+v", byKey["m@4"])
	}
}

// slotState 测试辅助：读一个槽位的 limit。
func (s *Scheduler) slotState(channelID int64, model string) (out struct {
	limit int
}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.slots[slotKey{channelID, model}]
	if sl != nil {
		out.limit = sl.limit
	}
	return
}

// TestSchedulerWaitWake：槽位释放唤醒等待者。
func TestSchedulerWaitWake(t *testing.T) {
	s := NewScheduler(1, 4, time.Second, 0)
	if !s.TryAcquire(1, "m") {
		t.Fatal("acquire should succeed")
	}
	woken := make(chan bool, 1)
	go func() { woken <- s.Wait(context.Background(), 2*time.Second) }()
	time.Sleep(50 * time.Millisecond)
	s.Release(1, "m")
	select {
	case ok := <-woken:
		if !ok {
			t.Fatal("waiter should be woken by release")
		}
	case <-time.After(time.Second):
		t.Fatal("waiter not woken")
	}
}

// TestSchedulerWaitTimeout：无释放时按超时返回 false。
func TestSchedulerWaitTimeout(t *testing.T) {
	s := NewScheduler(1, 4, time.Second, 0)
	start := time.Now()
	if s.Wait(context.Background(), 60*time.Millisecond) {
		t.Fatal("no release → timeout false expected")
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Fatal("wait should honor timeout duration")
	}
}

// TestSchedulerForget：渠道删除清掉其全部模型槽位。
func TestSchedulerForget(t *testing.T) {
	s := NewScheduler(2, 8, time.Second, 0)
	if !s.TryAcquire(7, "a") || !s.TryAcquire(7, "b") {
		t.Fatal("acquire should succeed")
	}
	s.NoteFailure(7, "a", KindRateLimited)
	s.Forget(7)
	// 状态清零：重新可入，且无冷却
	if !s.TryAcquire(7, "a") || !s.TryAcquire(7, "a") {
		t.Fatal("forget must reset slot state (in-flight cleared)")
	}
	if len(s.Snapshot()) == 0 {
		t.Fatal("snapshot should now track fresh slots")
	}
}

// TestUpstreamErrorMessage：openai/anthropic/扁平/非 JSON 各形态提取。
func TestUpstreamErrorMessage(t *testing.T) {
	cases := []struct {
		body string
		want string
	}{
		{`{"error":{"message":"Rate limit exceeded","code":"rate_limit_exceeded"}}`, "rate_limit_exceeded: Rate limit exceeded"},
		{`{"error":{"message":"云端供应商id: qianfan, 模型id: deepseek-v4.1-flash, 云端报错信息: Rate limit reached for TPM","type":"rate_limit_exceeded"}}`, "rate_limit_exceeded: 云端供应商id: qianfan, 模型id: deepseek-v4.1-flash, 云端报错信息: Rate limit reached for TPM"},
		{`{"type":"error","error":{"type":"authentication_error","message":"bad key"}}`, "authentication_error: bad key"},
		{`{"message":"plain flat error","code":42}`, "42: plain flat error"},
		{`{"error":"string error form"}`, "string error form"},
		{`{"foo":"bar"}`, ""},
		{``, ""},
		{`not json`, ""},
	}
	for _, c := range cases {
		if got := UpstreamErrorMessage([]byte(c.body)); got != c.want {
			t.Errorf("UpstreamErrorMessage(%s) = %q, want %q", c.body, got, c.want)
		}
	}
}

// TestSchedulerTPMWindow：每分钟请求数上限（滚动窗口令牌）。
func TestSchedulerTPMWindow(t *testing.T) {
	now := time.Unix(3_000_000, 0)
	s := NewScheduler(8, 8, time.Second, 1) // defaultTPM=1
	s.nowFn = func() time.Time { return now }

	// 第 1 个请求占用本分钟配额
	if !s.TryAcquire(1, "m") {
		t.Fatal("first request within TPM quota")
	}
	s.Release(1, "m")
	// 同一分钟内第 2 个请求被拒（tpm=1）
	if s.TryAcquire(1, "m") {
		t.Fatal("second request in the same minute must be rejected (tpm=1)")
	}
	// 快照：tpm_wait 状态 + 已用 1
	snap := s.Snapshot()
	if len(snap) != 1 || snap[0].State != "tpm_wait" || snap[0].TPM != 1 || snap[0].TPMUsed != 1 {
		t.Fatalf("slot should be tpm_wait with tpm=1 used=1, got %+v", snap)
	}
	if snap[0].RecoverInMS <= 0 || snap[0].RecoverInMS > 60_000 {
		t.Fatalf("tpm_wait recover in (0,60s], got %dms", snap[0].RecoverInMS)
	}

	// 61 秒后窗口滑出：可再请求
	now = now.Add(61 * time.Second)
	if !s.TryAcquire(1, "m") {
		t.Fatal("after the window slides out the request must be allowed")
	}

	// 同渠道其他模型独立配额
	if !s.TryAcquire(1, "other") {
		t.Fatal("different model has its own TPM quota")
	}
}

// TestSchedulerSetTPM：渠道 tpm_limit 修改即时生效（0=不限）。
func TestSchedulerSetTPM(t *testing.T) {
	now := time.Unix(4_000_000, 0)
	s := NewScheduler(8, 8, time.Second, 1)
	s.nowFn = func() time.Time { return now }

	if !s.TryAcquire(5, "m") {
		t.Fatal("first request ok")
	}
	s.Release(5, "m")
	if s.TryAcquire(5, "m") {
		t.Fatal("tpm=1 should reject the second request")
	}
	// 渠道参数改成 3/分钟：立刻可再入 2 个（窗口已有 1 条记录）
	s.SetTPM(5, "m", 3)
	s.mu.Lock()
	s.slots[slotKey{5, "m"}].tpmWaitUntil = time.Time{} // 清掉 tpm=1 时设置的等待
	s.mu.Unlock()
	if !s.TryAcquire(5, "m") || !s.TryAcquire(5, "m") {
		t.Fatal("tpm=3 should allow 2 more in this window")
	}
	if s.TryAcquire(5, "m") {
		t.Fatal("4th request in the window must be rejected (tpm=3)")
	}
	// 改成 0（不限）：不再受分钟配额约束
	s.SetTPM(5, "m", 0)
	for i := 0; i < 5; i++ {
		if !s.TryAcquire(5, "m") {
			t.Fatal("tpm=0 means unlimited per-minute requests")
		}
	}
}

// TestSchedulerOrderTPMWait：tpm_wait 层排在 busy 之后、cooling 之前。
func TestSchedulerOrderTPMWait(t *testing.T) {
	now := time.Unix(5_000_000, 0)
	s := NewScheduler(1, 4, time.Second, 0)
	s.nowFn = func() time.Time { return now }

	a := &store.Channel{ID: 1, Name: "A", ModelName: "m", Enabled: true}
	b := &store.Channel{ID: 2, Name: "B", ModelName: "m", Enabled: true}
	c := &store.Channel{ID: 3, Name: "C", ModelName: "m", Enabled: true}
	d := &store.Channel{ID: 4, Name: "D", ModelName: "m", Enabled: true}

	// A idle；B 占满（busy，limit=1）；C 配额用尽（tpm_wait）；D 限流冷却（cooling）
	if !s.TryAcquire(2, "m") {
		t.Fatal("B acquire (fills limit=1)")
	}
	s.SetTPM(3, "m", 1)
	if !s.TryAcquire(3, "m") {
		t.Fatal("C first request consumes quota")
	}
	s.Release(3, "m")
	// 此时 C 的窗口已满：第二次 TryAcquire 被拒并设置 tpmWaitUntil
	if s.TryAcquire(3, "m") {
		t.Fatal("C quota exhausted, second request rejected")
	}
	s.NoteFailure(4, "m", KindRateLimited)

	got := s.OrderCandidates([]*store.Channel{a, b, c, d}, "m")
	names := ""
	for _, ch := range got {
		names += ch.Name
	}
	if names != "ABCD" {
		t.Fatalf("order want A(idle) B(busy) C(tpm_wait) D(cooling), got %s", names)
	}
}

// TestSchedulerFailurePolicy：失败类型 → 降温方式。
// 关键语义：限流/限费/瞬时故障都只冷却，绝不把渠道变成不可用（无熔断语义）；
// 只有 auth 交给 Breaker（不在 Scheduler 处理）。
func TestSchedulerFailurePolicy(t *testing.T) {
	now := time.Unix(6_000_000, 0)
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 4, Max: 8,
		RateCool: 5 * time.Second, SpendCool: 2 * time.Minute,
		MaxTransient: 30 * time.Second, DefaultTPM: 0,
	})
	s.nowFn = func() time.Time { return now }

	// 限流：并发上限 -1，冷却 5s，原因 rate_limited
	s.NoteFailure(1, "m", KindRateLimited)
	snap := s.Snapshot()
	if snap[0].State != "cooling" || snap[0].CoolReason != KindRateLimited {
		t.Fatalf("429 → cooling/rate_limited, got %+v", snap[0])
	}
	if snap[0].Limit != 3 {
		t.Fatalf("429 should lower limit 4→3, got %d", snap[0].Limit)
	}
	// 5s 后恢复可入（自动恢复，不是不可用）
	now = now.Add(6 * time.Second)
	if !s.TryAcquire(1, "m") {
		t.Fatal("rate-limited slot must auto-recover after cooldown (not unavailable)")
	}
	s.Release(1, "m")

	// 限费：冷却 2 分钟，并发上限不变（不是并发问题）
	s.NoteFailure(2, "m", KindSpendLimit)
	snap = s.Snapshot()
	var slot2 SlotStatus
	for _, st := range snap {
		if st.ChannelID == 2 {
			slot2 = st
		}
	}
	if slot2.State != "cooling" || slot2.CoolReason != KindSpendLimit {
		t.Fatalf("402/420 → cooling/spend_limit, got %+v", slot2)
	}
	if slot2.Limit != 4 {
		t.Fatalf("spend limit must not change concurrency limit, got %d", slot2.Limit)
	}
	// 2 分钟冷却期内不得重新选中同一耗尽源（默认 spend_limit_cooldown_sec=120）
	now = now.Add(119 * time.Second)
	if s.TryAcquire(2, "m") {
		t.Fatalf("spend-limited slot must stay cooling for 2min, re-acquired at +119s")
	}
	now = now.Add(2 * time.Second)
	if !s.TryAcquire(2, "m") {
		t.Fatal("spend-limited slot must auto-recover after 2min cooldown")
	}
	s.Release(2, "m")

	// 瞬时故障：指数退避 2s → 4s → 8s，成功清零
	s.NoteFailure(3, "m", KindConnection)
	first := s.slotState2(3, "m")
	if !first.coolUntil.After(now) {
		t.Fatal("transient failure should set a cooldown")
	}
	w1 := first.coolUntil.Sub(now)
	now = now.Add(3 * time.Second) // 等第一次退避结束
	s.NoteFailure(3, "m", KindConnection)
	w2 := s.slotState2(3, "m").coolUntil.Sub(now)
	if w2 <= w1 {
		t.Fatalf("transient backoff must escalate: first=%s second=%s", w1, w2)
	}
	// 成功清零退避
	s.Release(3, "m")
	s.NoteSuccess(3, "m")
	if got := s.slotState2(3, "m").transientStreak; got != 0 {
		t.Fatalf("success must reset transient streak, got %d", got)
	}

	// auth（token 失效）：不产生调度冷却（由 Breaker 判不可用）
	s.NoteFailure(4, "m", KindAuth)
	snap = s.Snapshot()
	for _, st := range snap {
		if st.ChannelID == 4 && st.State == "cooling" {
			t.Fatalf("auth must be handled by Breaker, not scheduler cooling: %+v", st)
		}
	}
}

// slotState2 测试辅助：读槽位内部状态。
func (s *Scheduler) slotState2(channelID int64, model string) *modelSlot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.slot(slotKey{channelID, model})
}

// TestSchedulerOrderHealthTieBreak：源健康度只做“同层同负载”的次级排序键。
// 同负载时健康源优先；健康源一旦有了负载，空闲的降权源必须排在它前面
// （健康度不能覆盖空闲/负载轮转，否则并发时会退化成单源打满）。
func TestSchedulerOrderHealthTieBreak(t *testing.T) {
	s := NewScheduler(4, 16, time.Second, 8)
	a := &store.Channel{ID: 1, Name: "A", ModelName: "m", Enabled: true, Priority: 5}
	b := &store.Channel{ID: 2, Name: "B", ModelName: "m", Enabled: true, Priority: 5}
	c := &store.Channel{ID: 3, Name: "C", ModelName: "m", Enabled: true, Priority: 5}
	health := map[int64]int{1: 1, 2: 1} // A、B 被降权，C 健康

	got := s.OrderCandidatesWithHealth([]*store.Channel{a, b, c}, "m", health)
	if got[0].ID != c.ID {
		t.Fatalf("healthy source should lead on equal load, got channel %d", got[0].ID)
	}

	// C 承接一笔（TPM 窗口负载 1/8），A/B 空闲且降权 → A/B 必须优先
	if !s.TryAcquire(c.ID, "m") {
		t.Fatal("acquire C")
	}
	s.NoteSuccess(c.ID, "m")
	s.Release(c.ID, "m")
	got = s.OrderCandidatesWithHealth([]*store.Channel{a, b, c}, "m", health)
	if got[0].ID == c.ID {
		t.Fatalf("idle penalized sources must outrank loaded healthy source, got C first: %v", []int64{got[0].ID})
	}

	// 同层同负载时按 LRU 轮询：让 A/B/C 的窗口负载一致（各承接 1 笔），
	// 再手工设置“最近使用时间”，最久未用的 A 必须先被选中。
	for _, id := range []int64{a.ID, b.ID} {
		if !s.TryAcquire(id, "m") {
			t.Fatalf("acquire channel %d", id)
		}
		s.NoteSuccess(id, "m")
		s.Release(id, "m")
	}
	s.mu.Lock()
	s.slots[slotKey{a.ID, "m"}].lastUsed = time.Now().Add(-3 * time.Minute)
	s.slots[slotKey{b.ID, "m"}].lastUsed = time.Now().Add(-2 * time.Minute)
	s.slots[slotKey{c.ID, "m"}].lastUsed = time.Now().Add(-time.Minute)
	s.mu.Unlock()
	got = s.OrderCandidatesWithHealth([]*store.Channel{a, b, c}, "m", nil)
	if got[0].ID != a.ID {
		t.Fatalf("LRU tie-break should pick least recently used A, got channel %d", got[0].ID)
	}
}

// TestSchedulerHealthPenaltyDoesNotStarve：调度器内部的持续失败降权
// （health_penalty）也只能作为同层同负载的次级键，不能压过空闲/负载轮转；
// 否则被降权源永远排在先、拿不到请求，就永远没有成功来恢复权重。
func TestSchedulerHealthPenaltyDoesNotStarve(t *testing.T) {
	now := time.Unix(8_000_000, 0)
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 2, Max: 4,
		RateCool: 5 * time.Second, SpendCool: 2 * time.Minute,
		MaxTransient: 30 * time.Second, DefaultTPM: 0,
	})
	s.nowFn = func() time.Time { return now }

	// 源 A：连续 3 次瞬时失败 → healthPenalty=2，并进入短暂冷却。
	for i := 0; i < 3; i++ {
		s.NoteFailure(1, "m", KindConnection)
	}
	// 越过瞬时退避冷却（8s），但衰减未走完：healthPenalty 仍生效。
	now = now.Add(40 * time.Second)

	var penalty, streak int
	for _, st := range s.Snapshot() {
		if st.ChannelID == 1 && st.Model == "m" {
			penalty, streak = st.HealthPenalty, st.FailureStreak
		}
	}
	if penalty < 2 {
		t.Fatalf("health_penalty=%d, want >=2 (streak=%d)", penalty, streak)
	}

	// B/C 各占用一个槽位 → 处于 active（有余量、load>0）层。
	if !s.TryAcquire(2, "m") || !s.TryAcquire(3, "m") {
		t.Fatal("acquire B/C slots failed")
	}
	chs := []*store.Channel{
		{ID: 1, Name: "penalized", Enabled: true, Priority: 5},
		{ID: 2, Name: "b", Enabled: true, Priority: 5},
		{ID: 3, Name: "c", Enabled: true, Priority: 5},
	}
	for round := 0; round < 3; round++ {
		ordered := s.OrderCandidatesWithHealth(chs, "m", nil)
		if len(ordered) != 3 || ordered[0].ID != 1 {
			got := make([]int64, 0, len(ordered))
			for _, c := range ordered {
				got = append(got, c.ID)
			}
			t.Fatalf("round %d: penalized idle source must be preferred over active sources, got %v", round, got)
		}
	}
}

// TestSchedulerHealthPenaltyDecays：持续失败降权按 1 分钟/档衰减；
// 即使源一直没有成功请求，也不会永久被排除在轮转之外。
func TestSchedulerHealthPenaltyDecays(t *testing.T) {
	now := time.Unix(9_000_000, 0)
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 2, Max: 4,
		RateCool: 5 * time.Second, SpendCool: time.Minute,
		MaxTransient: 30 * time.Second, DefaultTPM: 0,
	})
	s.nowFn = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		s.NoteFailure(7, "m", KindConnection) // penalty=2
	}
	now = now.Add(40 * time.Second)
	if got := healthPenaltyOf(s, 7, "m"); got != 2 {
		t.Fatalf("penalty at +40s = %d, want 2", got)
	}
	now = now.Add(30 * time.Second) // 累计 70s → 衰减 1
	if got := healthPenaltyOf(s, 7, "m"); got != 1 {
		t.Fatalf("penalty at +70s = %d, want 1", got)
	}
	now = now.Add(2 * time.Minute) // 累计 190s → 归零
	if got := healthPenaltyOf(s, 7, "m"); got != 0 {
		t.Fatalf("penalty at +190s = %d, want 0", got)
	}
}

func healthPenaltyOf(s *Scheduler, channelID int64, model string) int {
	for _, st := range s.Snapshot() {
		if st.ChannelID == channelID && st.Model == model {
			return st.HealthPenalty
		}
	}
	return -1
}
