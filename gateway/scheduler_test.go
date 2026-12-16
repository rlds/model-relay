package gateway

import (
	"testing"
	"time"

	"github.com/rlds/model-relay/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSchedulerAutoTPMStartsAtThreeAndGrows(t *testing.T) {
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 2, Max: 16, RateCool: time.Second, SpendCool: time.Second,
		MaxTransient: time.Second, DefaultTPM: 3,
	})
	now := time.Unix(1000, 0)
	s.nowFn = func() time.Time { return now }

	s.SetAutoTPM(1, "m", 3, 12)
	assert.Equal(t, 3, s.EffectiveTPM(1, "m"), "自动 TPM 初始值应为 3")

	for i := 0; i < 3; i++ {
		require.True(t, s.TryAcquire(1, "m"))
		s.Release(1, "m")
	}
	now = now.Add(21 * time.Second)
	s.NoteSuccess(1, "m")
	assert.Equal(t, 4, s.EffectiveTPM(1, "m"), "成功且窗口用满后应自动升档")
}

func TestSchedulerAutoTPMCappedByHardMax(t *testing.T) {
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 2, Max: 16, RateCool: time.Second, SpendCool: time.Second,
		MaxTransient: time.Second, DefaultTPM: 3,
	})
	now := time.Unix(2000, 0)
	s.nowFn = func() time.Time { return now }
	s.SetAutoTPM(1, "m", 3, 4)

	for round := 0; round < 5; round++ {
		for i := 0; i < 4; i++ {
			if s.TryAcquire(1, "m") {
				s.Release(1, "m")
			}
		}
		now = now.Add(21 * time.Second)
		s.NoteSuccess(1, "m")
	}
	assert.Equal(t, 4, s.EffectiveTPM(1, "m"), "自动 TPM 不得超过 hardMax")
}

func TestSchedulerHealthPenaltyDemotesPersistentFailures(t *testing.T) {
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 2, Max: 16, RateCool: time.Second, SpendCool: time.Second,
		MaxTransient: time.Minute, DefaultTPM: 3,
	})
	now := time.Unix(3000, 0)
	s.nowFn = func() time.Time { return now }

	ch1 := &store.Channel{ID: 1, Name: "flaky", ModelName: "m", Models: store.StringList{"m"}, Enabled: true}
	ch2 := &store.Channel{ID: 2, Name: "healthy", ModelName: "m", Models: store.StringList{"m"}, Enabled: true}
	s.SetTPM(1, "m", 10)
	s.SetTPM(2, "m", 10)

	// 单次失败只冷却，不降权；连续第二次失败开始降权。
	s.NoteFailure(1, "m", KindTimeout)
	s.NoteFailure(1, "m", KindTimeout)

	ordered := s.OrderCandidates([]*store.Channel{ch1, ch2}, "m")
	require.Len(t, ordered, 2)
	assert.Equal(t, int64(2), ordered[0].ID, "持续失败的渠道应被降权到健康渠道之后")
}

// TestSchedulerOrderHealthTieBreak：源健康度只做“同层同负载”的次级排序键。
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
		t.Fatalf("idle penalized sources must outrank loaded healthy source, got C first")
	}

	// 同层同负载时按 LRU 轮询：最久未用的 A 必须先被选中。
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

// TestSchedulerHealthPenaltyDoesNotStarve：调度器内部的持续失败降权也只能
// 作为同层同负载的次级键；否则高 penalty 源永远排不到前面而无法恢复。
func TestSchedulerHealthPenaltyDoesNotStarve(t *testing.T) {
	now := time.Unix(8_000_000, 0)
	s := NewSchedulerOpts(SchedulerOptions{
		Initial: 2, Max: 4,
		RateCool: 5 * time.Second, SpendCool: 2 * time.Minute,
		MaxTransient: 30 * time.Second, DefaultTPM: 0,
	})
	s.nowFn = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		s.NoteFailure(1, "m", KindConnection)
	}
	now = now.Add(40 * time.Second) // 越过瞬时退避，但健康惩罚仍在

	var penalty, streak int
	for _, st := range s.Snapshot() {
		if st.ChannelID == 1 && st.Model == "m" {
			penalty, streak = st.HealthPenalty, st.FailureStreak
		}
	}
	if penalty < 2 {
		t.Fatalf("health_penalty=%d, want >=2 (streak=%d)", penalty, streak)
	}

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

// TestSchedulerHealthPenaltyDecays：持续失败降权按 1 分钟/档衰减，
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
