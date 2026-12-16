package gateway

import (
	"testing"
	"time"

	"github.com/rlds/model-relay/store"
)

func TestFailureConsumesAttempt(t *testing.T) {
	for _, kind := range []string{KindAuth, KindSpendLimit, KindRateLimited, KindRateLimitedCloud, KindRateLimitedChannel} {
		if failureConsumesAttempt(kind) {
			t.Fatalf("kind %s must not consume retry budget", kind)
		}
	}
	for _, kind := range []string{KindTimeout, KindConnection, KindHTTP5xx, KindHTTPError} {
		if !failureConsumesAttempt(kind) {
			t.Fatalf("kind %s should consume retry budget", kind)
		}
	}
}

// TestOrderedCandidatesLowersFailedSource：源健康度只作同层同负载的次级
// 排序键；降权源在负载/空闲轮转允许时仍会重新参与（见 rotation_fix_test.go）。
func TestOrderedCandidatesLowersFailedSource(t *testing.T) {
	g := &Gateway{
		Sched:          NewScheduler(4, 16, time.Second, 0),
		sourcePenalty:  make(map[int64]sourcePenaltyState),
		sourceAuthFail: make(map[int64]bool),
	}
	first := &store.Channel{ID: 1, Name: "auth-failed", ModelName: "m", Priority: 10, Enabled: true}
	second := &store.Channel{ID: 2, Name: "healthy", ModelName: "m", Priority: 10, Enabled: true}

	g.lowerSourcePriority(first, KindAuth)
	ordered := g.orderedCandidates([]*store.Channel{first, second}, "m")
	if ordered[0] != second {
		t.Fatalf("auth-failed source must be lowered, got first=%s", ordered[0].Name)
	}
	if g.sourcePenaltyFor(first.ID) == 0 {
		t.Fatal("penalty should remain until decay or recovery")
	}

	g.restoreSourcePriority(first.ID)
	if g.sourcePenaltyFor(first.ID) != 0 {
		t.Fatal("success/recovery must restore source priority")
	}
}

func TestAllCandidatesSpendLimited(t *testing.T) {
	channels := []*store.Channel{{ID: 1}, {ID: 2}}
	upModels := map[int64]string{1: "m1", 2: "m2"}
	limited := map[string]bool{"1|m1": true}
	if allCandidatesSpendLimited(channels, upModels, limited) {
		t.Fatal("only one candidate limited; must not stop failover")
	}
	limited["2|m2"] = true
	if !allCandidatesSpendLimited(channels, upModels, limited) {
		t.Fatal("all candidates spend-limited; must stop retry loop")
	}
}
