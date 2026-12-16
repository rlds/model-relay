package api

import (
	"context"
	"testing"
	"time"

	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/state"
)

type fakeSnapshotter struct{ slots []state.SlotState }

func (f fakeSnapshotter) SchedulerSlots(context.Context) ([]state.SlotState, error) {
	return f.slots, nil
}

// TestMergeSharedSlots 校验多实例管理面合并规则：全局字段取共享表，
// 本地学习/展示字段保留，共享独有槽位补入。
func TestMergeSharedSlots(t *testing.T) {
	now := time.Now()
	local := []gateway.SlotStatus{{
		ChannelID: 1, Model: "m1", State: "idle", InFlight: 0, Limit: 2,
		TPM: 5, LearnedRPM: 4, LastUsedAt: "2026-12-15T00:00:00Z", LastUsedAgoMS: 1000,
	}}
	shared := []state.SlotState{
		{ChannelID: 1, Model: "m1", InFlight: 3, Limit: 6, Successes: 10, Failures: 1},
		{ChannelID: 2, Model: "m2", InFlight: 1, Limit: 4, Successes: 2,
			RateLimitedUntil: now.Add(30 * time.Second)},
	}
	out := mergeSharedSlots(local, shared)
	if len(out) != 2 {
		t.Fatalf("merged slots = %d, want 2", len(out))
	}
	if out[0].InFlight != 3 || out[0].Limit != 6 || out[0].Successes != 10 {
		t.Fatalf("global fields not merged: %+v", out[0])
	}
	if out[0].State != "active" {
		t.Fatalf("state = %q, want active", out[0].State)
	}
	if out[0].TPM != 5 || out[0].LearnedRPM != 4 || out[0].LastUsedAgoMS != 1000 {
		t.Fatalf("local fields lost: %+v", out[0])
	}
	if out[1].State != "cooling" || out[1].RecoverInMS <= 0 {
		t.Fatalf("shared-only slot cooling not reflected: %+v", out[1])
	}
}
