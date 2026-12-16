package store

import (
	"fmt"
	"testing"
	"time"
)

// TestAvgMSOnSQLite 回归：分时请求量/渠道统计的 avg_ms 必须按整数扫描。
// SQLite 的 CAST(... AS SIGNED) 不带 INTEGER 亲和性，AVG 仍返回 float64，
// 会触发 “converting driver.Value type float64 to a int64”。
func TestAvgMSOnSQLite(t *testing.T) {
	st := newStatStore(t)
	ch, err := st.CreateChannel(&Channel{
		Name: "avg-ms", Provider: "openai", ModelName: "avg-model",
		Models: StringList{"avg-model"}, Enabled: true,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for i, ms := range []int64{10, 20} {
		if err := st.InsertRequestLog(&RequestLog{
			TS: now, RequestID: fmt.Sprintf("avg-%d-%d", time.Now().UnixNano(), i),
			Entry: "openai", RequestedModel: "avg-model", UpstreamModel: "avg-model",
			ChannelID: ch.ID, ChannelName: ch.Name, Status: "success", HTTPStatus: 200,
			Attempts: 1, DurationMS: ms, TotalTokens: 1,
		}); err != nil {
			t.Fatalf("insert log: %v", err)
		}
	}

	points, err := st.RequestTimeseries(24, 0)
	if err != nil {
		t.Fatalf("timeseries: %v", err)
	}
	if len(points) == 0 {
		t.Fatal("timeseries empty")
	}
	if got := points[0].AvgMS; got != 15 {
		t.Fatalf("timeseries avg_ms = %d, want 15", got)
	}

	rows, err := st.ChannelStats(24)
	if err != nil {
		t.Fatalf("channel stats: %v", err)
	}
	var found bool
	for _, r := range rows {
		if r.ChannelID == ch.ID {
			found = true
			if r.AvgMS != 15 {
				t.Fatalf("channel avg_ms = %d, want 15", r.AvgMS)
			}
		}
	}
	if !found {
		t.Fatalf("channel %d not in stats: %+v", ch.ID, rows)
	}
}
