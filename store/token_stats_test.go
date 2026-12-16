package store

import (
	"database/sql"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/rlds/model-relay/schema"
)

func newStatStore(t *testing.T) *Store {
	t.Helper()
	path := t.TempDir() + "/relay.db"
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.MigrateSQLite(db); err != nil {
		t.Fatal(err)
	}
	st := OpenSQLiteDB(db)
	t.Cleanup(func() { st.Close() })
	return st
}

// insertStatLog 写入一条请求日志（内部会实时累加用量统计）。
func insertStatLog(t *testing.T, st *Store, ts string, tokenID int64, tokenName string,
	channelID int64, channelName, upstreamModel string, ok bool,
	in, out, total, cacheRead, cacheCreate int) {
	t.Helper()
	status := "error"
	if ok {
		status = "success"
	}
	l := &RequestLog{
		TS: ts, RequestID: "req-test", TokenID: tokenID, TokenName: tokenName,
		Entry: "openai", RequestedModel: upstreamModel, UpstreamModel: upstreamModel,
		ChannelID: channelID, ChannelName: channelName,
		Status: status, HTTPStatus: map[bool]int{true: 200, false: 429}[ok],
		PromptTokens: in, CompletionTokens: out, TotalTokens: total,
		CacheReadTokens: cacheRead, CacheCreationTokens: cacheCreate,
	}
	if err := st.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
}

// TestUsageStatsThreeDimensions：同一批请求可在 模型 / 令牌×模型 /
// 渠道×模型 / 令牌×渠道×模型 四个维度正确聚合。
func TestUsageStatsThreeDimensions(t *testing.T) {
	st := newStatStore(t)
	insertStatLog(t, st, "2026-10-29T01:00:00Z", 1, "tok-a", 10, "chan-A", "model-X", true, 100, 20, 120, 80, 5)
	insertStatLog(t, st, "2026-10-29T02:00:00Z", 1, "tok-a", 10, "chan-A", "model-X", true, 50, 10, 60, 40, 0)
	insertStatLog(t, st, "2026-10-29T03:00:00Z", 1, "tok-a", 11, "chan-B", "model-X", true, 25, 5, 30, 10, 0)
	insertStatLog(t, st, "2026-10-29T04:00:00Z", 2, "tok-b", 10, "chan-A", "model-Y", true, 10, 5, 15, 0, 2)
	insertStatLog(t, st, "2026-10-29T05:00:00Z", 1, "tok-a", 10, "chan-A", "model-Y", false, 0, 0, 0, 0, 0)

	byModel, err := st.UsageByModel("2026-10-29", "", "", 0, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(byModel) != 2 {
		t.Fatalf("by_model want 2 models, got %d: %+v", len(byModel), byModel)
	}
	mx := byModel[0]
	if mx.Model != "model-X" {
		t.Fatalf("first model should be model-X (most tokens), got %s", mx.Model)
	}
	if mx.Requests != 3 || mx.InputTokens != 175 || mx.OutputTokens != 35 || mx.TotalTokens != 210 {
		t.Fatalf("model-X totals wrong: %+v", mx)
	}
	if mx.CacheReadTokens != 130 || mx.CacheCreationTokens != 5 {
		t.Fatalf("model-X cache wrong: %+v", mx)
	}
	my := byModel[1]
	if my.Model != "model-Y" || my.Requests != 2 || my.Failures != 1 || my.TotalTokens != 15 {
		t.Fatalf("model-Y totals wrong: %+v", my)
	}

	bt, _ := st.UsageByTokenModel("2026-10-29", "", "", 0, 0, "")
	keyTM := map[string]*UsageStat{}
	for _, r := range bt {
		keyTM[r.TokenName+"|"+r.Model] = r
	}
	if r := keyTM["tok-a|model-X"]; r == nil || r.Requests != 3 || r.TotalTokens != 210 {
		t.Fatalf("tok-a|model-X should merge both channels: %+v", r)
	}
	if r := keyTM["tok-b|model-Y"]; r == nil || r.TotalTokens != 15 {
		t.Fatalf("tok-b|model-Y wrong: %+v", r)
	}

	bc, _ := st.UsageByChannelModel("2026-10-29", "", "", 0, 0, "")
	keyCM := map[string]*UsageStat{}
	for _, r := range bc {
		keyCM[r.ChannelName+"|"+r.Model] = r
	}
	if r := keyCM["chan-A|model-X"]; r == nil || r.Requests != 2 || r.TotalTokens != 180 {
		t.Fatalf("chan-A|model-X wrong: %+v", r)
	}
	if r := keyCM["chan-A|model-Y"]; r == nil || r.Requests != 2 || r.Failures != 1 {
		t.Fatalf("chan-A|model-Y wrong: %+v", r)
	}
	if r := keyCM["chan-B|model-X"]; r == nil || r.TotalTokens != 30 {
		t.Fatalf("chan-B|model-X wrong: %+v", r)
	}

	det, _ := st.UsageByTokenModelChannel("2026-10-29", "", "", 0, 0, "")
	if len(det) != 4 {
		t.Fatalf("detail want 4 rows, got %d: %+v", len(det), det)
	}

	if rows, _ := st.UsageByModel("2026-10-29", "", "", 0, 11, ""); len(rows) != 1 || rows[0].Model != "model-X" || rows[0].TotalTokens != 30 {
		t.Fatalf("channel filter failed: %+v", rows)
	}
	if rows, _ := st.UsageByModel("2026-10-29", "", "", 2, 0, ""); len(rows) != 1 || rows[0].Model != "model-Y" {
		t.Fatalf("token filter failed: %+v", rows)
	}
	if rows, _ := st.UsageByModel("2026-10-29", "", "", 0, 0, "model-Y"); len(rows) != 1 || rows[0].TotalTokens != 15 {
		t.Fatalf("model filter failed: %+v", rows)
	}

	if _, err := st.UsageByModel("2026-13-99", "", "", 0, 0, ""); err == nil {
		t.Fatal("invalid date should error")
	}
}

// TestUsageStatsDailyAndGrandTotals：按日合计 + 历史总量。
func TestUsageStatsDailyAndGrandTotals(t *testing.T) {
	st := newStatStore(t)
	insertStatLog(t, st, "2026-10-29T01:00:00Z", 1, "t1", 10, "c1", "m1", true, 10, 5, 15, 3, 1)
	insertStatLog(t, st, "2026-10-29T02:00:00Z", 2, "t2", 10, "c1", "m2", true, 20, 10, 30, 0, 0)
	insertStatLog(t, st, "2026-10-30T01:00:00Z", 1, "t1", 11, "c2", "m1", true, 7, 3, 10, 0, 0)

	daily, err := st.UsageDailyTotals("", "2026-10-29", "2026-10-31", 0, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(daily) != 2 {
		t.Fatalf("want 2 daily rows, got %d: %+v", len(daily), daily)
	}
	if daily[0].Day != "2026-10-30" || daily[1].Day != "2026-10-29" {
		t.Fatalf("daily order want desc, got %s,%s", daily[0].Day, daily[1].Day)
	}
	if d := daily[1]; d.Requests != 2 || d.InputTokens != 30 || d.OutputTokens != 15 || d.TotalTokens != 45 {
		t.Fatalf("2026-10-29 daily totals wrong: %+v", d)
	}

	tot, _ := st.UsageTotals("", "2026-10-29", "2026-10-30", 0, 0, "")
	if tot.Requests != 3 || tot.TotalTokens != 55 || tot.InputTokens != 37 || tot.OutputTokens != 18 {
		t.Fatalf("range totals wrong: %+v", tot)
	}
	if tot.Tokens != 2 || tot.Channels != 2 || tot.Models != 2 {
		t.Fatalf("distinct dims want 2/2/2, got %d/%d/%d", tot.Tokens, tot.Channels, tot.Models)
	}

	g, err := st.UsageGrandTotals()
	if err != nil {
		t.Fatal(err)
	}
	if g.Requests != 3 || g.TotalTokens != 55 || g.CacheReadTokens != 3 || g.CacheCreationTokens != 1 {
		t.Fatalf("grand totals wrong: %+v", g)
	}
}

// TestUsageStatsUpstreamModelAndLive：按实际上游模型归集；实时可见；
// 清空请求日志连带清统计；保留期清理按天生效。
func TestUsageStatsUpstreamModelAndLive(t *testing.T) {
	st := newStatStore(t)
	l := &RequestLog{
		TS: "2026-10-29T01:00:00Z", RequestID: "r1", TokenID: 1, TokenName: "tok",
		Entry: "openai", RequestedModel: "opus5",
		UpstreamModel: "claude-opus-4-5-latest",
		ChannelID:     3, ChannelName: "chan",
		Status: "success", HTTPStatus: 200,
		PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15,
	}
	if err := st.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
	rows, _ := st.UsageByModel("2026-10-29", "", "", 0, 0, "")
	if len(rows) != 1 || rows[0].Model != "claude-opus-4-5-latest" || rows[0].TotalTokens != 15 {
		t.Fatalf("stats must key on upstream model in real time: %+v", rows)
	}

	insertStatLog(t, st, "2026-09-01T01:00:00Z", 1, "tok", 3, "chan", "m", true, 1, 1, 2, 0, 0)
	if err := st.purgeUsageStats("2026-10-15"); err != nil {
		t.Fatal(err)
	}
	if rows, _ := st.UsageByModel("", "", "", 0, 0, ""); len(rows) != 1 || rows[0].Model != "claude-opus-4-5-latest" {
		t.Fatalf("purge should drop only old days: %+v", rows)
	}

	if err := st.ClearRequestLogs(); err != nil {
		t.Fatal(err)
	}
	if rows, _ := st.UsageByModel("", "", "", 0, 0, ""); len(rows) != 0 {
		t.Fatalf("clearing logs must clear usage stats, got %d rows", len(rows))
	}
}

// TestUsageStatsBackfill：存量日志回填三维明细（幂等）。
func TestUsageStatsBackfill(t *testing.T) {
	st := newStatStore(t)
	if _, err := st.db.Exec(`INSERT INTO request_logs
		(ts,request_id,token_id,token_name,entry,requested_model,channel_id,channel_name,provider,upstream_model,
		 status,http_status,attempts,prompt_tokens,completion_tokens,total_tokens,cache_read_tokens,cache_creation_tokens,duration_ms,stream,error)
		VALUES('2026-10-20T05:00:00Z','r1',9,'legacy','openai','req-m','7','ch-legacy','custom','m-real',
		 'success',200,1,30,10,40,5,2,100,0,'')`); err != nil {
		t.Fatal(err)
	}
	st.BackfillUsageStats()
	byModel, _ := st.UsageByModel("", "", "", 0, 0, "")
	if len(byModel) != 1 || byModel[0].Model != "m-real" || byModel[0].TotalTokens != 40 {
		t.Fatalf("backfill by model wrong: %+v", byModel)
	}
	byChan, _ := st.UsageByChannelModel("", "", "", 0, 0, "")
	if len(byChan) != 1 || byChan[0].ChannelName != "ch-legacy" || byChan[0].CacheReadTokens != 5 || byChan[0].CacheCreationTokens != 2 {
		t.Fatalf("backfill by channel wrong: %+v", byChan)
	}
	daily, _ := st.UsageDailyTotals("2026-10-20", "", "", 0, 0, "")
	if len(daily) != 1 || daily[0].Requests != 1 {
		t.Fatalf("backfill daily wrong: %+v", daily)
	}
	st.BackfillUsageStats()
	if byModel, _ := st.UsageByModel("", "", "", 0, 0, ""); len(byModel) != 1 || byModel[0].Requests != 1 {
		t.Fatalf("backfill must be idempotent: %+v", byModel)
	}
	if usageDay("2026-10-20T05:00:00Z") != "2026-10-20" {
		t.Fatalf("usageDay wrong: %s", usageDay("2026-10-20T05:00:00Z"))
	}
}

// TestUsageTotalsEmptyStore 回归：空库/筛选无数据时 SUM 为 NULL，
// 用量统计聚合必须返回 0 而不是扫描错误（模型配置/用量统计页空库场景）。
func TestUsageTotalsEmptyStore(t *testing.T) {
	st := newStatStore(t)
	totals, err := st.UsageTotals("", "", "", 0, 0, "")
	if err != nil {
		t.Fatalf("UsageTotals empty: %v", err)
	}
	if totals.Requests != 0 || totals.TotalTokens != 0 {
		t.Fatalf("unexpected totals: %+v", totals)
	}
	grand, err := st.UsageGrandTotals()
	if err != nil {
		t.Fatalf("UsageGrandTotals empty: %v", err)
	}
	if grand.Requests != 0 {
		t.Fatalf("unexpected grand totals: %+v", grand)
	}
}
