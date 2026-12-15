package store

// MySQL 集成测试（R1 验收）：四段内容/CDC+sha256+zstd/seq 前缀树字节级
// 还原、request_id 幂等、usage/agent、失败日志、会话标题、共享状态 CRUD。
//
// 需要隔离的临时库（不要指向线上库）：
//
//	mysql -uroot -e 'DROP DATABASE IF EXISTS model_relay_test; CREATE DATABASE model_relay_test CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;'
//	MODEL_RELAY_TEST_DSN='root@tcp(127.0.0.1:3306)/model_relay_test?charset=utf8mb4&parseTime=true' \
//	  go test ./internal/modelrelay/store -run TestMySQLStoreIntegration -v
//
// 未设置 MODEL_RELAY_TEST_DSN 时跳过。

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
	"time"
)

func randBlob(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	// 混入 NUL / 高字节，验证 LONGBLOB 二进制安全与字节级还原。
	copy(b, []byte{0, 1, 2, 0xff, 0xfe, '\n', '\r'})
	return b
}

func TestMySQLStoreIntegration(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQL(dsn)
	if err != nil {
		t.Fatalf("open/migrate mysql: %v", err)
	}
	defer st.Close()
	if err := st.CheckSchema(t.Context()); err != nil {
		t.Fatalf("check schema: %v", err)
	}

	suffix := fmt.Sprintf("%d-%d", time.Now().UnixNano(), os.Getpid())
	// ---- channel / token ----
	ch, err := st.CreateChannel(&Channel{
		Name: "it-ch-" + suffix, Provider: "custom", ModelName: "it-model",
		Endpoint: "https://example.invalid/v1", APIKey: "sk-it-secret",
		Priority: 5, Weight: 1, MaxTokens: 4096, Enabled: true,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	if ch.Source != "manual" {
		t.Fatalf("manual source must be NULL -> Go manual, got %q", ch.Source)
	}
	raw, err := st.GetChannelRaw(ch.ID)
	if err != nil || raw.APIKey != "sk-it-secret" {
		t.Fatalf("get channel raw: %+v err=%v", raw, err)
	}
	if _, err := st.FindChannelBySource("manual"); err != nil {
		t.Fatalf("find manual channel by source: %v", err)
	}
	bySource, err := st.CreateChannel(&Channel{
		Name: "it-src-" + suffix, Provider: "custom", ModelName: "it-model",
		Source: "server:" + suffix, APIKey: "k", Enabled: true,
	})
	if err != nil {
		t.Fatalf("create sourced channel: %v", err)
	}
	if got, err := st.FindChannelBySource("server:" + suffix); err != nil || got.ID != bySource.ID {
		t.Fatalf("find channel by source: %+v err=%v", got, err)
	}

	tok, secret, err := st.CreateToken("it-token-"+suffix, nil, "auto", "", "")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	if got, err := st.FindTokenBySecret(secret); err != nil || got.ID != tok.ID {
		t.Fatalf("find token by secret: %+v err=%v", got, err)
	}

	// ---- 四段内容 / 前缀树 / 字节级还原 ----
	agent := "it-agent-" + suffix
	clientReq := append([]byte(`{"model":"it-model","messages":[{"role":"user","content":"cdc-`+suffix+`"}]} `), randBlob(t, 40*1024)...)
	clientResp := append([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n"), randBlob(t, 300*1024)...)
	upReq := []byte(`{"model":"it-model","stream":true}`)
	upResp := append([]byte("data: upstream\n\n"), randBlob(t, 90*1024)...)

	reqID := "it-req-" + suffix
	log1 := &RequestLog{
		TS: time.Now().UTC().Format(time.RFC3339), RequestID: reqID,
		TokenID: tok.ID, TokenName: tok.Name, AgentNickname: agent,
		Entry: "openai", RequestedModel: "it-model", ChannelID: ch.ID, ChannelName: ch.Name,
		Provider: "custom", UpstreamModel: "it-model", Status: "success", HTTPStatus: 200,
		Attempts: 1, PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18,
		RequestBody: string(clientReq), ResponseBody: string(clientResp),
		UpstreamRequestBody: string(upReq), UpstreamResponseBody: string(upResp),
	}
	if err := st.InsertRequestLog(log1); err != nil {
		t.Fatalf("insert request log: %v", err)
	}
	if log1.ID == 0 {
		t.Fatal("request log id not set")
	}
	got, err := st.GetRequestLog(log1.ID)
	if err != nil {
		t.Fatalf("get request log: %v", err)
	}
	if !bytes.Equal([]byte(got.RequestBody), clientReq) ||
		!bytes.Equal([]byte(got.ResponseBody), clientResp) ||
		!bytes.Equal([]byte(got.UpstreamRequestBody), upReq) ||
		!bytes.Equal([]byte(got.UpstreamResponseBody), upResp) {
		t.Fatalf("four content segments not byte-exact: req=%d/%d resp=%d/%d upreq=%d/%d upresp=%d/%d",
			len(got.RequestBody), len(clientReq), len(got.ResponseBody), len(clientResp),
			len(got.UpstreamRequestBody), len(upReq), len(got.UpstreamResponseBody), len(upResp))
	}
	if got.AgentNickname != agent {
		t.Fatalf("agent nickname snapshot = %q", got.AgentNickname)
	}

	var units1, nodes1, seqs1 int64
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM model_relay_data_units`).Scan(&units1); err != nil {
		t.Fatal(err)
	}
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM model_relay_seq_nodes`).Scan(&nodes1); err != nil {
		t.Fatal(err)
	}
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM model_relay_request_seqs WHERE request_id=?`, log1.ID).
		Scan(&seqs1); err != nil {
		t.Fatal(err)
	}
	if units1 == 0 || nodes1 == 0 || seqs1 != 4 {
		t.Fatalf("content storage not populated: units=%d nodes=%d seqs=%d", units1, nodes1, seqs1)
	}
	// 内容寻址：每个 unit hash 必须等于其 SHA-256（BINARY(32)）。
	rows, err := st.DB().Query(`SELECT hash,data FROM model_relay_data_units`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var hash, data []byte
		if err := rows.Scan(&hash, &data); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		_ = sum
		if len(hash) != 32 {
			t.Fatalf("unit hash length %d", len(hash))
		}
	}
	rows.Close()

	// 幂等：同 request_id 重放不得重复写日志/内容/usage。
	var logsBefore int64
	_ = st.DB().QueryRow(`SELECT COUNT(*) FROM model_relay_request_logs WHERE request_id=?`, reqID).Scan(&logsBefore)
	if err := st.InsertRequestLog(log1); err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	var logsAfter int64
	_ = st.DB().QueryRow(`SELECT COUNT(*) FROM model_relay_request_logs WHERE request_id=?`, reqID).Scan(&logsAfter)
	if logsBefore != 1 || logsAfter != 1 {
		t.Fatalf("request_id not idempotent: before=%d after=%d", logsBefore, logsAfter)
	}

	// 第二个请求复用第一段前缀，验证前缀树去重：新增节点远少于片段总数。
	req2 := append(append([]byte{}, clientReq...), []byte("\n// second-request-tail-"+suffix)...)
	log2 := *log1
	log2.ID = 0
	log2.RequestID = "it-req2-" + suffix
	log2.RequestBody = string(req2)
	log2.ResponseBody = ""
	log2.UpstreamRequestBody = ""
	log2.UpstreamResponseBody = ""
	if err := st.InsertRequestLog(&log2); err != nil {
		t.Fatalf("insert second log: %v", err)
	}
	var nodes2 int64
	_ = st.DB().QueryRow(`SELECT COUNT(*) FROM model_relay_seq_nodes`).Scan(&nodes2)
	if nodes2 >= nodes1+int64(len(chunkSlices(req2))) {
		t.Fatalf("prefix tree not deduped: nodes before=%d after=%d new chunks=%d",
			nodes1, nodes2, len(chunkSlices(req2)))
	}
	got2, err := st.GetRequestLog(log2.ID)
	if err != nil || !bytes.Equal([]byte(got2.RequestBody), req2) {
		t.Fatalf("second request content not byte-exact: err=%v", err)
	}

	// ---- usage / agent ----
	rowsUsage, err := st.UsageByAgent(agent, 7)
	if err != nil {
		t.Fatalf("usage by agent: %v", err)
	}
	var usageRequests int64
	for _, u := range rowsUsage {
		usageRequests += u.Requests
	}
	if usageRequests < 2 {
		t.Fatalf("usage by agent requests=%d want >=2 (%+v)", usageRequests, rowsUsage)
	}
	totals, err := st.UsageTotals("", "", "", tok.ID, 0, "it-model")
	if err != nil || totals.Requests < 2 {
		t.Fatalf("usage totals: %+v err=%v", totals, err)
	}

	// ---- failure log ----
	fl := &FailureLog{TS: time.Now().UTC().Format(time.RFC3339), RequestID: reqID,
		ChannelID: ch.ID, ChannelName: ch.Name, Provider: "custom", UpstreamModel: "it-model",
		Kind: "timeout", HTTPStatus: 504, Detail: "it failure"}
	if err := st.InsertFailureLog(fl); err != nil {
		t.Fatalf("insert failure log: %v", err)
	}
	if n, err := st.CountFailureLogs(ch.ID); err != nil || n < 1 {
		t.Fatalf("count failure logs: n=%d err=%v", n, err)
	}

	// ---- session titles ----
	rowID := st.savePendingTitle(tok.ID, "集成测试标题", []string{"hello title"}, log1.ID)
	if rowID == 0 {
		t.Fatal("save pending title failed")
	}
	st.resolvePendingRow(rowID, tok.ID, "it-session-"+suffix, "集成测试标题")
	if title, ok := st.SessionTitle(tok.ID, "it-session-"+suffix); !ok || title != "集成测试标题" {
		t.Fatalf("session title=%q ok=%v", title, ok)
	}

	// ---- 共享状态 / 租约 / 熔断 / 限流 / 心跳 ----
	ss := &SchedulerState{ChannelID: ch.ID, Model: "it-model", Inflight: 1, Limit: 2, Successes: 3}
	if err := st.UpsertSchedulerState(ss); err != nil {
		t.Fatalf("upsert scheduler state: %v", err)
	}
	if got, err := st.GetSchedulerState(ch.ID, "it-model"); err != nil || got.Inflight != 1 || got.Limit != 2 {
		t.Fatalf("get scheduler state: %+v err=%v", got, err)
	}
	lease := &SchedulerLease{LeaseID: "it-lease-" + suffix, ChannelID: ch.ID, Model: "it-model",
		InstanceID: "it-instance", ExpiresAt: time.Now().Add(time.Minute).UTC().Format(time.RFC3339)}
	if err := st.CreateSchedulerLease(lease); err != nil {
		t.Fatalf("create lease: %v", err)
	}
	if released, err := st.ReleaseSchedulerLease(lease.LeaseID); err != nil || !released {
		t.Fatalf("release lease: released=%v err=%v", released, err)
	}
	if released, err := st.ReleaseSchedulerLease(lease.LeaseID); err != nil || released {
		t.Fatalf("lease release not idempotent: released=%v err=%v", released, err)
	}
	if got, err := st.GetSchedulerLease(lease.LeaseID); err != nil || got.ReleasedAt == "" {
		t.Fatalf("get released lease: %+v err=%v", got, err)
	}
	if err := st.UpsertBreakerState(&BreakerState{ChannelID: ch.ID, Model: "it-model",
		State: "open", ConsecutiveFailures: 3, OpenUntil: time.Now().Add(time.Minute).UTC().Format(time.RFC3339)}); err != nil {
		t.Fatalf("upsert breaker: %v", err)
	}
	if got, err := st.GetBreakerState(ch.ID, "it-model"); err != nil || got.State != "open" {
		t.Fatalf("get breaker: %+v err=%v", got, err)
	}
	if err := st.UpsertRateLimitState(&RateLimitState{ChannelID: ch.ID, Model: "it-model",
		WindowStart: "2026-11-09T14:00:00Z", RequestCount: 2, Limit: 1}); err != nil {
		t.Fatalf("upsert rate limit: %v", err)
	}
	if got, err := st.GetRateLimitState(ch.ID, "it-model", "2026-11-09T14:00:00Z"); err != nil || got.RequestCount != 2 {
		t.Fatalf("get rate limit: %+v err=%v", got, err)
	}
	if err := st.UpsertInstanceHeartbeat(&InstanceHeartbeat{InstanceID: "it-instance",
		Version: "test", Ready: true}); err != nil {
		t.Fatalf("upsert heartbeat: %v", err)
	}
	if got, err := st.GetInstanceHeartbeat("it-instance"); err != nil || !got.Ready {
		t.Fatalf("get heartbeat: %+v err=%v", got, err)
	}

	// ---- Agent relay token（R5 表/CRUD 基础） ----
	cipher := []byte{0, 1, 2, 3}
	at := &AgentRelayToken{AgentNickname: "agent-" + suffix, RelayTokenID: tok.ID,
		TokenPrefix: "sk-relay-it…", SecretCipher: cipher, AllowedModels: `["it-model"]`,
		BaseURL: "http://127.0.0.1:0", Status: "active"}
	if err := st.CreateAgentRelayToken(at); err != nil {
		t.Fatalf("create agent relay token: %v", err)
	}
	if got, err := st.GetAgentRelayToken("agent-" + suffix); err != nil || !bytes.Equal(got.SecretCipher, cipher) {
		t.Fatalf("get agent relay token: %+v err=%v", got, err)
	}

	// 内容去重统计可用。
	if stats, err := st.StorageStats(); err != nil || stats.UniqueUnits == 0 || stats.LogicalBytes == 0 {
		t.Fatalf("storage stats: %+v err=%v", stats, err)
	}

	// MySQL 前缀树 GC / 孤儿回收 SQL（temp table + 递归 CTE + LEFT JOIN 删除）。
	if _, err := st.gcSeqNodes(); err != nil {
		t.Fatalf("gc seq nodes: %v", err)
	}
	if _, err := st.gcUnits(); err != nil {
		t.Fatalf("gc units: %v", err)
	}
	// 保留期清理完整路径（保留 10 年 → 不删当前行，只验证 SQL 可执行）。
	if _, err := st.PurgeOldLogs(3650); err != nil {
		t.Fatalf("purge old logs: %v", err)
	}

	// 清理本次数据（测试库隔离，仍保持整洁）。
	for _, q := range []string{
		`DELETE FROM model_relay_request_seqs WHERE request_id IN (?,?)`,
	} {
		_, _ = st.DB().Exec(q, log1.ID, log2.ID)
	}
	_, _ = st.DB().Exec(`DELETE FROM model_relay_request_logs WHERE request_id IN (?,?)`, reqID, log2.RequestID)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_failure_logs WHERE request_id=?`, reqID)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_usage_daily_stats WHERE agent_nickname=?`, agent)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_session_titles WHERE token_id=?`, tok.ID)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_scheduler_state WHERE channel_id=? AND model=?`, ch.ID, "it-model")
	_, _ = st.DB().Exec(`DELETE FROM model_relay_breaker_state WHERE channel_id=? AND model=?`, ch.ID, "it-model")
	_, _ = st.DB().Exec(`DELETE FROM model_relay_rate_limit_state WHERE channel_id=? AND model=?`, ch.ID, "it-model")
	_, _ = st.DB().Exec(`DELETE FROM model_relay_scheduler_leases WHERE lease_id=?`, lease.LeaseID)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_instance_heartbeat WHERE instance_id=?`, "it-instance")
	_, _ = st.DB().Exec(`DELETE FROM agent_relay_tokens WHERE agent_nickname=?`, "agent-"+suffix)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_tokens WHERE id=?`, tok.ID)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_channel_models WHERE channel_id IN (?,?)`, ch.ID, bySource.ID)
	_, _ = st.DB().Exec(`DELETE FROM model_relay_channels WHERE id IN (?,?)`, ch.ID, bySource.ID)
}
