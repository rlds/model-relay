package store

import (
	"os"
	"testing"
	"time"
)

// 可选 MySQL 集成测试：
// MODEL_RELAY_TEST_DSN='root@tcp(127.0.0.1:3306)/model_relay_test?...' go test -run TestMySQLStoreCRUD
func TestMySQLStoreCRUD(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatalf("open mysql: %v", err)
	}
	defer st.Close()
	name := "test-" + time.Now().Format("150405.000000000")
	ch, err := st.CreateChannel(&Channel{
		Name: name, Provider: "custom", ModelName: "test-model",
		Endpoint: "https://example.invalid/v1", APIKey: "sk-test",
		Priority: 1, Enabled: true, MaxTokens: 1024,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	if ch.Source != "manual" || ch.ID == 0 {
		t.Fatalf("unexpected channel: %+v", ch)
	}
	if _, _, err := st.CreateToken("test-token-"+name, nil, "auto", "", ""); err != nil {
		t.Fatalf("create token: %v", err)
	}
	l := &RequestLog{
		TS: time.Now().UTC().Format(time.RFC3339), RequestID: "req-" + name,
		TokenID: 1, TokenName: "test", AgentNickname: "agent-test",
		Entry: "openai", RequestedModel: "test-model", ChannelID: ch.ID,
		ChannelName: ch.Name, Provider: "custom", UpstreamModel: "test-model",
		Status: "success", HTTPStatus: 200, Attempts: 1, TotalTokens: 3,
		RequestBody:          `{"messages":[{"role":"user","content":"hello"}]}`,
		ResponseBody:         `{"choices":[{"message":{"content":"ok"}}]}`,
		UpstreamRequestBody:  `{"model":"test-model"}`,
		UpstreamResponseBody: `{"ok":true}`,
	}
	if err := st.InsertRequestLog(l); err != nil {
		t.Fatalf("insert request log: %v", err)
	}
	got, err := st.GetRequestLog(l.ID)
	if err != nil {
		t.Fatalf("get request log: %v", err)
	}
	if got.RequestBody != l.RequestBody || got.UpstreamResponseBody != l.UpstreamResponseBody {
		t.Fatalf("content not byte-exact: %+v", got)
	}
}

func TestAgentUsageAttribution_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	name := "usage-" + time.Now().Format("150405.000000000")
	tok, _, err := st.CreateToken("agent:"+name, nil, "auto", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateAgentRelayToken(&AgentRelayToken{AgentNickname: name, RelayTokenID: tok.ID, TokenPrefix: tok.KeyPrefix, SecretCipher: []byte("x"), BaseURL: "https://relay.test"}); err != nil {
		t.Fatal(err)
	}
	if got, err := st.AgentNicknameByRelayTokenID(tok.ID); err != nil || got != name {
		t.Fatalf("lookup %q %v", got, err)
	}
	l := &RequestLog{TS: time.Now().UTC().Format(time.RFC3339), RequestID: "usage-req-" + name, TokenID: tok.ID, TokenName: tok.Name, AgentNickname: name, Entry: "openai", RequestedModel: "m", Status: "success", HTTPStatus: 200, Attempts: 1, TotalTokens: 7}
	if err := st.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
	rows, err := st.UsageByAgent(name, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 || rows[0].AgentNickname != name || rows[0].TotalTokens != 7 {
		t.Fatalf("usage rows %+v", rows)
	}
}
