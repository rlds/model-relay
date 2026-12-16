package relay

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	relayapi "github.com/rlds/model-relay/api"
	relayconfig "github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
)

// 端到端：MySQL store + 真实 gateway + api handler + httptest 上游。
// 需要 MODEL_RELAY_TEST_DSN（隔离测试库）。
func TestRelayDataPlane_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := store.OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var body map[string]interface{}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-test","object":"chat.completion","created":1,"model":"it-model","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer upstream.Close()

	name := "it-" + time.Now().Format("150405.000000000")
	ch, err := st.CreateChannel(&store.Channel{Name: name, Provider: "openai", ModelName: "it-model", Models: store.StringList{"it-model"}, Endpoint: upstream.URL + "/v1", APIKey: "sk-upstream", Enabled: true, MaxTokens: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.DeleteChannel(ch.ID) }()
	tok, secret, err := st.CreateToken("agent:"+name, []string{"it-model"}, "auto", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.DeleteToken(tok.ID) }()
	if err := st.CreateAgentRelayToken(&store.AgentRelayToken{AgentNickname: name, RelayTokenID: tok.ID, TokenPrefix: tok.KeyPrefix, SecretCipher: []byte("enc"), BaseURL: "http://relay.test", AllowedModels: `["it-model"]`, Status: "active"}); err != nil {
		t.Fatal(err)
	}

	cfg := &relayconfig.Config{MaxAttempts: 1, InitialConcurrency: 1, MaxConcurrency: 2, DefaultTPM: 1000, UpstreamTimeoutSec: 10, UpstreamIdleTimeoutSec: 10, BreakerThreshold: 3, BreakerCooldownSec: 30, RateLimitCooldownSec: 5, SpendLimitCooldownSec: 5, QueueWaitSec: 0, AdminKey: "admin"}
	gw := gateway.New(st, cfg, slog.Default())
	srv := relayapi.NewServer(cfg, st, gw, slog.Default())
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	reqBody := `{"model":"it-model","messages":[{"role":"user","content":"hello"}]}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var out map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["id"] != "chatcmpl-test" {
		t.Fatalf("unexpected response: %v", out)
	}

	logs, err := st.ListRequestLogs(10, store.RequestLogFilter{Model: "it-model"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatal("no request log")
	}
	if logs[0].AgentNickname != name {
		t.Fatalf("agent nickname=%q want %q", logs[0].AgentNickname, name)
	}
	if logs[0].HTTPStatus != 200 {
		t.Fatalf("http status %d", logs[0].HTTPStatus)
	}
}
