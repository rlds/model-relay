package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
	"github.com/rlds/model-relay/store/sqlite"
)

// ---- mock upstreams ----

// openAIUpstream serves /chat/completions (non-stream + stream).
func openAIUpstream(t *testing.T, failFirst int64, counter *atomic.Int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n := counter.Add(1); n <= failFirst {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"boom"}}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["model"] != "mock-model" {
			w.WriteHeader(400)
			_, _ = w.Write([]byte(`{"error":{"message":"wrong model"}}`))
			return
		}
		if r.Header.Get("Authorization") != "Bearer mock-key" {
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{"error":{"message":"bad key"}}`))
			return
		}
		stream, _ := body["stream"].(bool)
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			for _, c := range []string{"Hel", "lo ", "world"} {
				fmt.Fprintf(w, "data: {\"id\":\"chatcmpl-x\",\"object\":\"chat.completion.chunk\",\"model\":\"mock-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", c)
				flusher.Flush()
			}
			fmt.Fprint(w, `data: {"id":"chatcmpl-x","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`+"\n\n")
			flusher.Flush()
			fmt.Fprint(w, "data: [DONE]\n\n")
			flusher.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"mock-model",
			"choices":[{"index":0,"message":{"role":"assistant","content":"mock says hi"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`))
	}))
}

// anthropicUpstream serves /v1/messages.
func anthropicUpstream(t *testing.T) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/v1/messages") {
			t.Errorf("anthropic path = %q, want suffix /v1/messages", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		if r.Header.Get("x-api-key") != "ak-mock" || r.Header.Get("anthropic-version") == "" {
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"authentication_error","message":"bad key"}}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["max_tokens"] == nil {
			t.Error("anthropic request missing max_tokens")
		}
		if m, ok := body["system"].(string); !ok || m != "be brief" {
			t.Errorf("anthropic system not converted: %v", body["system"])
		}
		stream, _ := body["stream"].(bool)
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			fmt.Fprint(w, `event: message_start`+"\n"+`data: {"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","model":"mock-claude","usage":{"input_tokens":7,"output_tokens":0}}}`+"\n\n")
			flusher.Flush()
			for _, txt := range []string{"Hel", "lo ", "world"} {
				fmt.Fprintf(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":%q}}\n\n", txt)
				flusher.Flush()
			}
			fmt.Fprint(w, `event: message_delta`+"\n"+`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n")
			flusher.Flush()
			fmt.Fprint(w, `event: message_stop`+"\n"+`data: {"type":"message_stop"}`+"\n\n")
			flusher.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","model":"mock-claude",
			"content":[{"type":"text","text":"claude replies"}],
			"stop_reason":"end_turn",
			"usage":{"input_tokens":7,"output_tokens":3}}`))
	}))
}

// ---- harness ----

type fixture struct {
	ts     *httptest.Server
	st     *store.Store
	admin  string
	token  string
	upOpen *httptest.Server
	upAnt  *httptest.Server
	cfg    *config.Config
}

func newFixture(t *testing.T, failFirstOpen int64, counter *atomic.Int64) *fixture {
	return newFixtureWithConfig(t, failFirstOpen, counter, nil)
}

// newFixtureWithConfig 与 newFixture 相同，但允许在构建 gateway 前调整配置
// （用于验证默认/自定义冷却、排队等数据面参数）。
func newFixtureWithConfig(t *testing.T, failFirstOpen int64, counter *atomic.Int64, mutate func(*config.Config)) *fixture {
	t.Helper()
	cfg := config.Defaults()
	cfg.AdminKey = "test-admin-key"
	cfg.BreakerThreshold = 5 // keep breaker quiet unless a test wants it
	cfg.BreakerCooldownSec = 1
	cfg.MaxAttempts = 5
	cfg.UpstreamTimeoutSec = 5
	cfg.InitialConcurrency = 2
	cfg.MaxConcurrency = 8
	cfg.QueueWaitSec = 3
	cfg.RateLimitCooldownSec = 1
	cfg.SpendLimitCooldownSec = 1 // 限费短冷却（真实默认 120s，测试加速）
	cfg.DefaultTPM = 0            // 默认放开 TPM（TPM 语义由 TestE2EChannelTPMLimit 覆盖）
	if mutate != nil {
		mutate(cfg)
	}

	upOpen := openAIUpstream(t, failFirstOpen, counter)
	upAnt := anthropicUpstream(t)

	st, err := sqlite.Open(t.TempDir() + "/relay.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close(); upOpen.Close(); upAnt.Close() })

	gw := gateway.New(st, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	EnableClaudeImport() // 单机版路由：测试覆盖导入接口
	srv := NewServer(cfg, st, gw, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	f := &fixture{ts: ts, st: st, admin: cfg.AdminKey, upOpen: upOpen, upAnt: upAnt, cfg: cfg}

	// seed token + channels
	f.token = f.createToken(t, "e2e", nil)
	f.createChannel(t, "openai-main", "openai", "mock-model", upOpen.URL, "mock-key", 10)
	f.createChannel(t, "claude", "anthropic", "mock-claude", upAnt.URL, "ak-mock", 0)
	return f
}

func (f *fixture) createToken(t *testing.T, name string, allowed []string) string {
	t.Helper()
	body := map[string]any{"name": name}
	if allowed != nil {
		body["allowed_models"] = allowed
	}
	resp := f.doAdmin(t, "POST", "/admin/tokens", body)
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create token: %d %s", resp.StatusCode, b)
	}
	var out struct {
		Secret string `json:"secret"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if out.Secret == "" {
		t.Fatal("empty secret")
	}
	return out.Secret
}

// createTokenMode 创建指定路由模式的令牌（auto/failover/any），返回 secret。
func (f *fixture) createTokenMode(t *testing.T, name, mode string) string {
	t.Helper()
	resp := f.doAdmin(t, "POST", "/admin/tokens", map[string]any{"name": name, "route_mode": mode})
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create token mode=%s: %d %s", mode, resp.StatusCode, b)
	}
	var out struct {
		Secret string `json:"secret"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if out.Secret == "" {
		t.Fatalf("empty secret for mode=%s", mode)
	}
	return out.Secret
}

func (f *fixture) createChannel(t *testing.T, name, provider, model, endpoint, key string, priority int) *store.Channel {
	t.Helper()
	resp := f.doAdmin(t, "POST", "/admin/channels", map[string]any{
		"name": name, "provider": provider, "model_name": model,
		"endpoint": endpoint, "api_key": key, "priority": priority,
		"weight": 1, "max_tokens": 64,
	})
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create channel: %d %s", resp.StatusCode, b)
	}
	var out store.Channel
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	return &out
}

func (f *fixture) doAdmin(t *testing.T, method, path string, body any) *http.Response {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, f.ts.URL+path, &buf)
	req.Header.Set("Authorization", "Bearer "+f.admin)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func (f *fixture) chat(t *testing.T, entry, token, model string, stream bool) (*http.Response, string) {
	t.Helper()
	var payload string
	if entry == "anthropic" {
		payload = fmt.Sprintf(`{"model":%q,"max_tokens":100,"system":"be brief","messages":[{"role":"user","content":"hi"}],"stream":%t}`, model, stream)
	} else {
		payload = fmt.Sprintf(`{"model":%q,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}],"stream":%t}`, model, stream)
	}
	req, _ := http.NewRequest("POST", f.ts.URL+"/v1/"+map[string]string{"openai": "chat/completions", "anthropic": "messages"}[entry],
		strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(b)
}

// ---- tests ----

func TestE2EBasicRouting(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	resp, body := f.chat(t, "openai", f.token, "mock-model", false)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d body %s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "mock says hi") {
		t.Fatalf("unexpected body: %s", body)
	}
	// usage sniffed into request log
	logs := f.getRequestLogs(t)
	if len(logs) != 1 || logs[0].PromptTokens != 10 || logs[0].CompletionTokens != 4 {
		t.Fatalf("request log usage wrong: %+v", logs)
	}
}

func TestE2ESpendLimit420Failover(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// 高优先级渠道永远返回 420（当日费用超额），请求应落到低优先级正常渠道
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(420)
		_, _ = w.Write([]byte(`{"error":{"message":"daily spend limit exceeded"}}`))
	}))
	defer bad.Close()
	ch := f.createChannel(t, "overdrawn", "openai", "mock-model", bad.URL, "overdrawn-key", 20)

	resp, body := f.chat(t, "openai", f.token, "mock-model", false)
	if resp.StatusCode != 200 || !strings.Contains(body, "mock says hi") {
		t.Fatalf("expected failover success, got %d %s", resp.StatusCode, body)
	}
	logs := f.getRequestLogs(t)
	if len(logs) != 1 || logs[0].Attempts != 2 {
		t.Fatalf("expected attempts=2, got %+v", logs)
	}
	fl := f.getFailureLogs(t)
	found := false
	for _, l := range fl {
		if l.ChannelID == ch.ID && l.Kind == "spend_limit" && l.HTTPStatus == 420 {
			found = true
		}
	}
	if !found {
		t.Fatalf("failure log missing spend_limit/420: %+v", fl)
	}
}

func TestE2EFailoverAcrossChannels(t *testing.T) {
	var counter atomic.Int64
	f := newFixture(t, 0, &atomic.Int64{})
	// give "mock-model" a second channel (same mock, alias on anthropic side
	// is not needed; instead add another openai channel with higher priority
	// that fails once then succeeds).
	bad := openAIUpstream(t, 1, &counter)
	defer bad.Close()
	ch := f.createChannel(t, "flaky", "openai", "mock-model", bad.URL, "flaky-key", 20)

	resp, body := f.chat(t, "openai", f.token, "mock-model", false)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d body %s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "mock says hi") {
		t.Fatalf("unexpected body: %s", body)
	}
	logs := f.getRequestLogs(t)
	if len(logs) != 1 || logs[0].Attempts != 2 {
		t.Fatalf("expected attempts=2, got %+v", logs)
	}
	// failure log recorded for the flaky channel
	fl := f.getFailureLogs(t)
	found := false
	for _, l := range fl {
		if l.ChannelID == ch.ID && l.Kind == "http_5xx" {
			found = true
		}
	}
	if !found {
		t.Fatalf("failure log missing: %+v", fl)
	}
}

func TestE2ECrossProtocol(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// openai client → anthropic upstream via alias; raise claude priority so
	// it wins over the openai channel that also serves "mock-model".
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "claude")), map[string]any{
		"aliases": []string{"mock-model"}, "priority": 30,
	})
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("alias update failed: %d %s", resp.StatusCode, b)
	}
	resp.Body.Close()

	r, body := f.chat(t, "openai", f.token, "mock-model", false)
	if r.StatusCode != 200 {
		t.Fatalf("status %d body %s", r.StatusCode, body)
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("bad json: %s", body)
	}
	if out.Choices[0].Message.Content != "claude replies" || out.Usage.PromptTokens != 7 {
		t.Fatalf("conversion wrong: %s", body)
	}
}

func TestE2EAnthropicEntryToOpenAIUpstream(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// anthropic client → openai upstream via alias; raise openai priority so
	// it wins over the claude channel (priority 0).
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "openai-main")), map[string]any{
		"aliases": []string{"mock-claude"}, "priority": 40,
	})
	resp.Body.Close()

	r, body := f.chat(t, "anthropic", f.token, "mock-claude", false)
	if r.StatusCode != 200 {
		t.Fatalf("status %d body %s", r.StatusCode, body)
	}
	var out struct {
		Type    string `json:"type"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("bad json: %s", body)
	}
	if out.Type != "message" || len(out.Content) == 0 || out.Content[0].Text != "mock says hi" || out.Usage.InputTokens != 10 {
		t.Fatalf("conversion wrong: %s", body)
	}
}

func TestE2EStreamingPassthrough(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	resp, body := f.chat(t, "openai", f.token, "mock-model", true)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if !strings.Contains(body, `"content":"Hel"`) || !strings.Contains(body, `"content":"lo "`) || !strings.Contains(body, `"content":"world"`) || !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("stream body wrong: %s", body)
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("content type: %s", resp.Header.Get("Content-Type"))
	}
	logs := f.getRequestLogs(t)
	if len(logs) != 1 || !logs[0].Stream || logs[0].TotalTokens != 8 {
		t.Fatalf("stream usage not sniffed: %+v", logs)
	}
}

func TestE2EStreamingCrossProtocol(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// anthropic upstream (claude channel, priority 30) answers "mock-model";
	// the OpenAI client receives converted chunks.
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "claude")), map[string]any{
		"aliases": []string{"mock-model"}, "priority": 30,
	})
	resp.Body.Close()

	r, body := f.chat(t, "openai", f.token, "mock-model", true)
	if r.StatusCode != 200 {
		t.Fatalf("status %d", r.StatusCode)
	}
	for _, want := range []string{`"role":"assistant"`, `"content":"Hel"`, `"content":"lo "`, `"content":"world"`, `"finish_reason":"stop"`, "data: [DONE]", `"prompt_tokens":7`, `"completion_tokens":3`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in converted stream:\n%s", want, body)
		}
	}
	logs := f.getRequestLogs(t)
	if len(logs) != 1 || logs[0].TotalTokens != 10 {
		t.Fatalf("usage not sniffed from converted stream: %+v", logs)
	}
}

func TestE2EStreamingAnthropicPassthrough(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// anthropic client → anthropic upstream: raw SSE passthrough.
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "claude")), map[string]any{
		"aliases": []string{"mock-model"}, "priority": 30,
	})
	resp.Body.Close()

	r, body := f.chat(t, "anthropic", f.token, "mock-model", true)
	if r.StatusCode != 200 {
		t.Fatalf("status %d", r.StatusCode)
	}
	for _, want := range []string{"event: message_start", `"text":"Hel"`, `"text":"lo "`, `"text":"world"`, "event: message_stop", `"stop_reason":"end_turn"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in passthrough stream:\n%s", want, body)
		}
	}
	logs := f.getRequestLogs(t)
	if len(logs) != 1 || logs[0].PromptTokens != 7 || logs[0].CompletionTokens != 3 {
		t.Fatalf("usage not sniffed: %+v", logs)
	}
}

func TestE2EAuthAndRestrictions(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// no token
	resp, body := f.chat(t, "openai", "", "mock-model", false)
	if resp.StatusCode != 401 {
		t.Fatalf("want 401, got %d %s", resp.StatusCode, body)
	}
	// bad token
	resp, _ = f.chat(t, "openai", "sk-relay-wrong", "mock-model", false)
	if resp.StatusCode != 401 {
		t.Fatalf("want 401, got %d", resp.StatusCode)
	}
	// restricted token
	limited := f.createToken(t, "limited", []string{"mock-claude"})
	resp, _ = f.chat(t, "openai", limited, "mock-model", false)
	if resp.StatusCode != 403 {
		t.Fatalf("want 403, got %d", resp.StatusCode)
	}
	resp, body = f.chat(t, "anthropic", limited, "mock-claude", false)
	if resp.StatusCode != 200 || !strings.Contains(body, "claude replies") {
		t.Fatalf("restricted token should reach allowed model: %d %s", resp.StatusCode, body)
	}
	// unknown model
	resp, _ = f.chat(t, "openai", f.token, "no-such-model", false)
	if resp.StatusCode != 404 {
		t.Fatalf("want 404, got %d", resp.StatusCode)
	}
	// admin auth
	r2, _ := http.NewRequest("GET", f.ts.URL+"/admin/channels", nil)
	r2.Header.Set("Authorization", "Bearer wrong")
	resp2, err := http.DefaultClient.Do(r2)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 401 {
		t.Fatalf("admin guard: want 401, got %d", resp2.StatusCode)
	}
}

func TestE2EModelRewriteOnAlias(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// Alias "m2" on the openai channel: the upstream mock rejects any model
	// other than "mock-model", so a 200 proves the model field was rewritten.
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "openai-main")), map[string]any{
		"aliases": []string{"m2"},
	})
	resp.Body.Close()

	r, body := f.chat(t, "openai", f.token, "m2", false)
	if r.StatusCode != 200 {
		t.Fatalf("alias request failed (model not rewritten?): %d %s", r.StatusCode, body)
	}
	if !strings.Contains(body, "mock says hi") {
		t.Fatalf("unexpected body: %s", body)
	}
	// Same rewrite must apply to streaming.
	r, body = f.chat(t, "openai", f.token, "m2", true)
	if r.StatusCode != 200 || !strings.Contains(body, `"content":"Hel"`) {
		t.Fatalf("streaming alias request failed: %d %.200s", r.StatusCode, body)
	}
}

func TestE2EModels(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	req, _ := http.NewRequest("GET", f.ts.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	ids := map[string]bool{}
	for _, d := range out.Data {
		ids[d.ID] = true
	}
	if !ids["mock-model"] || !ids["mock-claude"] {
		t.Fatalf("models wrong: %v", ids)
	}
}

func TestE2EBreaker(t *testing.T) {
	var counter atomic.Int64
	f := newFixture(t, 1_000_000, &counter) // openai channel always 500s
	cfg := config.Defaults()
	_ = cfg

	// 上游 500（瞬时故障）：状态码与响应体原样透传给客户端；且**不熔断**
	// 渠道（5xx 属"暂时不可用但会自愈"，只做调度器指数退避）。
	resp, body := f.chat(t, "openai", f.token, "mock-model", false)
	if resp.StatusCode != 500 {
		t.Fatalf("want upstream 500 passthrough, got %d %s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "boom") {
		t.Fatalf("upstream error body should pass through verbatim, got %s", body)
	}
	// failure records exist（故障记录仍要留痕）
	fl := f.getFailureLogs(t)
	if len(fl) == 0 {
		t.Fatal("no failure records")
	}
	// 熔断快照为空：5xx 不产生熔断记录（只有 token 失效才熔断）
	br := f.doAdmin(t, "GET", "/admin/breakers", nil)
	var out struct {
		Breakers []gateway.BreakerStatus `json:"breakers"`
	}
	_ = json.NewDecoder(br.Body).Decode(&out)
	br.Body.Close()
	for _, b := range out.Breakers {
		if b.State != "closed" {
			t.Fatalf("5xx must not open circuits (only token invalidation does), got %+v", b)
		}
	}
	// 调度器里应看到该渠道×模型的瞬时退避冷却
	resp2 := f.doAdmin(t, "GET", "/admin/scheduler", nil)
	var snap struct {
		Slots []gateway.SlotStatus `json:"slots"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&snap)
	resp2.Body.Close()
	seen := false
	for _, s := range snap.Slots {
		if s.Model == "mock-model" {
			seen = true
			if s.State != "cooling" || s.CoolReason != "transient" {
				t.Fatalf("transient failure should cool the slot, got %+v", s)
			}
		}
	}
	if !seen {
		t.Fatal("scheduler slot for mock-model not found")
	}
}

func TestE2EChannelTest(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	id := f.st_channel(t, "openai-main")
	resp := f.doAdmin(t, "POST", fmt.Sprintf("/admin/channels/%d/test", id), nil)
	var out struct {
		OK       bool  `json:"ok"`
		Duration int64 `json:"duration_ms"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if !out.OK {
		t.Fatal("channel test should succeed against healthy mock")
	}
}

// helpers to read logs
func (f *fixture) getRequestLogs(t *testing.T) []store.RequestLog {
	t.Helper()
	resp := f.doAdmin(t, "GET", "/admin/logs/requests?limit=50", nil)
	var out struct {
		Logs []store.RequestLog `json:"logs"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	return out.Logs
}

func (f *fixture) getFailureLogs(t *testing.T) []store.FailureLog {
	t.Helper()
	resp := f.doAdmin(t, "GET", "/admin/logs/failures?limit=50", nil)
	var out struct {
		Failures []store.FailureLog `json:"failures"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	return out.Failures
}

func (f *fixture) st_channel(t *testing.T, name string) int64 {
	t.Helper()
	resp := f.doAdmin(t, "GET", "/admin/channels", nil)
	var out struct {
		Channels []store.Channel `json:"channels"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	for _, c := range out.Channels {
		if c.Name == name {
			return c.ID
		}
	}
	t.Fatalf("channel %q not found", name)
	return 0
}

// ---- scheduling / concurrency control e2e ----

// slowUpstream 模拟慢上游：每个请求挂起 hold 时间后返回，期间并发可见。
func slowUpstream(t *testing.T, hold time.Duration, inflight *atomic.Int64, maxSeen *atomic.Int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inflight.Add(1)
		for {
			old := maxSeen.Load()
			if n <= old || maxSeen.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(hold)
		inflight.Add(-1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"mock-model",
			"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
}

// rateLimitUpstream 模拟限流上游：并发超过 limit 时返回 429（带真实错误体）。
func rateLimitUpstream(t *testing.T, limit int64, inflight *atomic.Int64, maxSeen *atomic.Int64, hits429 *atomic.Int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inflight.Add(1)
		for {
			old := maxSeen.Load()
			if n <= old || maxSeen.CompareAndSwap(old, n) {
				break
			}
		}
		defer inflight.Add(-1)
		if n > limit {
			hits429.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":"tpm_rate_limit_exceeded","message":"云端报错信息: Rate limit reached for TPM"}}`))
			return
		}
		time.Sleep(30 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"mock-model",
			"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
}

// TestE2EConcurrencySpread：4 并发请求必须分散到多个渠道，而不是全压一个。
func TestE2EConcurrencySpread(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var inA, inB, inC, maxA, maxB, maxC atomic.Int64
	upA := slowUpstream(t, 80*time.Millisecond, &inA, &maxA)
	upB := slowUpstream(t, 80*time.Millisecond, &inB, &maxB)
	upC := slowUpstream(t, 80*time.Millisecond, &inC, &maxC)
	t.Cleanup(func() { upA.Close(); upB.Close(); upC.Close() })

	// 三个同优先级渠道，initial_concurrency=2 → 单渠道最多 2 并发
	f.createChannel(t, "pool-a", "custom", "pool-model", upA.URL, "k-a", 10)
	f.createChannel(t, "pool-b", "custom", "pool-model", upB.URL, "k-b", 10)
	f.createChannel(t, "pool-c", "custom", "pool-model", upC.URL, "k-c", 10)

	const n = 6
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, body := f.chat(t, "openai", f.token, "pool-model", false)
			if resp.StatusCode != 200 {
				errs <- fmt.Errorf("status %d: %s", resp.StatusCode, body)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	// 关键断言：没有任何一个渠道同时看到 >2 并发（超过即会触发上游限流）
	if m := maxA.Load(); m > 2 {
		t.Errorf("pool-a saw %d concurrent (limit 2)", m)
	}
	if m := maxB.Load(); m > 2 {
		t.Errorf("pool-b saw %d concurrent (limit 2)", m)
	}
	if m := maxC.Load(); m > 2 {
		t.Errorf("pool-c saw %d concurrent (limit 2)", m)
	}
	// 分散性：至少两个渠道被使用（6 请求 / 每渠道 2 并发 → 至少 3 渠道）
	used := 0
	for _, m := range []int64{maxA.Load(), maxB.Load(), maxC.Load()} {
		if m > 0 {
			used++
		}
	}
	if used < 2 {
		t.Errorf("requests should spread across channels, used only %d", used)
	}
	// 调度快照端点
	resp := f.doAdmin(t, "GET", "/admin/scheduler", nil)
	var snap struct {
		Slots []gateway.SlotStatus `json:"slots"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&snap)
	resp.Body.Close()
	if len(snap.Slots) < 3 {
		t.Fatalf("scheduler snapshot should list pool channels, got %d", len(snap.Slots))
	}
	for _, s := range snap.Slots {
		if s.Limit < 1 || s.Limit > 8 {
			t.Errorf("slot %v limit out of range: %d", s, s.Limit)
		}
	}
}

// TestE2ERateLimitLearnsAndFailsOver：上游限流 → 学习降并发 + 切到空闲渠道。
func TestE2ERateLimitLearnsAndFailsOver(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var inBad, inGood, maxBad, maxGood, hits429 atomic.Int64
	upBad := rateLimitUpstream(t, 1, &inBad, &maxBad, &hits429) // 并发>1 即 429
	upGood := slowUpstream(t, 20*time.Millisecond, &inGood, &maxGood)
	t.Cleanup(func() { upBad.Close(); upGood.Close() })

	f.createChannel(t, "rl-main", "custom", "rl-model", upBad.URL, "rl-main-key", 10)
	f.createChannel(t, "rl-backup", "custom", "rl-model", upGood.URL, "rl-backup-key", 5)

	// 4 并发：rl-main initial=2 并发会触发 429（上游只容 1），调度器学
	// 习降限 + 冷却，后续请求走 rl-backup；部分请求在渠道间切换后成功。
	const n = 4
	var wg sync.WaitGroup
	results := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, _ := f.chat(t, "openai", f.token, "rl-model", false)
			results[i] = resp.StatusCode
		}(i)
	}
	wg.Wait()

	// 全部请求要么成功、要么拿到上游 429 原样响应（不能是笼统 502）
	for i, st := range results {
		if st != 200 && st != 429 {
			t.Errorf("request %d: want 200 or upstream-429 passthrough, got %d", i, st)
		}
	}
	if maxGood.Load() == 0 {
		t.Error("backup channel should have received traffic after rate limiting")
	}

	// 故障记录：429 带 upstream_body 且 kind=rate_limited
	has429 := false
	for _, fl := range f.getFailureLogs(t) {
		if strings.HasPrefix(fl.Kind, "rate_limited") {
			has429 = true
			if !strings.Contains(fl.UpstreamBody, "tpm_rate_limit_exceeded") {
				t.Errorf("failure log should carry upstream body verbatim, got %q", fl.UpstreamBody)
			}
		}
	}
	if !has429 {
		t.Error("expected rate_limited failure records")
	}

	// 429 学习后 rl-main 槽位 limit 降为 1 且进入冷却
	resp := f.doAdmin(t, "GET", "/admin/scheduler", nil)
	var snap struct {
		Slots []gateway.SlotStatus `json:"slots"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&snap)
	resp.Body.Close()
	for _, s := range snap.Slots {
		if s.Model != "rl-model" {
			continue
		}
		if s.ChannelID == int64(f.st_channel(t, "rl-main")) && s.RateLimited == 0 {
			t.Errorf("rl-main slot should have rate_limited counter, got %+v", s)
		}
	}
}

// TestE2EUpstreamErrorPassthrough：全部候选失败时上游状态码与响应体原样透传。
func TestE2EUpstreamErrorPassthrough(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":"tpm_rate_limit_exceeded","message":"云端报错信息: Rate limit reached for TPM","type":"rate_limit_exceeded"},"id":"as-abc"}`))
	}))
	t.Cleanup(up.Close)
	f.createChannel(t, "err-only", "custom", "err-model", up.URL, "k", 10)

	resp, body := f.chat(t, "openai", f.token, "err-model", false)
	if resp.StatusCode != 429 {
		t.Fatalf("want upstream 429 passed through, got %d %s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "tpm_rate_limit_exceeded") || !strings.Contains(body, "Rate limit reached for TPM") {
		t.Fatalf("upstream error body must be returned verbatim, got %s", body)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("content-type should follow upstream, got %q", ct)
	}
	if ra := resp.Header.Get("Retry-After"); ra == "" {
		t.Fatal("429 passthrough should carry Retry-After")
	}
	// 请求日志 error 摘要带上游错误消息
	for _, l := range f.getRequestLogs(t) {
		if l.RequestedModel == "err-model" && l.Status == "error" {
			if !strings.Contains(l.Error, "Rate limit reached for TPM") {
				t.Errorf("request log error should quote upstream message, got %q", l.Error)
			}
			return
		}
	}
	t.Error("no error request log found for err-model")
}

// TestE2EQueueWaitsForSlot：全部渠道满载时排队等待，槽位释放后被接纳。
func TestE2EQueueWaitsForSlot(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var in, max atomic.Int64
	up := slowUpstream(t, 150*time.Millisecond, &in, &max)
	t.Cleanup(up.Close)
	f.createChannel(t, "q-1", "custom", "q-model", up.URL, "k", 10)

	// 单渠道 initial=2：第 3 个请求排队（queue_wait=3s > 150ms），
	// 前两个完成后被接纳 → 全部 200，上游并发从不超过 2。
	const n = 3
	var wg sync.WaitGroup
	statuses := make(chan int, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := f.chat(t, "openai", f.token, "q-model", false)
			statuses <- resp.StatusCode
		}()
	}
	wg.Wait()
	close(statuses)
	for st := range statuses {
		if st != 200 {
			t.Errorf("queued request should eventually succeed, got %d", st)
		}
	}
	if m := max.Load(); m > 2 {
		t.Errorf("upstream must never see more than 2 concurrent, saw %d", m)
	}
	// 排队确实发生：总时长 > 150ms（第 3 个请求等到了下一批）
	if time.Since(start) < 150*time.Millisecond {
		t.Error("third request should have queued, total time too short")
	}
}

// TestE2EFailureLogUpstreamModel：故障记录的"上游模型"必须是实际发往上游
// 的模型（多模型渠道 = 请求模型），而不是渠道主模型 model_name。
// 修复前：渠道 model_name=glm-5.3、请求 deepseek-v4.1-flash 失败时，
// 故障记录 upstream_model 错记为 glm-5.3。
func TestE2EFailureLogUpstreamModel(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		// 按请求模型回错，模拟真实上游的行为（模型 id 出现在错误体里）
		m, _ := body["model"].(string)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprintf(w, `{"error":{"code":"rate_limit_exceeded","message":"limit for %s"}}`, m)
	}))
	t.Cleanup(up.Close)

	// 多模型渠道：主模型 glm-5.3，同时声明 deepseek-v4.1-flash
	f.createChannel(t, "mm", "custom", "glm-5.3", up.URL, "k", 10)
	resp := f.doAdmin(t, "POST", fmt.Sprintf("/admin/channels/%d/models", f.st_channel(t, "mm")), map[string]any{"model": "deepseek-v4.1-flash", "priority": 0})
	resp.Body.Close()

	// 请求 deepseek-v4.1-flash（models 列表命中 → 原样发给上游）
	resp2, body := f.chat(t, "openai", f.token, "deepseek-v4.1-flash", false)
	if resp2.StatusCode != 429 {
		t.Fatalf("want upstream 429 passthrough, got %d %s", resp2.StatusCode, body)
	}

	for _, fl := range f.getFailureLogs(t) {
		if strings.HasPrefix(fl.Kind, "rate_limited") {
			if fl.UpstreamModel != "deepseek-v4.1-flash" {
				t.Fatalf("failure log upstream_model must be the model actually sent upstream (deepseek-v4.1-flash), got %q", fl.UpstreamModel)
			}
			if !strings.Contains(fl.UpstreamBody, "deepseek-v4.1-flash") {
				t.Fatalf("upstream body should mention the model, got %q", fl.UpstreamBody)
			}
			if !strings.Contains(fl.Detail, "limit for deepseek-v4.1-flash") {
				t.Fatalf("failure detail should quote the upstream error message, got %q", fl.Detail)
			}
			return
		}
	}
	t.Fatal("no rate_limited failure record found")
}

// TestE2EStreamSlotSettledAsSuccess：完整交付的流式请求（客户端收完终止
// 事件后关闭连接）在调度器里必须记为成功——收尾噪音的 client_canceled
// 不能污染 AIMD 学习计数（否则生产上成功请求全被记成 failures）。
func TestE2EStreamSlotSettledAsSuccess(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// openai 入口 + openai 上游，流式
	resp, body := f.chat(t, "openai", f.token, "mock-model", true)
	if resp.StatusCode != 200 {
		t.Fatalf("want 200, got %d %s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("stream should complete, got %s", body)
	}
	// 请求日志按成功记录（clientGotCompleteStream 清洗）
	for _, l := range f.getRequestLogs(t) {
		if l.Stream && l.RequestedModel == "mock-model" {
			if l.Status != "success" {
				t.Errorf("log status want success, got %q (err=%q)", l.Status, l.Error)
			}
		}
	}
	// 调度器槽位：记成功、无失败
	resp2 := f.doAdmin(t, "GET", "/admin/scheduler", nil)
	var snap struct {
		Slots []gateway.SlotStatus `json:"slots"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&snap)
	resp2.Body.Close()
	found := false
	for _, s := range snap.Slots {
		if s.ChannelID == int64(f.st_channel(t, "openai-main")) && s.Model == "mock-model" {
			found = true
			if s.Successes != 1 || s.Failures != 0 {
				t.Fatalf("slot must settle as success: got ok=%d fail=%d (want 1/0)", s.Successes, s.Failures)
			}
		}
	}
	if !found {
		t.Fatal("slot for openai-main/mock-model not found")
	}
}

// TestE2EChannelTPMLimit：渠道 tpm_limit 生效——每分钟只放 1 个请求到
// 该渠道，第二个并发请求必须走其他渠道（而不是再打这个渠道吃 429）。
func TestE2EChannelTPMLimit(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var inSlow, maxSlow atomic.Int64
	upMain := slowUpstream(t, 60*time.Millisecond, &inSlow, &maxSlow)
	var inBack, maxBack atomic.Int64
	upBack := slowUpstream(t, 10*time.Millisecond, &inBack, &maxBack)
	t.Cleanup(func() { upMain.Close(); upBack.Close() })

	main := f.createChannel(t, "tpm-main", "custom", "tpm-model", upMain.URL, "tpm-main-key", 10)
	_ = main
	f.createChannel(t, "tpm-back", "custom", "tpm-model", upBack.URL, "tpm-back-key", 5)

	// 给主渠道设置 tpm_limit=1（其余渠道用全局 DefaultTPM……测试里
	// fixture 未单独设置，默认 1；这里显式把备用渠道放宽到 60/分钟）
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "tpm-main")), map[string]any{"tpm_limit": 1})
	resp.Body.Close()
	resp = f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "tpm-back")), map[string]any{"tpm_limit": 60})
	resp.Body.Close()

	// 3 个并发：第 1 个可能走 tpm-main（本分钟配额），其余必须走 tpm-back
	const n = 3
	var wg sync.WaitGroup
	statuses := make(chan int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _ := f.chat(t, "openai", f.token, "tpm-model", false)
			statuses <- r.StatusCode
		}()
	}
	wg.Wait()
	close(statuses)
	for st := range statuses {
		if st != 200 {
			t.Errorf("all requests should succeed via failover, got %d", st)
		}
	}
	// 主渠道在 1 分钟窗口内最多收到 1 个请求
	if c := countChannelRequests(t, f, "tpm-main", "tpm-model"); c > 1 {
		t.Errorf("tpm-main should receive at most 1 request per minute, got %d", c)
	}
	if c := countChannelRequests(t, f, "tpm-back", "tpm-model"); c < n-1 {
		t.Errorf("tpm-back should absorb the rest, got %d of %d", c, n)
	}

	// 调度快照：tpm 字段正确
	resp2 := f.doAdmin(t, "GET", "/admin/scheduler", nil)
	var snap struct {
		Slots []gateway.SlotStatus `json:"slots"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&snap)
	resp2.Body.Close()
	for _, s := range snap.Slots {
		if s.ChannelID == int64(f.st_channel(t, "tpm-main")) {
			if s.TPM != 1 {
				t.Errorf("tpm-main slot TPM want 1, got %d", s.TPM)
			}
		}
	}
}

// countChannelRequests 统计请求日志中指定渠道×模型的成功请求数。
func countChannelRequests(t *testing.T, f *fixture, chName, model string) int {
	t.Helper()
	n := 0
	for _, l := range f.getRequestLogs(t) {
		if l.ChannelName == chName && l.RequestedModel == model && l.Status == "success" {
			n++
		}
	}
	return n
}

// TestE2EUpstreamErrorStatusAndTextPassthrough：上游报错的状态码与错误
// 文案都原样返回——包括上游只回状态码（空响应体）的情况（修复前会
// 退化成笼统 502，客户端看不到真实错误码）。
func TestE2EUpstreamErrorStatusAndTextPassthrough(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		ctype  string
		retry  string
	}{
		{"429-with-json", 429, `{"error":{"code":"tpm_rate_limit_exceeded","message":"Rate limit reached for TPM"}}`, "application/json", "7"},
		{"503-empty-body", 503, ``, "", ""},
		{"402-spend", 402, `{"error":{"code":"app_daily_cost_exceeded","message":"应用当日费用已超限，请求被拦截"}}`, "application/json", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, 0, &atomic.Int64{})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if c.ctype != "" {
					w.Header().Set("Content-Type", c.ctype)
				}
				if c.retry != "" {
					w.Header().Set("Retry-After", c.retry)
				}
				w.WriteHeader(c.status)
				if c.body != "" {
					_, _ = w.Write([]byte(c.body))
				}
			}))
			t.Cleanup(up.Close)
			f.createChannel(t, "err-passthrough", "custom", "pass-model", up.URL, "k", 10)

			resp, body := f.chat(t, "openai", f.token, "pass-model", false)
			if resp.StatusCode != c.status {
				t.Fatalf("status want %d (upstream verbatim), got %d body=%s", c.status, resp.StatusCode, body)
			}
			if body != c.body {
				t.Errorf("body must be returned verbatim:\n want %q\n  got %q", c.body, body)
			}
			if c.retry != "" {
				if ra := resp.Header.Get("Retry-After"); ra != c.retry {
					t.Errorf("Retry-After want %q (upstream), got %q", c.retry, ra)
				}
			}
			// 请求记录：结果列简短描述的数据源 failure_kind
			var found bool
			for _, l := range f.getRequestLogs(t) {
				if l.RequestedModel != "pass-model" {
					continue
				}
				found = true
				if l.HTTPStatus != c.status {
					t.Errorf("log http_status want %d, got %d", c.status, l.HTTPStatus)
				}
				if l.FailureKind == "" {
					t.Error("log must carry failure_kind for the result column description")
				}
				if c.body != "" && !strings.Contains(l.Error, "Rate limit reached for TPM") && !strings.Contains(l.Error, "当日费用已超限") {
					t.Errorf("log error should quote upstream message, got %q", l.Error)
				}
			}
			if !found {
				t.Fatal("request log not found")
			}
		})
	}
}

// TestE2ECongestedHasActionableDetail：全部渠道 TPM 配额用尽且排队超时时，
// 返回 429 + 具体原因（reason/next available）+ Retry-After，而不是笼统 502。
func TestE2ECongestedHasActionableDetail(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var in, max atomic.Int64
	up := slowUpstream(t, 20*time.Millisecond, &in, &max)
	t.Cleanup(up.Close)
	ch := f.createChannel(t, "tpm-tight", "custom", "tight-model", up.URL, "k", 10)
	// 该渠道 1 分钟只允许 1 个请求
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1})
	resp.Body.Close()

	// 第 1 个请求消耗本分钟配额
	if r, b := f.chat(t, "openai", f.token, "tight-model", false); r.StatusCode != 200 {
		t.Fatalf("first request should succeed, got %d %s", r.StatusCode, b)
	}
	// 第 2 个请求：配额用尽 → 排队 queue_wait(3s) 超时 → 429 + 具体原因
	start := time.Now()
	r2, b2 := f.chat(t, "openai", f.token, "tight-model", false)
	elapsed := time.Since(start)
	if r2.StatusCode != 429 {
		t.Fatalf("want 429 congested, got %d %s", r2.StatusCode, b2)
	}
	if !strings.Contains(b2, "busy") || !strings.Contains(b2, "reason=tpm") {
		t.Fatalf("error body should explain the concrete reason (tpm quota), got %s", b2)
	}
	if ra := r2.Header.Get("Retry-After"); ra == "" {
		t.Error("congested 429 must carry Retry-After")
	}
	if elapsed < 2*time.Second {
		t.Errorf("should have queued for queue_wait_sec before giving up, elapsed=%s", elapsed)
	}
}

// TestE2ERateLimitSpendNeverDisablesChannel：限流/限费只冷却，不得让渠道
// 变成"不可用"——连续多轮 429/402 后渠道仍会被继续尝试（旧实现 3 次即
// 熔断 30s，多用户并发时所有渠道轮流被打成不可用，是 429 风暴的放大器）。
func TestE2ERateLimitSpendNeverDisablesChannel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		kind   string
	}{
		{"rate_limited", 429, `{"error":{"code":"tpm_rate_limit_exceeded","message":"Rate limit reached for TPM"}}`, "rate_limited"},
		{"spend_limit_402", 402, `{"error":{"code":"app_daily_cost_exceeded","message":"应用当日费用已超限"}}`, "spend_limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, 0, &atomic.Int64{})
			var hits atomic.Int64
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(up.Close)
			ch := f.createChannel(t, "only-ch", "custom", "only-model", up.URL, "k", 10)
			// 关闭 TPM 限制，避免 TPM 先挡掉（本测试关注熔断语义）
			r := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1000})
			r.Body.Close()

			// 连续 6 轮（超过 breaker_threshold=5）：每轮都必须真正打到上游，
			// 说明渠道没有被熔断（否则后续请求会 503 circuit-open 且 hits 不再增长）
			for i := 0; i < 6; i++ {
				resp, body := f.chat(t, "openai", f.token, "only-model", false)
				if resp.StatusCode != tc.status {
					t.Fatalf("round %d: want upstream %d passthrough, got %d %s", i, tc.status, resp.StatusCode, body)
				}
				time.Sleep(1100 * time.Millisecond) // 越过冷却，确保下一轮会重试该渠道
			}
			if n := hits.Load(); n != 6 {
				t.Fatalf("channel must stay available for every request: upstream hit %d of 6", n)
			}
			// 熔断快照里不应出现该渠道（只有 auth 才熔断）
			br := f.doAdmin(t, "GET", "/admin/breakers", nil)
			var out struct {
				Breakers []gateway.BreakerStatus `json:"breakers"`
			}
			_ = json.NewDecoder(br.Body).Decode(&out)
			br.Body.Close()
			for _, b := range out.Breakers {
				if b.ChannelID == ch.ID && b.State != "closed" {
					t.Fatalf("%s must never open the circuit, got %+v", tc.kind, b)
				}
			}
		})
	}
}

// TestE2EAuthFailureOpensCircuit：token 失效（401/403）是真实不可用 →
// 连续失败达到阈值后熔断，后续请求返回 503 且不再打上游。
func TestE2EAuthFailureOpensCircuit(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var hits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(401)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`))
	}))
	t.Cleanup(up.Close)
	ch := f.createChannel(t, "bad-key", "custom", "bad-model", up.URL, "k", 10)
	r := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1000})
	r.Body.Close()

	// fixture BreakerThreshold=5：前 5 次打到上游（401 透传），之后熔断
	for i := 0; i < 5; i++ {
		resp, _ := f.chat(t, "openai", f.token, "bad-model", false)
		if resp.StatusCode != 401 {
			t.Fatalf("round %d: want 401 passthrough, got %d", i, resp.StatusCode)
		}
	}
	before := hits.Load()
	resp, body := f.chat(t, "openai", f.token, "bad-model", false)
	if resp.StatusCode != 503 {
		t.Fatalf("token-invalid channel must be circuit-open → 503, got %d %s", resp.StatusCode, body)
	}
	if hits.Load() != before {
		t.Fatal("circuit-open channel must not be hit upstream again")
	}
	// 熔断快照标出 auth 原因
	br := f.doAdmin(t, "GET", "/admin/breakers", nil)
	var out struct {
		Breakers []gateway.BreakerStatus `json:"breakers"`
	}
	_ = json.NewDecoder(br.Body).Decode(&out)
	br.Body.Close()
	found := false
	for _, b := range out.Breakers {
		if b.ChannelID == ch.ID && b.State == "open" {
			found = true
			if b.Reason != "auth" {
				t.Errorf("breaker reason want auth, got %q", b.Reason)
			}
		}
	}
	if !found {
		t.Fatal("expected an open breaker for the bad-key channel")
	}
}

// TestE2ETPMSharedAcrossTokens：TPM 配额是「渠道×模型」维度，由该渠道该
// 模型的所有 API 令牌**共享**——多令牌不会放大配额（否则 N 个令牌用户
// 就能把渠道打出 N 倍流量，正是线上限流的成因）。
// 同一渠道的不同模型则各自独立配额。
func TestE2ETPMSharedAcrossTokens(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var in, max atomic.Int64
	up := slowUpstream(t, 20*time.Millisecond, &in, &max)
	t.Cleanup(up.Close)

	ch := f.createChannel(t, "shared-tpm", "custom", "shared-model", up.URL, "k", 10)
	r := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1})
	r.Body.Close()
	// 第二个令牌（不同调用方）
	tokenB := f.createToken(t, "second-caller", nil)

	// 令牌 A 消耗本分钟配额
	if resp, body := f.chat(t, "openai", f.token, "shared-model", false); resp.StatusCode != 200 {
		t.Fatalf("token A first request should pass, got %d %s", resp.StatusCode, body)
	}

	// 令牌 B 打同一渠道同一模型：配额已被 A 用掉 → 必须被挡（429 排队超时），
	// 证明额度是渠道级共享而非每令牌独立
	resp, body := f.chat(t, "openai", tokenB, "shared-model", false)
	if resp.StatusCode != 429 {
		t.Fatalf("token B must share the channel quota (expect 429), got %d %s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "reason=tpm") {
		t.Fatalf("error should explain TPM quota exhaustion, got %s", body)
	}

	// 快照：渠道×模型只有一个配额窗口（与令牌数无关）
	resp2 := f.doAdmin(t, "GET", "/admin/scheduler", nil)
	var snap struct {
		Slots []gateway.SlotStatus `json:"slots"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&snap)
	resp2.Body.Close()
	n := 0
	for _, s := range snap.Slots {
		if s.ChannelID == ch.ID && s.Model == "shared-model" {
			n++
			if s.TPM != 1 || s.TPMUsed != 1 {
				t.Fatalf("shared channel quota snapshot wrong: %+v", s)
			}
		}
	}
	if n != 1 {
		t.Fatalf("quota window must be per channel×model (one slot), got %d", n)
	}

	// 同渠道不同模型：独立配额（不受 shared-model 已用尽影响）
	up2 := slowUpstream(t, 20*time.Millisecond, &atomic.Int64{}, &atomic.Int64{})
	t.Cleanup(up2.Close)
	adm := f.doAdmin(t, "POST", fmt.Sprintf("/admin/channels/%d/models", ch.ID), map[string]any{"model": "other-model", "priority": 0})
	adm.Body.Close()
	// other-model 走同一渠道（models 列表命中），应能通过（独立配额）
	if resp, body := f.chat(t, "openai", f.token, "other-model", false); resp.StatusCode != 200 {
		t.Fatalf("different model on same channel has its own quota, got %d %s", resp.StatusCode, body)
	}
}

// TestE2EConcurrencySharedAcrossTokens：并发上限同样是渠道×模型维度，
// 由所有令牌共享（两个令牌并发不能突破渠道并发上限）。
func TestE2EConcurrencySharedAcrossTokens(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	var in, max atomic.Int64
	up := slowUpstream(t, 80*time.Millisecond, &in, &max)
	t.Cleanup(up.Close)
	ch := f.createChannel(t, "shared-conc", "custom", "conc-model", up.URL, "k", 10)
	r := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1000})
	r.Body.Close()
	tokenB := f.createToken(t, "conc-caller-b", nil)

	// 令牌 A、B 各发 2 个并发（共 4）：渠道 initial_concurrency=2，
	// 上游同时最多看到 2 个在途
	var wg sync.WaitGroup
	statuses := make(chan int, 4)
	for i, tok := range []string{f.token, f.token, tokenB, tokenB} {
		wg.Add(1)
		go func(i int, tok string) {
			defer wg.Done()
			r, _ := f.chat(t, "openai", tok, "conc-model", false)
			statuses <- r.StatusCode
		}(i, tok)
	}
	wg.Wait()
	close(statuses)
	for st := range statuses {
		if st != 200 {
			t.Errorf("all should succeed via queueing, got %d", st)
		}
	}
	if m := max.Load(); m > 2 {
		t.Fatalf("channel concurrency limit must be shared across tokens: upstream saw %d > 2", m)
	}
}

// TestE2ERateLimitScopes：限流按上游文案细分为云端限流 / 渠道限流，
// 落库 kind 与结果列 failure_kind 都要区分；两者都只冷却不熔断。
func TestE2ERateLimitScopes(t *testing.T) {
	cases := []struct {
		name     string
		body     string
		wantKind string
	}{
		{
			"cloud",
			`{"error":{"code":"tpm_rate_limit_exceeded","message":"云端供应商id: qianfan, 模型id: m, 云端报错信息: Rate limit reached for TPM"}}`,
			"rate_limited_cloud",
		},
		{
			"channel",
			`{"code":"rate_limit_exceeded","message":"Rate limit exceeded"}`,
			"rate_limited_channel",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, 0, &atomic.Int64{})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(429)
				_, _ = w.Write([]byte(c.body))
			}))
			t.Cleanup(up.Close)
			ch := f.createChannel(t, "rl-scope", "custom", "scope-model", up.URL, "k", 10)
			r := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1000})
			r.Body.Close()

			resp, body := f.chat(t, "openai", f.token, "scope-model", false)
			if resp.StatusCode != 429 {
				t.Fatalf("want 429 passthrough, got %d %s", resp.StatusCode, body)
			}
			// 故障日志 kind 细分
			foundLog := false
			for _, fl := range f.getFailureLogs(t) {
				if fl.Kind == c.wantKind {
					foundLog = true
					if !strings.Contains(fl.UpstreamBody, "Rate limit") && c.body != "" {
						t.Errorf("failure log should keep upstream body, got %q", fl.UpstreamBody)
					}
				}
			}
			if !foundLog {
				t.Fatalf("failure log must record kind=%s", c.wantKind)
			}
			// 请求日志 failure_kind 同样细分（结果列显示云端限流/渠道限流）
			foundReq := false
			for _, l := range f.getRequestLogs(t) {
				if l.RequestedModel == "scope-model" && l.Status == "error" {
					foundReq = true
					if l.FailureKind != c.wantKind {
						t.Errorf("request log failure_kind want %s, got %s", c.wantKind, l.FailureKind)
					}
				}
			}
			if !foundReq {
				t.Fatal("request log not found")
			}
			// 不熔断
			br := f.doAdmin(t, "GET", "/admin/breakers", nil)
			var out struct {
				Breakers []gateway.BreakerStatus `json:"breakers"`
			}
			_ = json.NewDecoder(br.Body).Decode(&out)
			br.Body.Close()
			for _, b := range out.Breakers {
				if b.State != "closed" {
					t.Fatalf("rate limits must not open circuits, got %+v", b)
				}
			}
			// 调度器冷却原因保留细分
			resp2 := f.doAdmin(t, "GET", "/admin/scheduler", nil)
			var snap struct {
				Slots []gateway.SlotStatus `json:"slots"`
			}
			_ = json.NewDecoder(resp2.Body).Decode(&snap)
			resp2.Body.Close()
			for _, s := range snap.Slots {
				if s.ChannelID == ch.ID && s.Model == "scope-model" {
					if s.CoolReason != c.wantKind {
						t.Errorf("cool reason want %s, got %s", c.wantKind, s.CoolReason)
					}
				}
			}
		})
	}
}

// TestE2EUsageStatsDimensions：用量统计接口按 模型 / 令牌×模型 / 渠道×模型 /
// 令牌×渠道×模型 / 按日 / 历史总量 六个维度返回，且按实际上游模型归集。
func TestE2EUsageStatsDimensions(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	// 两个渠道 serve 同一模型（mock 上游返回 model=mock-model）
	var c1, c2 atomic.Int64
	up1 := slowUpstream(t, 5*time.Millisecond, &c1, &c1)
	up2 := slowUpstream(t, 5*time.Millisecond, &c2, &c2)
	t.Cleanup(func() { up1.Close(); up2.Close() })
	chA := f.createChannel(t, "usage-chan-a", "custom", "usage-model", up1.URL, "usage-a", 10)
	chB := f.createChannel(t, "usage-chan-b", "custom", "usage-model", up2.URL, "usage-b", 5)
	for _, ch := range []*store.Channel{chA, chB} {
		r := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", ch.ID), map[string]any{"tpm_limit": 1000})
		r.Body.Close()
	}
	tokenB := f.createToken(t, "usage-caller-b", nil)

	// 令牌 A 两次、令牌 B 一次
	for i := 0; i < 2; i++ {
		if resp, body := f.chat(t, "openai", f.token, "usage-model", false); resp.StatusCode != 200 {
			t.Fatalf("token A request %d failed: %d %s", i, resp.StatusCode, body)
		}
	}
	if resp, body := f.chat(t, "openai", tokenB, "usage-model", false); resp.StatusCode != 200 {
		t.Fatalf("token B request failed: %d %s", resp.StatusCode, body)
	}

	date := time.Now().UTC().Format("2006-01-02")
	resp := f.doAdmin(t, "GET", "/admin/stats/tokens?date="+date, nil)
	var out struct {
		ByModel        []store.UsageStat `json:"by_model"`
		ByTokenModel   []store.UsageStat `json:"by_token_model"`
		ByChannelModel []store.UsageStat `json:"by_channel_model"`
		Detail         []store.UsageStat `json:"detail"`
		Daily          []store.UsageStat `json:"daily"`
		Totals         store.UsageTotals `json:"totals"`
		Grand          store.UsageTotals `json:"grand"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()

	// ① 按模型汇总：mock 上游返回 model=mock-model（实际模型），共 3 请求
	var modelRow *store.UsageStat
	for i := range out.ByModel {
		if out.ByModel[i].Model == "mock-model" {
			modelRow = &out.ByModel[i]
		}
	}
	if modelRow == nil || modelRow.Requests != 3 {
		t.Fatalf("by_model should aggregate mock-model requests=3, got %+v", out.ByModel)
	}
	// ② 令牌维度：两个令牌各一行
	if len(out.ByTokenModel) < 2 {
		t.Fatalf("by_token_model should have 2 tokens, got %d: %+v", len(out.ByTokenModel), out.ByTokenModel)
	}
	// ③ 渠道维度：按渠道分开（上游 mock 返回的模型同名 mock-model）
	if len(out.ByChannelModel) < 1 {
		t.Fatalf("by_channel_model empty")
	}
	// ④ 最细粒度
	if len(out.Detail) < 1 {
		t.Fatalf("detail empty")
	}
	// ⑤ 按日合计
	if len(out.Daily) != 1 || out.Daily[0].Day != date || out.Daily[0].Requests != 3 {
		t.Fatalf("daily totals wrong: %+v", out.Daily)
	}
	// ⑥ 区间合计 + 历史总量
	if out.Totals.Requests != 3 {
		t.Fatalf("totals requests want 3, got %+v", out.Totals)
	}
	if out.Grand.Requests != 3 {
		t.Fatalf("grand requests want 3, got %+v", out.Grand)
	}
	// 令牌维度合计校验：成功 3 次、token 数 > 0
	if out.Totals.Successes != 3 || out.Totals.TotalTokens == 0 {
		t.Fatalf("totals wrong: %+v", out.Totals)
	}
	// 令牌/渠道/模型去重计数
	if out.Totals.Tokens != 2 || out.Totals.Models != 1 || out.Totals.Channels < 1 {
		t.Fatalf("distinct dims wrong: %+v", out.Totals)
	}
}

// TestE2ESourceHealthDoesNotStarveRoundRobin：部分模型源被上游 429 降权后，
// 后续请求不能只压「零惩罚」的健康源；降权源仍应按负载/LRU 轮转被尝试。
//
// 回归背景（2026-12-03 线上 #logs）：健康度排序被放在调度层重排之后执行，
// 结果 7 分钟内 24 笔请求全部落在 netflow-server 一个源（其它源一旦被 429
// 降权就再也没被选中、无法靠成功恢复），直到该源也被限流才换源，随后
// 批量 429 congested。修复后健康度只作同层同负载的次级排序键。
func TestE2ESourceHealthDoesNotStarveRoundRobin(t *testing.T) {
	var badHits atomic.Int64
	badUpstream := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			badHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":"rate_limit_exceeded","message":"Rate limit exceeded"}}`))
		}))
	}
	upA, upB := badUpstream(), badUpstream()
	t.Cleanup(func() { upA.Close(); upB.Close() })
	var inGood, maxGood atomic.Int64
	upGood := slowUpstream(t, 5*time.Millisecond, &inGood, &maxGood)
	t.Cleanup(upGood.Close)

	f := newFixtureWithConfig(t, 0, &atomic.Int64{}, func(cfg *config.Config) {
		cfg.RateLimitCooldownSec = 1 // 冷却 1s：每轮等冷却结束再发，专测排序轮转
		cfg.QueueWaitSec = 0
		cfg.DefaultTPM = 20 // 打开自动 TPM 负载窗口，但足够承接本测试流量
	})
	// 三源同优先级；failover 按渠道 id 升序固定尝试 A→B→C
	f.createChannel(t, "rr-a", "custom", "rr-model", upA.URL, "k-a", 10)
	f.createChannel(t, "rr-b", "custom", "rr-model", upB.URL, "k-b", 10)
	f.createChannel(t, "rr-c", "custom", "rr-model", upGood.URL, "k-c", 10)
	token := f.createTokenMode(t, "rr-failover", "failover")

	// 第 1 轮：A、B 各 429 一次并被降权，C 成功
	resp, body := f.chat(t, "openai", token, "rr-model", false)
	if resp.StatusCode != 200 {
		t.Fatalf("first request status=%d body=%s", resp.StatusCode, body)
	}
	if n := badHits.Load(); n != 2 {
		t.Fatalf("first request should try both failing sources once, upstream hits=%d want 2", n)
	}

	// 后续请求：修复后 A/B 仍会被轮转尝试（hits 持续增长）；修复前健康度
	// 覆盖负载轮转，A/B 会被永久跳过（hits 停留在 2）。
	const rounds = 6
	for i := 0; i < rounds; i++ {
		time.Sleep(1100 * time.Millisecond) // 越过 1s 限流冷却，只考察排序轮转
		resp, body = f.chat(t, "openai", token, "rr-model", false)
		if resp.StatusCode != 200 {
			t.Fatalf("round %d: status=%d body=%s", i, resp.StatusCode, body)
		}
	}
	if got := badHits.Load(); got <= 2 {
		t.Fatalf("penalized sources starved: %d upstream attempts in %d rounds (round robin broken)", got, rounds)
	}
}
