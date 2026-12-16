package relay

import (
	"encoding/json"
	"fmt"
	"io"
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

// Responses（Codex 直连）数据面集成测试：真实 MySQL store + 真实 gateway
// + httptest 上游（OpenAI chat / Anthropic messages 两种渠道）。
// 需要隔离库：MODEL_RELAY_TEST_DSN；未设置时跳过。
func TestResponsesDataPlane_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := store.OpenMySQL(dsn)
	if err != nil {
		t.Fatalf("open mysql: %v", err)
	}
	defer st.Close()

	openaiUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Model         string `json:"model"`
			Stream        bool   `json:"stream"`
			StreamOptions struct {
				IncludeUsage bool `json:"include_usage"`
			} `json:"stream_options"`
			Messages []struct {
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		wantTool := false
		for _, m := range body.Messages {
			if strings.Contains(string(m.Content), "calltool") {
				wantTool = true
			}
		}
		if !body.Stream {
			w.Header().Set("Content-Type", "application/json")
			if wantTool {
				_, _ = w.Write([]byte(`{"id":"chatcmpl-tool","object":"chat.completion","created":1,"model":"it-model","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_x","type":"function","function":{"name":"exec_command","arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"chatcmpl-text","object":"chat.completion","created":1,"model":"it-model","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeChunk := func(s string) {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", s)
			if flusher != nil {
				flusher.Flush()
			}
		}
		if wantTool {
			writeChunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"it-model","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`)
			writeChunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"it-model","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_x","type":"function","function":{"name":"exec_command","arguments":""}}]},"finish_reason":null}]}`)
			writeChunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"it-model","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":"tool_calls"}]}`)
		} else {
			writeChunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"it-model","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":null}]}`)
			writeChunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"it-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)
		}
		if body.StreamOptions.IncludeUsage {
			writeChunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"it-model","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`)
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer openaiUpstream.Close()

	anthropicUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Stream bool `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if !body.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"claude-ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeEvent := func(name, data string) {
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, data)
			if flusher != nil {
				flusher.Flush()
			}
		}
		writeEvent("message_start", `{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-test","content":[],"usage":{"input_tokens":5,"output_tokens":0}}}`)
		writeEvent("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`)
		writeEvent("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"claude-ok"}}`)
		writeEvent("content_block_stop", `{"type":"content_block_stop","index":0}`)
		writeEvent("message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":2}}`)
		writeEvent("message_stop", `{"type":"message_stop"}`)
	}))
	defer anthropicUpstream.Close()

	suffix := fmt.Sprintf("%d-%d", time.Now().UnixNano(), os.Getpid())
	modelName := "it-responses-" + suffix
	claudeModel := "claude-responses-" + suffix
	ch, err := st.CreateChannel(&store.Channel{
		Name: "it-responses-openai-" + suffix, Provider: "openai",
		ModelName: modelName, Models: store.StringList{modelName},
		Endpoint: openaiUpstream.URL + "/v1", APIKey: "sk-up", Enabled: true, MaxTokens: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.DeleteChannel(ch.ID) }()
	chA, err := st.CreateChannel(&store.Channel{
		Name: "it-responses-anthropic-" + suffix, Provider: "anthropic",
		ModelName: claudeModel, Models: store.StringList{claudeModel},
		Endpoint: anthropicUpstream.URL, APIKey: "sk-ant", Enabled: true, MaxTokens: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.DeleteChannel(chA.ID) }()
	tok, secret, err := st.CreateToken("it-responses:"+suffix, store.StringList{modelName, claudeModel}, "auto", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.DeleteToken(tok.ID) }()

	cfg := &relayconfig.Config{MaxAttempts: 1, InitialConcurrency: 1, MaxConcurrency: 2, DefaultTPM: 1000,
		UpstreamTimeoutSec: 10, UpstreamIdleTimeoutSec: 10, BreakerThreshold: 3, BreakerCooldownSec: 30,
		RateLimitCooldownSec: 5, SpendLimitCooldownSec: 5, QueueWaitSec: 0, AdminKey: "admin"}
	gw := gateway.New(st, cfg, slog.Default())
	ts := httptest.NewServer(relayapi.NewServer(cfg, st, gw, slog.Default()).Handler())
	defer ts.Close()

	do := func(body string) *http.Response {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/responses", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. 非流式 responses → OpenAI 渠道
	resp := do(fmt.Sprintf(`{"model":%q,"input":"只回复两个字：可用"}`, modelName))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("non-stream status=%d", resp.StatusCode)
	}
	var nonStream struct {
		Object string `json:"object"`
		Status string `json:"status"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&nonStream); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if nonStream.Object != "response" || nonStream.Status != "completed" || len(nonStream.Output) != 1 ||
		len(nonStream.Output[0].Content) != 1 || nonStream.Output[0].Content[0].Text != "ok" {
		t.Fatalf("unexpected non-stream response: %+v", nonStream)
	}

	// 2. 流式 responses → OpenAI 渠道：事件序完整
	resp = do(fmt.Sprintf(`{"model":%q,"input":"讲个笑话","stream":true}`, modelName))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status=%d", resp.StatusCode)
	}
	rawBytes, _ := io.ReadAll(resp.Body)
	raw := string(rawBytes)
	_ = resp.Body.Close()
	for _, want := range []string{"event: response.created", "event: response.output_text.delta", "event: response.completed"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("missing %q in stream:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "data: [DONE]") {
		t.Fatalf("Responses stream must not end with [DONE]:\n%s", raw)
	}
	if !strings.Contains(raw, `"output_tokens":2`) {
		t.Fatalf("usage missing from completed event:\n%s", raw)
	}

	// 3. 工具调用：function_call item 出现在 completed.output
	resp = do(fmt.Sprintf(`{"model":%q,"input":"calltool","stream":true}`, modelName))
	rawBytes, _ = io.ReadAll(resp.Body)
	raw = string(rawBytes)
	_ = resp.Body.Close()
	if !strings.Contains(raw, "event: response.function_call_arguments.delta") ||
		!strings.Contains(raw, `"type":"function_call"`) {
		t.Fatalf("tool call events missing:\n%s", raw)
	}

	// 4. 跨协议：responses → Anthropic 渠道（流式 + 非流式）
	resp = do(fmt.Sprintf(`{"model":%q,"input":"hi"}`, claudeModel))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("anthropic non-stream status=%d", resp.StatusCode)
	}
	rawBytes, _ = io.ReadAll(resp.Body)
	raw = string(rawBytes)
	_ = resp.Body.Close()
	if !strings.Contains(raw, "claude-ok") {
		t.Fatalf("anthropic non-stream response: %s", raw)
	}
	resp = do(fmt.Sprintf(`{"model":%q,"input":"hi","stream":true}`, claudeModel))
	rawBytes, _ = io.ReadAll(resp.Body)
	raw = string(rawBytes)
	_ = resp.Body.Close()
	if !strings.Contains(raw, "claude-ok") || !strings.Contains(raw, "event: response.completed") {
		t.Fatalf("anthropic stream response:\n%s", raw)
	}

	// 5. 模型元数据：已知 200，未知 404（绝不 400）
	code, body := getStatus(t, ts.URL+"/v1/models/"+modelName, nil)
	if code != http.StatusOK {
		t.Fatalf("model metadata status=%d body=%s", code, body)
	}
	var meta map[string]any
	_ = json.Unmarshal([]byte(body), &meta)
	if meta["id"] != modelName || meta["object"] != "model" || meta["context_window"] == nil || meta["max_output_tokens"] == nil {
		t.Fatalf("unexpected model metadata: %s", body)
	}
	code, _ = getStatus(t, ts.URL+"/v1/models/not-exist-"+suffix, nil)
	if code != http.StatusNotFound {
		t.Fatalf("unknown model status=%d want 404", code)
	}

	// 6. WS 升级 405
	code, _ = getStatus(t, ts.URL+"/v1/responses", map[string]string{
		"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13",
		"Authorization": "Bearer " + secret,
	})
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("ws upgrade status=%d want 405", code)
	}

	// 7. 请求日志 entry=responses 且 token 统计非零
	logs, err := st.ListRequestLogs(50, store.RequestLogFilter{Model: modelName}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatal("no request log for responses")
	}
	if logs[0].Entry != "responses" {
		t.Fatalf("entry=%q want responses", logs[0].Entry)
	}
	if logs[0].TotalTokens == 0 {
		t.Fatalf("responses request did not record tokens: %+v", logs[0])
	}
}

func getStatus(t *testing.T, url string, headers map[string]string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}
