package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rlds/model-relay/store"
)

// postResponses 用令牌调用 Responses 数据面，返回状态码与响应体。
func (f *fixture) postResponses(t *testing.T, token string, body map[string]any) (int, string) {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, err := http.NewRequest(http.MethodPost, f.ts.URL+"/v1/responses", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

// TestResponsesNonStreamOpenAI：Responses 入口 → OpenAI chat 上游，非流式。
func TestResponsesNonStreamOpenAI(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	code, body := f.postResponses(t, f.token, map[string]any{
		"model":             "mock-model",
		"instructions":      "be brief",
		"input":             "hi",
		"max_output_tokens": 64,
	})
	if code != 200 {
		t.Fatalf("status=%d body=%s", code, body)
	}
	var out struct {
		Object string `json:"object"`
		Status string `json:"status"`
		Model  string `json:"model"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	if out.Object != "response" || out.Status != "completed" || out.Model != "mock-model" {
		t.Fatalf("unexpected response envelope: %+v", out)
	}
	if len(out.Output) != 1 || len(out.Output[0].Content) != 1 || out.Output[0].Content[0].Text != "mock says hi" {
		t.Fatalf("unexpected output: %+v", out.Output)
	}
	if out.Usage.InputTokens != 10 || out.Usage.OutputTokens != 4 {
		t.Fatalf("usage not converted: %+v", out.Usage)
	}
}

// TestResponsesStreamOpenAI：Responses 入口 → OpenAI chat 上游，流式事件序列。
func TestResponsesStreamOpenAI(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	code, body := f.postResponses(t, f.token, map[string]any{
		"model":  "mock-model",
		"input":  "hi",
		"stream": true,
	})
	if code != 200 {
		t.Fatalf("status=%d body=%s", code, body)
	}
	for _, want := range []string{
		`"type":"response.created"`,
		`"type":"response.output_text.delta"`,
		`"type":"response.completed"`,
		`"input_tokens":5`,
		`"output_tokens":3`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("stream missing %s:\n%s", want, body)
		}
	}
}

// TestResponsesToAnthropicUpstream：Responses 入口的请求/响应可路由到
// Anthropic messages 上游（双向协议转换）。
func TestResponsesToAnthropicUpstream(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	code, body := f.postResponses(t, f.token, map[string]any{
		"model":        "mock-claude",
		"instructions": "be brief",
		"input":        "hi",
	})
	if code != 200 {
		t.Fatalf("status=%d body=%s", code, body)
	}
	if !strings.Contains(body, "claude replies") {
		t.Fatalf("anthropic text not converted: %s", body)
	}
}

// TestResponsesSessionID：prompt_cache_key 作为会话标识写入请求日志。
func TestResponsesSessionID(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	if code, body := f.postResponses(t, f.token, map[string]any{
		"model":            "mock-model",
		"input":            "hi",
		"prompt_cache_key": "codex-session-abc",
	}); code != 200 {
		t.Fatalf("status=%d body=%s", code, body)
	}
	logs := f.getRequestLogs(t)
	if len(logs) == 0 {
		t.Fatal("no request logs")
	}
	if logs[0].Entry != "responses" || logs[0].SessionID != "codex-session-abc" {
		t.Fatalf("entry/session wrong: entry=%q session=%q", logs[0].Entry, logs[0].SessionID)
	}
}

// TestResponsesModelMetadata：GET /v1/models/{model} 返回 Codex 探测元数据。
func TestResponsesModelMetadata(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	resp, err := http.Get(f.ts.URL + "/v1/models/mock-model")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		t.Fatalf("status=%d body=%s", resp.StatusCode, raw)
	}
	var meta struct {
		ID            string `json:"id"`
		Object        string `json:"object"`
		ContextWindow int    `json:"context_window"`
		MaxOutput     int    `json:"max_output_tokens"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if meta.ID != "mock-model" || meta.Object != "model" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	if meta.ContextWindow <= 0 || meta.MaxOutput <= 0 {
		t.Fatalf("metadata must carry conservative defaults: %+v", meta)
	}
	// 未知模型必须 404（Codex 对 400/422 会直接退出）。
	resp2, err := http.Get(f.ts.URL + "/v1/models/unknown-model")
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown model status=%d, want 404", resp2.StatusCode)
	}
	// 按模型登记容量优先于渠道级默认值。
	f.createChannel2(t, "capacities")
	resp3, err := http.Get(f.ts.URL + "/v1/models/cap-model")
	if err != nil {
		t.Fatal(err)
	}
	raw3, _ := io.ReadAll(resp3.Body)
	resp3.Body.Close()
	if resp3.StatusCode != 200 {
		t.Fatalf("cap-model metadata status=%d body=%s", resp3.StatusCode, raw3)
	}
	var meta3 struct {
		ContextWindow int `json:"context_window"`
		MaxOutput     int `json:"max_output_tokens"`
	}
	_ = json.Unmarshal(raw3, &meta3)
	if meta3.ContextWindow != 200000 || meta3.MaxOutput != 8192 {
		t.Fatalf("per-model capacity not honored: %+v", meta3)
	}
}

// createChannel2 创建一个带模型容量登记、供元数据端点使用的渠道。
func (f *fixture) createChannel2(t *testing.T, name string) *store.Channel {
	t.Helper()
	resp := f.doAdmin(t, http.MethodPost, "/admin/channels", map[string]any{
		"name": name, "provider": "openai", "model_name": "cap-model",
		"endpoint": f.upOpen.URL + "/v1", "api_key": "cap-key",
		"max_tokens": 64, "context_window": 64000,
		"model_capacities": map[string]any{
			"cap-model": map[string]int{"context_window": 200000, "max_tokens": 8192},
		},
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

// TestResponsesResponds405Upgrade：GET /v1/responses 必须立即 405 让 Codex
// 回落 HTTPS（不注册会触发多轮重试）。
func TestResponsesResponds405Upgrade(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	req, _ := http.NewRequest(http.MethodGet, f.ts.URL+"/v1/responses", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status=%d, want 405", resp.StatusCode)
	}
}
