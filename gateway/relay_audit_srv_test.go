package gateway

import (
	"encoding/json"
	"testing"
)

// TestSRVUpstreamURL 校验上游 URL 归一化：不同 provider/已带后缀/末尾斜杠的组合。
// 对应 SRV-306（relay 入口解析与 URL 构造混在超大函数中，抽离后需可单测）。
func TestSRVUpstreamURL(t *testing.T) {
	cases := []struct {
		name     string
		endpoint string
		provider string
		want     string
	}{
		{"anthropic-empty", "", "anthropic", "https://api.anthropic.com/v1/messages"},
		{"anthropic-v1", "https://api.anthropic.com/v1", "anthropic", "https://api.anthropic.com/v1/messages"},
		{"anthropic-messages", "https://api.anthropic.com/v1/messages", "anthropic", "https://api.anthropic.com/v1/messages"},
		{"openai-empty", "", "openai", "https://api.openai.com/v1/chat/completions"},
		{"openai-trailing-slash", "https://relay.example.com/v1/", "custom", "https://relay.example.com/v1/chat/completions"},
		{"openai-already-complete", "https://relay.example.com/v1/chat/completions", "local", "https://relay.example.com/v1/chat/completions"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := upstreamURL(c.endpoint, c.provider); got != c.want {
				t.Fatalf("upstreamURL(%q,%q) = %q, want %q", c.endpoint, c.provider, got, c.want)
			}
		})
	}
}

// TestSRVRewriteModel 校验请求体 model 字段改写后其余字段保持不变。
func TestSRVRewriteModel(t *testing.T) {
	raw := []byte(`{"model":"requested-model","temperature":0.5,"messages":[{"role":"user","content":"hi"}]}`)
	out, changed := rewriteModel(raw, "upstream-model")
	if !changed {
		t.Fatal("rewriteModel 未标记 changed")
	}
	var probe map[string]any
	if err := json.Unmarshal(out, &probe); err != nil {
		t.Fatalf("改写后不是合法 JSON: %v", err)
	}
	if probe["model"] != "upstream-model" {
		t.Fatalf("model = %v, want upstream-model", probe["model"])
	}
	if probe["temperature"] != 0.5 {
		t.Fatalf("temperature 被丢弃: %v", probe["temperature"])
	}
	if msgs, ok := probe["messages"].([]any); !ok || len(msgs) != 1 {
		t.Fatalf("messages 未保留: %v", probe["messages"])
	}
}

// TestSRVRequestModel 校验从请求体提取 model 的边界行为。
func TestSRVRequestModel(t *testing.T) {
	if got := requestModel([]byte(`{"model":"deepseek-v4.1-flash"}`)); got != "deepseek-v4.1-flash" {
		t.Fatalf("requestModel = %q", got)
	}
	if got := requestModel([]byte(`{"model":""}`)); got != "" {
		t.Fatalf("空 model 应为空串, got %q", got)
	}
	if got := requestModel([]byte(`not-json`)); got != "" {
		t.Fatalf("非法 JSON 应返回空串, got %q", got)
	}
}
