package store

import (
	"strings"
	"testing"
)

func TestResponsesSessionID(t *testing.T) {
	if got := ResponsesSessionID([]byte(`{"model":"m","input":"hi","prompt_cache_key":"sess-123"}`)); got != "sess-123" {
		t.Fatalf("prompt_cache_key session=%q", got)
	}
	body := `{"model":"m","input":"hi","client_metadata":{"conversation_id":"conv-9"}}`
	if got := ResponsesSessionID([]byte(body)); got != "conv-9" {
		t.Fatalf("client_metadata session=%q", got)
	}
	if got := ResponsesSessionID([]byte(`{"model":"m","input":"hi"}`)); got != "" {
		t.Fatalf("unexpected session=%q", got)
	}
}

func TestFirstUserSnippetResponses(t *testing.T) {
	body := `{"model":"m","input":[
		{"type":"message","role":"developer","content":[{"type":"input_text","text":"rules"}]},
		{"type":"message","role":"user","content":[{"type":"input_text","text":"列出当前目录的文件名"}]}
	]}`
	if got := FirstUserSnippet("responses", []byte(body), 40); got != "列出当前目录的文件名" {
		t.Fatalf("snippet=%q", got)
	}
	// string input
	if got := FirstUserSnippet("responses", []byte(`{"model":"m","input":"只回复两个字：可用"}`), 40); got != "只回复两个字：可用" {
		t.Fatalf("string input snippet=%q", got)
	}
	// Codex 首轮注入的仓库指令不是用户任务
	codex := `{"model":"m","input":[
		{"type":"message","role":"user","content":[{"type":"input_text","text":"# AGENTS.md instructions for /tmp/repo\n\n<INSTRUCTIONS>rules</INSTRUCTIONS>"}]},
		{"type":"message","role":"user","content":[{"type":"input_text","text":"查看工作区"}]}
	]}`
	if got := FirstUserSnippet("responses", []byte(codex), 40); got != "查看工作区" {
		t.Fatalf("Codex AGENTS.md must not name session: %q", got)
	}
	// 机器消息不参与命名
	machine := `{"model":"m","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"<transcript>dump</transcript>"}]}]}`
	if got := FirstUserSnippet("responses", []byte(machine), 40); got != "" {
		t.Fatalf("machine text must not name session: %q", got)
	}
}

func TestParseAndExtractResponseTitle(t *testing.T) {
	req := `{"model":"m","instructions":"Create a concise title for an AI coding-assistant session",
		"input":[{"type":"message","role":"user","content":[{"type":"input_text",
		"text":"Generate the session title from this JSON array of human messages:\n[{\"seq\":1,\"text\":\"修复登录 bug\"}]"}]}]}`
	texts, ok := ParseTitleRequest([]byte(req))
	if !ok || len(texts) != 1 || texts[0] != "修复登录 bug" {
		t.Fatalf("ParseTitleRequest=%v ok=%v", texts, ok)
	}

	jsonResp := `{"id":"resp_1","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"修复登录 bug"}]}]}`
	if got := ExtractTitle("responses", jsonResp); got != "修复登录 bug" {
		t.Fatalf("json title=%q", got)
	}
	sseResp := "event: response.output_text.delta\n" +
		`data: {"type":"response.output_text.delta","delta":"修复"}` + "\n\n" +
		"event: response.output_text.delta\n" +
		`data: {"type":"response.output_text.delta","delta":"登录 bug"}` + "\n\n" +
		"event: response.completed\n" +
		`data: {"type":"response.completed","response":{"status":"completed"}}` + "\n\n"
	if got := ExtractTitle("responses", sseResp); got != "修复登录 bug" {
		t.Fatalf("sse title=%q", got)
	}
	if got := ExtractTitle("responses", strings.Repeat(" ", 2)); got != "" {
		t.Fatalf("empty title=%q", got)
	}
}
