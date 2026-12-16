package api

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rlds/model-relay/store"
)

// TestExtractSession: 头优先；anthropic metadata.user_id 提取 session 段；
// openai user 字段只记录不算会话。
func TestExtractSession(t *testing.T) {
	// 1. 显式头优先
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("{}"))
	r.Header.Set("X-Session-Id", "task-abc-123")
	r.Header.Set("User-Agent", "chess-server/1.0")
	r.Header.Set("X-Request-Id", "req-xyz")
	se := extractSession("openai", r, []byte("{}"))
	if se.ID != "task-abc-123" || se.Source != "hdr" {
		t.Fatalf("hdr 优先失败: %+v", se)
	}
	if !strings.Contains(se.ClintJS, "chess-server/1.0") || !strings.Contains(se.ClintJS, "req-xyz") {
		t.Fatalf("client_meta 缺失: %s", se.ClintJS)
	}

	// 2. anthropic metadata.user_id（Claude Code 形态）
	body := []byte(`{"model":"opus","metadata":{"user_id":"user_a1b2c3_account_11111111-2222-3333-4444-555555555555_session_abcdefab-cdef-abcd-efab-cdefabcdefab"},"messages":[]}`)
	r2 := httptest.NewRequest("POST", "/v1/messages", nil)
	se2 := extractSession("anthropic", r2, body)
	if se2.ID != "abcdefab-cdef-abcd-efab-cdefabcdefab" || se2.Source != "anthropic_meta" {
		t.Fatalf("anthropic session 段提取失败: %+v", se2)
	}

	// 3. openai body user 字段：仅记录
	body3 := []byte(`{"model":"m","user":"end-user-42","messages":[]}`)
	r3 := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	se3 := extractSession("openai", r3, body3)
	if se3.ID != "" {
		t.Fatalf("openai user 不应作为会话 id: %+v", se3)
	}
	if !strings.Contains(se3.ClintJS, "end-user-42") {
		t.Fatalf("body_user 未记录: %s", se3.ClintJS)
	}

	// 4. 无任何字段
	se4 := extractSession("openai", httptest.NewRequest("POST", "/x", nil), []byte(`{"model":"m"}`))
	if se4.ID != "" || se4.ClintJS != "" {
		t.Fatalf("空请求不应产生会话: %+v", se4)
	}
}

// TestFirstUserSnippet: openai 字符串消息 / anthropic blocks。
func TestDeriveSessionIDSkipsMachineMessages(t *testing.T) {
	// 首条 user 是 dsh 注入的策略通知，真实任务是第二条 → 指纹取第二条
	body := []byte(`{"messages":[
		{"role":"system","content":"sys"},
		{"role":"user","content":"The approval policy changed from \"ask\" to \"never\" (changed by the user)."},
		{"role":"user","content":"读取agent文档并整理"},
		{"role":"assistant","content":"ok"}]}`)
	id := deriveSessionID(body)
	if !strings.HasPrefix(id, "auto2-") {
		t.Fatalf("want auto2- prefix, got %q", id)
	}
	// 同一真实任务（机器前缀不同）→ 同一指纹
	body2 := []byte(`{"messages":[
		{"role":"user","content":"读取agent文档并整理"}]}`)
	if id2 := deriveSessionID(body2); id2 != id {
		t.Fatalf("same real task should map to same id: %q vs %q", id, id2)
	}
	// 全部为机器消息 → 不推断
	allMachine := []byte(`{"messages":[{"role":"user","content":"This is an automatically generated checkpoint condensing an earlier span"}]}`)
	if got := deriveSessionID(allMachine); got != "" {
		t.Fatalf("all-machine messages should not derive, got %q", got)
	}
}

func TestFirstUserSnippetSkipsMachineMessages(t *testing.T) {
	body := []byte(`{"messages":[
		{"role":"system","content":"sys"},
		{"role":"user","content":"The approval policy changed from \"ask\" to \"never\"."},
		{"role":"user","content":"读取agent文档并整理失败描述"}]}`)
	got := store.FirstUserSnippet("openai", body, 40)
	if got != "读取agent文档并整理失败描述" {
		t.Fatalf("want real task name, got %q", got)
	}
	// 同一条消息内机器段与真实问题混拼（新版 Claude Code 常态）→
	// 剥掉前导机器段后取真实问题命名
	mixed := []byte(`{"messages":[{"role":"user","content":[
		{"type":"text","text":"<system-reminder>\nAs you answer the user's questions...\n</system-reminder>"},
		{"type":"text","text":"<ide_opened_file>The user opened the file /tmp/x.go"},
		{"type":"text","text":"启动这个项目"}]}]}`)
	if got := store.FirstUserSnippet("anthropic", mixed, 40); got != "启动这个项目" {
		t.Fatalf("mixed message should name from real text, got %q", got)
	}
	// dsh <session> 包裹：剥掉包装后取真实任务名
	wrapped := []byte(`{"messages":[{"role":"user","content":[
		{"type":"text","text":"<session>\n现在：https://example.com/login 使用账号登录跳转\n</session>\n\nWrite the title in the predominant language"}]}]}`)
	want := "现在：https://example.com/login 使用账号登录跳转"
	if got := store.FirstUserSnippet("anthropic", wrapped, 40); got != want {
		t.Fatalf("session-wrapped task should be named from inner text, got %q want %q", got, want)
	}
	// 全机器 → 不命名（空），由后续真实用户消息自愈回填；
	// 绝不用 <system-reminder>/<transcript> 这类标签当会话名。
	allMachine := []byte(`{"messages":[{"role":"user","content":"<system-reminder>extra instructions</system-reminder>"}]}`)
	if got := store.FirstUserSnippet("openai", allMachine, 40); got != "" {
		t.Fatalf("all-machine body should not name the session, got %q", got)
	}
	// anthropic blocks 形态同样跳过
	blocks := []byte(`{"messages":[
		{"role":"user","content":[{"type":"text","text":"Time sampled while preparing turn 1"}]},
		{"role":"user","content":[{"type":"text","text":"修复登录超时"}]}]}`)
	if got := store.FirstUserSnippet("anthropic", blocks, 40); got != "修复登录超时" {
		t.Fatalf("anthropic blocks skip machine, got %q", got)
	}
}

func TestFirstUserSnippet(t *testing.T) {
	if got := store.FirstUserSnippet("openai", []byte(`{"messages":[{"role":"user","content":"帮我修复登录bug，第二步是超时"}]}`), 10); got != "帮我修复登录bug，" {
		t.Fatalf("openai snippet: %q", got)
	}
	if got := store.FirstUserSnippet("anthropic", []byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"系统提示开头的消息"}]}]}`), 6); got != "系统提示开头" {
		t.Fatalf("anthropic snippet: %q", got)
	}
	// 跳过 system/assistant，取首条 user
	if got := store.FirstUserSnippet("openai", []byte(`{"messages":[{"role":"system","content":"sys"},{"role":"assistant","content":"hi"},{"role":"user","content":"target"}]}`), 20); got != "target" {
		t.Fatalf("skip non-user: %q", got)
	}
	if got := store.FirstUserSnippet("openai", []byte(`{"messages":[]}`), 10); got != "" {
		t.Fatalf("空消息应空: %q", got)
	}
}
