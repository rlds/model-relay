package api

import (
	"encoding/json"
	"testing"
)

func sessionIDTestBody(t *testing.T, runtimeContext, task string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"model": "test-model",
		"messages": []map[string]any{
			{"role": "user", "content": runtimeContext},
			{"role": "user", "content": "<system-reminder>\n技能目录</system-reminder>"},
			{"role": "user", "content": task},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// TestDeriveSessionIDSkipsRuntimeContext 锁定：chagent 每轮注入的
// <runtime_context> 不能被当作会话首条真实用户消息，否则同一任务会因为
// 运行时快照变化被拆成多个 session。
func TestDeriveSessionIDSkipsRuntimeContext(t *testing.T) {
	task := "[请通过 MCP 服务 decideSreTriage ...] 查询 promo-guide-service 混部情况"
	body1 := sessionIDTestBody(t, "<runtime_context>\n当前时间：2026-12-01T11:02:14+08:00\n</runtime_context>", task)
	body2 := sessionIDTestBody(t, "<runtime_context>\n当前时间：2026-12-01T11:20:00+08:00\n</runtime_context>", task)

	id1 := deriveSessionID(body1)
	id2 := deriveSessionID(body2)
	if id1 == "" {
		t.Fatal("deriveSessionID() returned empty id")
	}
	if id1 != id2 {
		t.Fatalf("session id changed with runtime_context timestamp: %q != %q", id1, id2)
	}

	// 只有 runtime_context、没有真实用户消息时不应产生会话 id。
	onlyContext := sessionIDTestBody(t, "<runtime_context>\n当前时间：2026-12-01T11:02:14+08:00\n</runtime_context>", "")
	if got := deriveSessionID(onlyContext); got != "" {
		t.Fatalf("deriveSessionID() with only runtime_context = %q, want empty", got)
	}
}
