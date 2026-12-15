package store

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

func chatBody(messages ...map[string]any) []byte {
	b, _ := json.Marshal(map[string]any{"model": "m", "messages": messages})
	return b
}

func userText(text string) map[string]any {
	return map[string]any{"role": "user", "content": text}
}

// TestInjectedTagsAreMachine：chagent / dsh / codex / claude 的默认注入标签
// 必须被识别为自动注入（会话名/会话轮次不采用）。
func TestInjectedTagsAreMachine(t *testing.T) {
	tags := []string{
		// dsh
		"<goal_round>\nObjective: \"审计\"\nRound: 2/5\n</goal_round>",
		"<goal_complete>\nObjective: \"审计\"\n</goal_complete>",
		"<goal_blocked>\nObjective: \"审计\"\nBlocked: \"x\"\n</goal_blocked>",
		"<system-reminder>\n当前技能目录\n</system-reminder>",
		// chagent
		"<task_round>\n目标：\"执行任务\"\n轮次：1/3\n</task_round>",
		"<task_state>\n目标：\"执行任务\"\n阶段：active\n</task_state>",
		"<runtime_context>\n当前时间：2026-12-03T10:00:00+08:00\n</runtime_context>",
		"<context_pressure>压缩</context_pressure>",
		// codex
		"<environment_context>\n<cwd>/tmp</cwd>\n</environment_context>",
		"<user_instructions>hi</user_instructions>",
		"<user_shell_command>\n<command>ls</command>\n</user_shell_command>",
		"<turn_aborted>\n用户中断\n</turn_aborted>",
		"<codex_internal_context source=\"goal\">x</codex_internal_context>",
		// claude
		"<command-name>/clear</command-name>\n<command-message>clear</command-message>",
		"<local-command-stdout>done</local-command-stdout>",
		"<bash-input>ls</bash-input>",
		"<ide_opened_file>/tmp/a.go</ide_opened_file>",
		"<user-prompt-submit-hook>blocked</user-prompt-submit-hook>",
		"<task-notification>done</task-notification>",
		// chagent 记忆索引/今日日记注入
		"# 记忆\n\n记忆索引与今日日记如下。",
		"# Memory\n\n长期记忆索引。",
		// plain notices
		"background job bash-123 (bash: ls) finished [status: completed]",
		"background subagent web-ux failed before it finished.",
		// claude 合成消息
		"[Request interrupted by user]",
		"[Tool use interrupted]",
		"No response requested.",
		"Permission to use Bash has been denied.",
	}
	for _, s := range tags {
		if !IsInjectedUserText(s) {
			t.Errorf("not recognized as injected: %q", s)
		}
	}
	// 真实用户文本（含普通代码片段/引号）不能被误判。
	for _, s := range []string{
		"请修复 index.html 里 <div> 的布局",
		"<session>真实任务</session>",
		"继续",
		"Objective: 修复登录",
	} {
		if IsInjectedUserText(s) {
			t.Errorf("real user text misclassified: %q", s)
		}
	}
}

// TestFirstUserSnippetInjectedSources：注入标签不会成为会话名；
// goal/task 块用 Objective/目标 兜底，混合消息保留真实问题。
func TestFirstUserSnippetInjectedSources(t *testing.T) {
	cases := []struct {
		name string
		body []byte
		want string
	}{
		{
			name: "goal_round 用 Objective 兜底",
			body: chatBody(
				userText("<goal_round>\nObjective: \"执行 2026-12 代码审计\"\nRound: 2/40\n\n继续推进。\n</goal_round>"),
			),
			want: "执行 2026-12 代码审计",
		},
		{
			name: "task_round 用 目标 兜底",
			body: chatBody(
				userText("<task_round>\n目标：\"完成团队运行分配\"\n轮次：1/3\n\n继续。\n</task_round>"),
			),
			want: "完成团队运行分配",
		},
		{
			name: "task_state 用 目标 兜底",
			body: chatBody(
				userText("<task_state>\n目标：\"修复构建失败\"\n阶段：active\n</task_state>"),
			),
			want: "修复构建失败",
		},
		{
			name: "codex environment_context + 真实问题",
			body: chatBody(
				userText("<environment_context>\n<cwd>/tmp</cwd>\n</environment_context>\n修复单元测试"),
			),
			want: "修复单元测试",
		},
		{
			name: "claude ide + 真实问题",
			body: chatBody(
				userText("<ide_opened_file>/tmp/a.go</ide_opened_file>\n<ide_selection>code</ide_selection>\n解释这段代码"),
			),
			want: "解释这段代码",
		},
		{
			name: "claude 纯命令消息不算用户任务",
			body: chatBody(
				userText("<command-name>/clear</command-name>\n<local-command-stdout>清空</local-command-stdout>"),
				userText("真正的任务"),
			),
			want: "真正的任务",
		},
		{
			name: "chagent 记忆上下文不抢占标题",
			body: chatBody(
				userText("# 记忆\n\n记忆索引与今日日记如下。\n\n## 长期记忆索引\n- [事实](memory/topics/x.md)"),
				userText("<system-reminder>\n技能目录\n</system-reminder>"),
				userText("请使用 node-exporter-diagnose 诊断本次告警"),
			),
			want: "请使用 node-exporter-diagnose 诊断本次告警",
		},
		{
			name: "system-reminder + 真实问题",
			body: chatBody(
				userText("<system-reminder>\n技能目录\n</system-reminder>\n你好，帮我排查 402"),
			),
			want: "你好，帮我排查 402",
		},
		{
			name: "纯机器消息返回空",
			body: chatBody(
				userText("background job bash-1 (bash: ls) finished [status: completed]"),
				userText("<runtime_context>\n当前时间：x\n</runtime_context>"),
			),
			want: "",
		},
		{
			name: "goal 在前、真实用户消息在后时优先目标",
			body: chatBody(
				userText("<goal_round>\nObjective: \"代码审计任务\"\nRound: 1/5\n</goal_round>"),
				userText("继续"),
			),
			want: "代码审计任务",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := FirstUserSnippet("openai", c.body, 40); got != c.want {
				t.Fatalf("FirstUserSnippet = %q, want %q", got, c.want)
			}
		})
	}
}

// TestRepairInjectedSessionNames_MySQL 验证启动修复只改名、不改变 session_id。
// 需要 MODEL_RELAY_TEST_DSN（与其他 MySQL 集成测试一致）。
func TestRepairInjectedSessionNames_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	st, err := OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	suffix := time.Now().Format("150405.000000000")
	tok, _, err := st.CreateToken("repair-"+suffix, nil, "auto", "", "")
	if err != nil {
		t.Fatal(err)
	}
	body := string(chatBody(
		userText("<goal_round>\nObjective: \"执行代码审计\"\nRound: 3/40\n</goal_round>"),
		userText("继续"),
	))
	sid := "auto2-repair-" + suffix
	for i := 0; i < 2; i++ {
		if err := st.InsertRequestLog(&RequestLog{
			TS: time.Now().UTC().Format(time.RFC3339), RequestID: "repair-" + suffix + "-" + string(rune('0'+i)),
			TokenID: tok.ID, Entry: "openai", RequestedModel: "m",
			Status: "success", HTTPStatus: 200, Attempts: 1,
			SessionID: sid, SessionName: "<goal_round> Objective: \"执行代码审计\"",
			RequestBody: body, ResponseBody: "{}",
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 清掉幂等标记，确保本次执行修复。
	_, _ = st.db.Exec(`DELETE FROM schema_meta WHERE key='session_name_injected_v1'`)
	st.RepairInjectedSessionNames()
	var name string
	if err := st.db.QueryRow(`SELECT session_name FROM request_logs WHERE session_id=? LIMIT 1`, sid).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "执行代码审计" {
		t.Fatalf("repaired name = %q, want 执行代码审计", name)
	}
	var n int
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM request_logs WHERE session_id=?`, sid).Scan(&n)
	if n != 2 {
		t.Fatalf("session rows = %d, history must stay grouped", n)
	}
	_, _ = st.db.Exec(`DELETE FROM request_logs WHERE session_id=?`, sid)
}
