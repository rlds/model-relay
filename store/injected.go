package store

import (
	"encoding/json"
	"regexp"
	"strings"
)

// 本文件集中维护「客户端/框架以 user 角色注入的默认上下文标签」清单，
// 用于会话命名（以及会话名修复）。来源：
//   - chagent：<task_round> / <task_state> / <runtime_context> / <context_pressure> / <system-reminder>
//   - DeepSeek Harness：<goal_round> / <goal_complete> / <goal_blocked> / <system-reminder>
//     / 时间采样通知 / 后台任务/子代理完成通知
//   - Codex：<environment_context> / <user_instructions> / <user_shell_command> /
//     <turn_aborted> / <subagent_notification> / <codex_internal_context> 等
//   - Claude Code：<command-name> / <command-message> / <command-args> / <bash-*> /
//     <local-command-*> / <ide_opened_file> / <ide_selection> / <task-notification> 等
//
// 这些标签包裹的是工具/框架自动注入的上下文，不是用户任务；会话名、会话
// 指纹与「自动注入」标记都应识别它们。注意：fingerprint 仍使用
// machineUserPrefixes 保持既有 auto2-* 会话 id 稳定，本清单只升级命名。

type injectedUserTag struct {
	open       string // 小写开标签前缀（可带 attributes，如 <codex_internal_context）
	closeTag   string // 小写闭合标签；空 = 无闭合（按行截断）
	nameSource bool   // 块内 Objective/目标 可作为会话名兜底（goal/task 类）
	source     string // 来源说明（仅注释/测试可读）
}

var injectedUserTags = []injectedUserTag{
	// —— DeepSeek Harness：目标轮次 / 收尾上下文 ——
	{"<goal_round>", "</goal_round>", true, "dsh"},
	{"<goal_complete>", "</goal_complete>", true, "dsh"},
	{"<goal_blocked>", "</goal_blocked>", true, "dsh"},
	{"<task-notification>", "</task-notification>", false, "dsh/claude"},
	{"<compacted-summary>", "</compacted-summary>", false, "dsh"},
	{"<transcript>", "</transcript>", false, "dsh/claude"},
	{"<system-reminder>", "</system-reminder>", false, "dsh/chagent/claude"},
	{"<environment_context>", "</environment_context>", false, "codex"},
	// —— chagent：自主轮次 / 任务状态 / 运行时快照 ——
	{"<task_round>", "</task_round>", true, "chagent"},
	{"<task_state>", "</task_state>", true, "chagent"},
	{"<runtime_context>", "</runtime_context>", false, "chagent"},
	{"<context_pressure>", "</context_pressure>", false, "chagent"},
	// —— Codex：用户/环境/命令/通知等上下文 ——
	{"<user_instructions>", "</user_instructions>", false, "codex"},
	{"<environments_instructions>", "</environments_instructions>", false, "codex"},
	{"<apps_instructions>", "</apps_instructions>", false, "codex"},
	{"<skills_instructions>", "</skills_instructions>", false, "codex"},
	{"<plugins_instructions>", "</plugins_instructions>", false, "codex"},
	{"<collaboration_mode>", "</collaboration_mode>", false, "codex"},
	{"<multi_agent_mode>", "</multi_agent_mode>", false, "codex"},
	{"<multi_agent_role>", "</multi_agent_role>", false, "codex"},
	{"<realtime_conversation>", "</realtime_conversation>", false, "codex"},
	{"<context_window_guidance>", "</context_window_guidance>", false, "codex"},
	{"<context_window>", "</context_window>", false, "codex"},
	{"<current_time_reminder>", "</current_time_reminder>", false, "codex"},
	{"<image_resize_notice>", "</image_resize_notice>", false, "codex"},
	{"<model_switch>", "</model_switch>", false, "codex"},
	{"<node_repl_review_evidence>", "</node_repl_review_evidence>", false, "codex"},
	{"<personality_spec>", "</personality_spec>", false, "codex"},
	{"<recommended_plugins>", "</recommended_plugins>", false, "codex"},
	{"<rollout_budget>", "</rollout_budget>", false, "codex"},
	{"<subagent_notification>", "</subagent_notification>", false, "codex"},
	{"<user_shell_command>", "</user_shell_command>", false, "codex"},
	{"<turn_aborted>", "</turn_aborted>", false, "codex"},
	{"<goal_context>", "</goal_context>", true, "codex"},
	// codex_internal_context 带属性（source=…），只按开前缀匹配。
	{"<codex_internal_context", "</codex_internal_context>", false, "codex"},
	// —— Claude Code：斜杠命令 / 终端 / hooks / IDE / 跨会话消息 ——
	{"<command-name>", "</command-name>", false, "claude"},
	{"<command-message>", "</command-message>", false, "claude"},
	{"<command-args>", "</command-args>", false, "claude"},
	{"<bash-input>", "</bash-input>", false, "claude"},
	{"<bash-stdout>", "</bash-stdout>", false, "claude"},
	{"<bash-stderr>", "</bash-stderr>", false, "claude"},
	{"<local-command-stdout>", "</local-command-stdout>", false, "claude"},
	{"<local-command-stderr>", "</local-command-stderr>", false, "claude"},
	{"<local-command-caveat>", "</local-command-caveat>", false, "claude"},
	{"<user-prompt-submit-hook>", "</user-prompt-submit-hook>", false, "claude"},
	{"<session-start-hook>", "</session-start-hook>", false, "claude"},
	{"<teammate-message>", "</teammate-message>", false, "claude"},
	{"<channel-message>", "</channel-message>", false, "claude"},
	{"<cross-session-message>", "</cross-session-message>", false, "claude"},
	{"<ide_opened_file>", "</ide_opened_file>", false, "claude"},
	{"<ide_selection>", "</ide_selection>", false, "claude"},
	{"<tick>", "</tick>", false, "claude"},
	{"<fork-boilerplate>", "</fork-boilerplate>", false, "claude"},
	{"<ultraplan>", "</ultraplan>", false, "claude"},
	{"<remote-review>", "</remote-review>", false, "claude"},
	{"<remote-review-progress>", "</remote-review-progress>", false, "claude"},
}

// injectedPlainPrefixes 非 XML 标签形态的自动注入文本（小写前缀）。
var injectedPlainPrefixes = []string{
	// chagent 每轮注入的记忆索引/今日日记，不是用户任务标题来源。
	"# 记忆",
	"# memory",
	"记忆索引与今日日记如下",
	"background job ",      // dsh 后台任务完成通知
	"background subagent ", // dsh 子代理完成/失败通知
	// Codex 旧会话中的用户可见警告（不再产生，但历史记录需识别）
	"warning: your account was flagged for potentially high-risk cyber activity",
	"warning: the maximum number of unified exec processes you can keep open is",
	"warning: apply_patch was requested via ",
	// Claude Code 合成用户消息（中断/拒绝/无响应/占位），不是用户任务
	"[request interrupted by user]",
	"[tool use interrupted]",
	"the user doesn't want to take this action right now.",
	"the user doesn't want to proceed with this tool use.",
	"no response requested.",
	"permission to use ",
	"permission for this tool use was denied.",
	"the agent proposed a plan that was rejected by the user.",
	"[tool result missing due to internal error]",
}

func matchInjectedTag(lower string) (injectedUserTag, bool) {
	for _, t := range injectedUserTags {
		if strings.HasPrefix(lower, t.open) {
			return t, true
		}
	}
	return injectedUserTag{}, false
}

// isChagentMemoryPreamble 判断文本是否以 chagent 每轮注入的记忆索引/日记开头。
func isChagentMemoryPreamble(s string) bool {
	t := strings.ToLower(strings.TrimSpace(s))
	return strings.HasPrefix(t, "# 记忆") || strings.HasPrefix(t, "# memory") ||
		strings.HasPrefix(t, "记忆索引与今日日记如下")
}

// IsInjectedUserText 判断 user 消息/会话名是否为框架自动注入内容。
// 与 IsMachineUserText 的区别：本函数覆盖 chagent/dsh/codex/claude 的
// 完整标签清单，用于会话命名与名称修复；IsMachineUserText 保持旧清单，
// 仅用于会话指纹，避免既有 auto2-* 会话 id 漂移。
func IsInjectedUserText(s string) bool {
	t := strings.ToLower(strings.TrimSpace(s))
	if t == "" {
		return false
	}
	// <session> 包裹的是真实任务本体，不是注入上下文。
	if strings.HasPrefix(t, "<session>") {
		return false
	}
	if _, ok := matchInjectedTag(t); ok {
		return true
	}
	if IsMachineUserText(t) {
		return true
	}
	for _, p := range injectedPlainPrefixes {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}

// stripLeadingInjectedBlocks 剥掉消息开头连续的注入块，返回剩余真实文本与
// 首个可用的任务名兜底（goal/task 块的 Objective/目标）。
//
// 同一条 user 消息里客户端常把注入上下文与真实问题拼在一起（Claude Code
// 的 <ide_opened_file>/<system-reminder>、Codex 的 <environment_context> 等），
// 直接整条判机器会丢掉真实问题；这里逐块剥离。
func stripLeadingInjectedBlocks(s string) (rest, fallback string) {
	s = strings.TrimSpace(s)
	for s != "" {
		lower := strings.ToLower(s)
		// <session> 包裹内部是真实任务本体：取内部内容继续处理。
		if strings.HasPrefix(lower, "<session>") {
			open := strings.Index(s, ">")
			if open < 0 {
				return "", fallback
			}
			if close := strings.Index(lower, "</session>"); close > open {
				s = strings.TrimSpace(s[open+1 : close])
			} else {
				s = strings.TrimSpace(s[open+1:])
			}
			continue
		}
		tag, ok := matchInjectedTag(lower)
		if !ok {
			break
		}
		open := strings.Index(s, ">")
		if open < 0 {
			return "", fallback
		}
		bodyStart := open + 1
		end := len(s)
		bodyEnd := len(s)
		if tag.closeTag != "" {
			if i := strings.Index(lower[bodyStart:], tag.closeTag); i >= 0 {
				bodyEnd = bodyStart + i
				end = bodyEnd + len(tag.closeTag)
			} else if i := strings.Index(s[bodyStart:], "\n"); i >= 0 {
				// 无闭合标签（IDE 提示、ticks 等）：按行截断，保留后续内容。
				bodyEnd = bodyStart + i
				end = bodyEnd
			}
		} else if i := strings.Index(s[bodyStart:], "\n"); i >= 0 {
			bodyEnd = bodyStart + i
			end = bodyEnd
		}
		if tag.nameSource && fallback == "" {
			fallback = injectedObjective(s[bodyStart:bodyEnd])
		}
		s = strings.TrimSpace(s[end:])
	}
	if s == "" {
		return "", fallback
	}
	if IsInjectedUserText(s) {
		return "", fallback
	}
	return s, fallback
}

var injectedObjectiveRe = regexp.MustCompile(`(?im)^\s*(objective|目标)\s*[:：]\s*(.+)$`)

// injectedObjective 从 goal/task 块中提取 Objective/目标（JSON 引号字符串）。
func injectedObjective(body string) string {
	m := injectedObjectiveRe.FindStringSubmatch(body)
	if m == nil {
		return ""
	}
	v := strings.TrimSpace(m[2])
	if strings.HasPrefix(v, `"`) {
		var s string
		if err := json.Unmarshal([]byte(v), &s); err == nil {
			return strings.TrimSpace(s)
		}
	}
	return strings.Trim(strings.TrimSpace(v), `"`)
}

// nameFromUserText 从一条 user 消息文本得到命名候选：
//   - candidate：剥离注入块后剩余的真实文本（同消息内的真实问题优先）
//   - fallback：若只有 goal/task 注入块，用其 Objective/目标兜底
func nameFromUserText(text string) (candidate, fallback string) {
	return stripLeadingInjectedBlocks(text)
}

// nameFromUserContent 处理 chat/原有 content 结构（字符串或 text blocks）。
func nameFromUserContent(raw []byte) (candidate, fallback string) {
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return nameFromUserText(single)
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return "", ""
	}
	var parts []string
	for _, b := range blocks {
		if b.Type == "text" && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	if len(parts) == 0 {
		return "", ""
	}
	return nameFromUserText(strings.Join(parts, "\n"))
}

// nameFromResponsesBody 处理 Responses API 的 input（string 或 item 数组）。
func nameFromResponsesBody(body []byte) (candidate, fallback string) {
	var probe struct {
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(body, &probe); err != nil || len(probe.Input) == 0 || string(probe.Input) == "null" {
		return "", ""
	}
	var one string
	if err := json.Unmarshal(probe.Input, &one); err == nil {
		return nameFromUserText(one)
	}
	var items []struct {
		Type    string          `json:"type"`
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(probe.Input, &items); err != nil {
		return "", ""
	}
	for _, item := range items {
		if item.Role != "user" || (item.Type != "" && item.Type != "message") || len(item.Content) == 0 {
			continue
		}
		text := responsesContentPlainText(item.Content)
		if text == "" {
			continue
		}
		if c, f := nameFromUserText(text); c != "" || f != "" {
			return c, f
		}
	}
	return "", ""
}
