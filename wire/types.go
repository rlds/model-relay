// Package wire implements the two client-facing wire protocols supported by
// the chess project's llm package: OpenAI-compatible chat completions and
// Anthropic messages — including request/response/streaming conversion
// between them (text conversations; see README for scope).
package wire

import (
	"encoding/json"
	"fmt"
)

// ---- OpenAI-compatible DTOs (conversion-focused; passthrough never parses) ----

// OpenAIMessage is one chat message. Content may be a string or an array of
// typed parts; only string/text parts are supported for cross-protocol
// conversion. Messages carrying tool_calls are rejected on the conversion
// path (same-protocol passthrough is unaffected).
type OpenAIMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content,omitempty"`
	ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"` // role=tool 时对应被回填的调用

	ToolCallList []OpenAIToolCall `json:"-"` // 构建侧的结构化视图（marshal 时并入 ToolCalls）
}

// OpenAIChatRequest is the /v1/chat/completions request (subset).
type OpenAIChatRequest struct {
	Model    string          `json:"model"`
	Messages []OpenAIMessage `json:"messages"`
	// MaxTokens 旧参数（max_tokens）；MaxCompletionTokens 新参数
	//（max_completion_tokens，o 系/gpt-5 系及新客户端默认使用）。
	// 两者语义相同：输出 token 上限。
	MaxTokens           int             `json:"max_tokens,omitempty"`
	MaxCompletionTokens int             `json:"max_completion_tokens,omitempty"`
	Temperature         *float64        `json:"temperature,omitempty"`
	TopP                *float64        `json:"top_p,omitempty"`
	Stream              bool            `json:"stream,omitempty"`
	Stop                json.RawMessage `json:"stop,omitempty"`
	Tools               []OpenAITool    `json:"tools,omitempty"`
	ToolChoice          json.RawMessage `json:"tool_choice,omitempty"`
	// ParallelToolCalls / ReasoningEffort / ResponseFormat 由 Responses 入口
	// 翻译而来，仅 OpenAI 系上游支持；其它上游构造时忽略。
	ParallelToolCalls *bool           `json:"parallel_tool_calls,omitempty"`
	ReasoningEffort   string          `json:"reasoning_effort,omitempty"`
	ResponseFormat    json.RawMessage `json:"response_format,omitempty"`
	// StreamOptions 仅在 Responses 入口要求上游在流末返回 usage 时设置。
	StreamOptions *OpenAIStreamOptions `json:"stream_options,omitempty"`
}

// OpenAIStreamOptions is the chat completions stream_options object.
type OpenAIStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// OpenAITool is one function-tool definition.
type OpenAITool struct {
	Type     string `json:"type"` // always "function"
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Parameters  json.RawMessage `json:"parameters,omitempty"`
	} `json:"function"`
}

// OpenAIUsage is the token usage block.
type OpenAIUsage struct {
	PromptTokens     int                       `json:"prompt_tokens"`
	CompletionTokens int                       `json:"completion_tokens"`
	TotalTokens      int                       `json:"total_tokens"`
	PromptDetails    *OpenAIPromptTokenDetails `json:"prompt_tokens_details,omitempty"`
}

// OpenAIPromptTokenDetails OpenAI 风格的输入 token 明细（缓存命中）。
type OpenAIPromptTokenDetails struct {
	CachedTokens int `json:"cached_tokens"`
}

// OpenAIChatResponse is the non-stream chat completion response (subset).
type OpenAIChatResponse struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Index   int           `json:"index"`
		Message OpenAIMessage `json:"message"`
		Reason  string        `json:"finish_reason"`
	} `json:"choices"`
	Usage *OpenAIUsage `json:"usage,omitempty"`
}

// OpenAIChunk is one streaming chunk of chat.completion.chunk.
type OpenAIChunk struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Role      string          `json:"role,omitempty"`
			Content   string          `json:"content,omitempty"`
			ToolCalls json.RawMessage `json:"tool_calls,omitempty"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason,omitempty"`
	} `json:"choices"`
	Usage *OpenAIUsage `json:"usage,omitempty"`
}

// OpenAIToolCall is one entry of an assistant message's tool_calls array.
type OpenAIToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"` // "function"
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"` // JSON object encoded as a string
	} `json:"function"`
}

// ---- Anthropic DTOs ----

// AnthropicBlock is one content block: text / tool_use / tool_result.
type AnthropicBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
	// tool_use
	ID    string          `json:"id,omitempty"`
	Name  string          `json:"name,omitempty"`
	Input json.RawMessage `json:"input,omitempty"`
	// tool_result
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
}

// AnthropicMessage is one message; content may be a string or block array.
type AnthropicMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// AnthropicMessagesRequest is the /v1/messages request (subset).
type AnthropicMessagesRequest struct {
	Model         string             `json:"model"`
	System        json.RawMessage    `json:"system,omitempty"`
	Messages      []AnthropicMessage `json:"messages"`
	MaxTokens     int                `json:"max_tokens,omitempty"`
	Temperature   *float64           `json:"temperature,omitempty"`
	TopP          *float64           `json:"top_p,omitempty"`
	StopSequences []string           `json:"stop_sequences,omitempty"`
	Stream        bool               `json:"stream,omitempty"`
	Tools         []AnthropicTool    `json:"tools,omitempty"`
	ToolChoice    json.RawMessage    `json:"tool_choice,omitempty"`
}

// AnthropicTool is one tool definition.
type AnthropicTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// AnthropicUsage is the Anthropic usage block.
type AnthropicUsage struct {
	InputTokens              int `json:"input_tokens"`
	OutputTokens             int `json:"output_tokens"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens,omitempty"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens,omitempty"`
}

// AnthropicResponse is the non-stream /v1/messages response (subset).
type AnthropicResponse struct {
	ID         string           `json:"id"`
	Type       string           `json:"type"`
	Role       string           `json:"role"`
	Model      string           `json:"model"`
	Content    []AnthropicBlock `json:"content"`
	StopReason string           `json:"stop_reason"`
	StopScq    *string          `json:"stop_sequence,omitempty"`
	Usage      AnthropicUsage   `json:"usage"`
}

// ---- canonical intermediate representation used by converters ----

// ConvMessage is one message in the canonical form. Text carries plain
// content; ToolCalls only appears on assistant messages, ToolResults only on
// user messages (a "tool" role message in OpenAI terms).
type ConvMessage struct {
	Role        string // "user" | "assistant"
	Text        string
	ToolCalls   []ConvToolCall
	ToolResults []ConvToolResult
}

// ConvToolCall is one function call issued by the assistant.
type ConvToolCall struct {
	ID   string
	Name string
	Args json.RawMessage // JSON object
}

// ConvToolResult pairs a tool output with the call it answers.
type ConvToolResult struct {
	CallID  string
	Content string
}

// ConvTool is one tool definition in canonical form.
type ConvTool struct {
	Name        string
	Description string
	Schema      json.RawMessage // JSON Schema
}

// ConvRequest is the protocol-neutral request.
type ConvRequest struct {
	Model       string
	System      string
	Messages    []ConvMessage
	MaxTokens   int
	Temperature *float64
	TopP        *float64
	Stop        []string
	Stream      bool
	Tools       []ConvTool
	ToolChoice  string // "auto" | "none" | "any" | "tool:<name>" | ""（未指定）
	// ParallelToolCalls 对应 OpenAI chat 的 parallel_tool_calls；nil = 未指定。
	ParallelToolCalls *bool
	// ReasoningEffort 对应 OpenAI chat 的 reasoning_effort（Responses
	// reasoning.effort）；空 = 未指定。非 OpenAI 系上游构造时忽略。
	ReasoningEffort string
	// ResponseFormat 对应 OpenAI chat 的 response_format（Responses
	// text.format）；nil = 未指定。
	ResponseFormat json.RawMessage
	// IncludeStreamUsage 为 true 时，OpenAI 系上游流式请求带
	// stream_options.include_usage，保证 response.completed 有 usage。
	IncludeStreamUsage bool
}

// ConvResponse is the protocol-neutral non-stream response.
type ConvResponse struct {
	ID            string
	Model         string
	Text          string
	ToolCalls     []ConvToolCall
	Reason        string // canonical finish: stop|length|tool_calls
	Input         int    // 未缓存输入 tokens
	Output        int
	CacheRead     int // 缓存读取命中 tokens
	CacheCreation int // 缓存新建写入 tokens
}

// ---- helpers ----

// ParseOpenAIContent decodes an OpenAI content field into plain text.
// Non-text parts (images, tool calls, …) are rejected.
func ParseOpenAIContent(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", fmt.Errorf("unsupported content format")
	}
	var out string
	for _, p := range parts {
		switch p.Type {
		case "", "text":
			out += p.Text
		default:
			return "", fmt.Errorf("unsupported content part type %q (cross-protocol conversion supports text only)", p.Type)
		}
	}
	return out, nil
}

// ParseAnthropicContent decodes an Anthropic content field (string or blocks).
func ParseAnthropicContent(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var blocks []AnthropicBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return "", fmt.Errorf("unsupported content format")
	}
	var out string
	for _, b := range blocks {
		switch b.Type {
		case "", "text":
			out += b.Text
		default:
			return "", fmt.Errorf("unsupported content block type %q (cross-protocol conversion supports text only)", b.Type)
		}
	}
	return out, nil
}

// ParseAnthropicBlocks decodes an Anthropic content field into blocks
// (string content becomes a single text block).
func ParseAnthropicBlocks(raw json.RawMessage) ([]AnthropicBlock, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if s == "" {
			return nil, nil
		}
		return []AnthropicBlock{{Type: "text", Text: s}}, nil
	}
	var blocks []AnthropicBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, fmt.Errorf("unsupported content format")
	}
	return blocks, nil
}

// ParseOpenAIStop decodes stop (string | []string).
func ParseOpenAIStop(raw json.RawMessage) []string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		return []string{one}
	}
	var many []string
	if err := json.Unmarshal(raw, &many); err == nil {
		return many
	}
	return nil
}

// ParseAnthropicSystem decodes system (string | blocks).
func ParseAnthropicSystem(raw json.RawMessage) (string, error) {
	return ParseAnthropicContent(raw)
}

// ReasonFromOpenAI maps an OpenAI finish_reason to the canonical form.
func ReasonFromOpenAI(r string) string {
	switch r {
	case "length":
		return "length"
	case "tool_calls":
		return "tool_calls"
	case "stop", "":
		return "stop"
	default:
		return "stop"
	}
}

// ReasonFromAnthropic maps an Anthropic stop_reason to the canonical form.
func ReasonFromAnthropic(r string) string {
	switch r {
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	default: // end_turn, stop_sequence, …
		return "stop"
	}
}

// ReasonToOpenAI maps canonical → OpenAI finish_reason.
func ReasonToOpenAI(r string) string {
	switch r {
	case "length":
		return "length"
	case "tool_calls":
		return "tool_calls"
	}
	return "stop"
}

// ReasonToAnthropic maps canonical → Anthropic stop_reason.
func ReasonToAnthropic(r string) string {
	switch r {
	case "length":
		return "max_tokens"
	case "tool_calls":
		return "tool_use"
	}
	return "end_turn"
}
