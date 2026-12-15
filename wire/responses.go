package wire

// Responses API（OpenAI Responses / Codex 直连）↔ canonical 的薄转换。
//
// 设计约束：Responses 只作为客户端入口协议存在，上游始终走现有 chat /
// messages 渠道。语义解释全部收敛在本文件与 responses_sse.go，gateway
// 主循环不感知 Responses 字段。

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// ---- 请求 DTO（Codex 实际使用的字段子集；未知字段忽略） ----

// ResponsesRequest 是 POST /v1/responses 的请求体。
type ResponsesRequest struct {
	Model              string              `json:"model"`
	Instructions       string              `json:"instructions,omitempty"`
	Input              json.RawMessage     `json:"input,omitempty"` // string | []ResponsesInputItem
	MaxOutputTokens    int                 `json:"max_output_tokens,omitempty"`
	Temperature        *float64            `json:"temperature,omitempty"`
	TopP               *float64            `json:"top_p,omitempty"`
	Stream             bool                `json:"stream,omitempty"`
	Tools              []ResponsesTool     `json:"tools,omitempty"`
	ToolChoice         json.RawMessage     `json:"tool_choice,omitempty"`
	ParallelToolCalls  *bool               `json:"parallel_tool_calls,omitempty"`
	Reasoning          *ResponsesReasoning `json:"reasoning,omitempty"`
	Text               *ResponsesText      `json:"text,omitempty"`
	Store              *bool               `json:"store,omitempty"`
	Include            []string            `json:"include,omitempty"`
	PromptCacheKey     string              `json:"prompt_cache_key,omitempty"`
	ClientMetadata     json.RawMessage     `json:"client_metadata,omitempty"`
	PreviousResponseID string              `json:"previous_response_id,omitempty"`
	Background         bool                `json:"background,omitempty"`
}

// ResponsesTool 是扁平工具定义：{type:"function", name, description, parameters}。
type ResponsesTool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// ResponsesReasoning 是 reasoning 配置；只使用 effort。
type ResponsesReasoning struct {
	Effort  string `json:"effort,omitempty"`
	Summary string `json:"summary,omitempty"`
}

// ResponsesText 是 text 配置；只使用 format。
type ResponsesText struct {
	Format json.RawMessage `json:"format,omitempty"`
}

// ResponsesInputItem 是 input 数组的一项。
type ResponsesInputItem struct {
	Type      string          `json:"type"`
	Role      string          `json:"role,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Output    json.RawMessage `json:"output,omitempty"`
}

// ResponsesError 是请求阶段可返回给 Codex 的结构化错误。
type ResponsesError struct {
	Status  int    // HTTP 状态码，缺省 400
	Type    string // invalid_request_error | unsupported_parameter
	Code    string
	Param   string
	Message string
}

func (e *ResponsesError) Error() string { return e.Message }

// newResponsesError 构造一个 400 请求错误。
func newResponsesError(code, param, message string) *ResponsesError {
	return &ResponsesError{Status: 400, Type: "invalid_request_error", Code: code, Param: param, Message: message}
}

// ---- 请求 → canonical ----

// ResponsesToConv 把 Responses 请求翻译为 canonical 请求。
// previous_response_id / background / 多模态输入返回结构化错误；未知字段忽略。
func ResponsesToConv(body []byte) (*ConvRequest, error) {
	var req ResponsesRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, newResponsesError("invalid_json", "", "invalid JSON body: "+err.Error())
	}
	if strings.TrimSpace(req.Model) == "" {
		return nil, newResponsesError("missing_parameter", "model", "missing required field: model")
	}
	if req.PreviousResponseID != "" {
		return nil, newResponsesError("unsupported_parameter", "previous_response_id",
			"previous_response_id is not supported by this relay")
	}
	if req.Background {
		return nil, newResponsesError("unsupported_parameter", "background",
			"background responses are not supported by this relay")
	}

	out := &ConvRequest{
		Model:             req.Model,
		MaxTokens:         req.MaxOutputTokens,
		Temperature:       req.Temperature,
		TopP:              req.TopP,
		Stream:            req.Stream,
		ParallelToolCalls: req.ParallelToolCalls,
	}
	if req.Reasoning != nil {
		out.ReasoningEffort = req.Reasoning.Effort
	}
	if req.Text != nil && len(req.Text.Format) > 0 && string(req.Text.Format) != "null" {
		format, err := responsesTextFormat(req.Text.Format)
		if err != nil {
			return nil, err
		}
		out.ResponseFormat = format
	}
	for i, t := range req.Tools {
		// Responses 只定义 function 工具；其它工具类型（local_shell/…）
		// 不是 chat 能表达的能力，忽略而不是报错（前向兼容）。
		if t.Type != "" && t.Type != "function" {
			continue
		}
		if strings.TrimSpace(t.Name) == "" {
			return nil, newResponsesError("invalid_request_error", fmt.Sprintf("tools[%d].name", i),
				"tool name is required")
		}
		out.Tools = append(out.Tools, ConvTool{Name: t.Name, Description: t.Description, Schema: t.Parameters})
	}
	choice, err := parseResponsesToolChoice(req.ToolChoice)
	if err != nil {
		return nil, err
	}
	out.ToolChoice = choice

	var systemParts []string
	if strings.TrimSpace(req.Instructions) != "" {
		systemParts = append(systemParts, req.Instructions)
	}
	if err := appendResponsesInput(out, &systemParts, req.Input); err != nil {
		return nil, err
	}
	if len(systemParts) > 0 {
		out.System = strings.Join(systemParts, "\n\n")
	}
	return out, nil
}

// appendResponsesInput 把 input（string 或 item 数组）追加到 canonical 请求。
// system/developer 消息进入 systemParts；instructions 已在此之前排入。
func appendResponsesInput(out *ConvRequest, systemParts *[]string, raw json.RawMessage) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	// input 也可以是单个字符串。
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		out.Messages = append(out.Messages, ConvMessage{Role: "user", Text: one})
		return nil
	}
	var items []ResponsesInputItem
	if err := json.Unmarshal(raw, &items); err != nil {
		return newResponsesError("invalid_request_error", "input", "input must be a string or an array of items")
	}
	for i, item := range items {
		typ := item.Type
		if typ == "" && item.Role != "" {
			typ = "message" // 容忍省略 type 的 message
		}
		switch typ {
		case "message":
			if err := appendResponsesMessage(out, systemParts, i, item); err != nil {
				return err
			}
		case "function_call":
			call, err := responsesFunctionCall(i, item)
			if err != nil {
				return err
			}
			// 追加到上一条 assistant 消息；没有则新建（连续 function_call
			// 共享同一条 assistant 消息）。
			n := len(out.Messages)
			if n > 0 && out.Messages[n-1].Role == "assistant" {
				out.Messages[n-1].ToolCalls = append(out.Messages[n-1].ToolCalls, call)
			} else {
				out.Messages = append(out.Messages, ConvMessage{Role: "assistant", ToolCalls: []ConvToolCall{call}})
			}
		case "function_call_output":
			content, err := responsesFunctionCallOutput(i, item)
			if err != nil {
				return err
			}
			out.Messages = append(out.Messages, ConvMessage{
				Role:        "user",
				ToolResults: []ConvToolResult{{CallID: item.CallID, Content: content}},
			})
		default:
			// reasoning / item_reference / 其它扩展项：丢弃（不参与 chat 语义）。
			continue
		}
	}
	return nil
}

// appendResponsesMessage 处理一条 role 消息。
func appendResponsesMessage(out *ConvRequest, systemParts *[]string, index int, item ResponsesInputItem) error {
	text, err := responsesContentText(item.Content, fmt.Sprintf("input[%d].content", index))
	if err != nil {
		return err
	}
	switch item.Role {
	case "system", "developer":
		if text != "" {
			*systemParts = append(*systemParts, text)
		}
	case "user", "assistant":
		out.Messages = append(out.Messages, ConvMessage{Role: item.Role, Text: text})
	default:
		return newResponsesError("invalid_request_error", fmt.Sprintf("input[%d].role", index),
			"unsupported message role: "+item.Role)
	}
	return nil
}

// responsesContentText 解析 content（string 或 part 数组）。
// 仅接受 input_text / output_text / text；多模态 part 返回带 param 的错误。
func responsesContentText(raw json.RawMessage, param string) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		return one, nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", newResponsesError("invalid_request_error", param, "unsupported content format")
	}
	var b strings.Builder
	for j, p := range parts {
		switch p.Type {
		case "", "text", "input_text", "output_text":
			b.WriteString(p.Text)
		default:
			return "", newResponsesError("invalid_request_error", fmt.Sprintf("%s[%d]", param, j),
				"unsupported content type: "+p.Type)
		}
	}
	return b.String(), nil
}

// responsesFunctionCall 解析一项 function_call。
func responsesFunctionCall(index int, item ResponsesInputItem) (ConvToolCall, error) {
	args, err := responsesJSONString(item.Arguments)
	if err != nil {
		return ConvToolCall{}, newResponsesError("invalid_request_error",
			fmt.Sprintf("input[%d].arguments", index), "function_call arguments must be a JSON string")
	}
	if strings.TrimSpace(args) == "" {
		args = "{}"
	}
	if !json.Valid([]byte(args)) {
		return ConvToolCall{}, newResponsesError("invalid_request_error",
			fmt.Sprintf("input[%d].arguments", index), "function_call arguments is not valid JSON")
	}
	if strings.TrimSpace(item.Name) == "" {
		return ConvToolCall{}, newResponsesError("invalid_request_error",
			fmt.Sprintf("input[%d].name", index), "function_call name is required")
	}
	return ConvToolCall{ID: item.CallID, Name: item.Name, Args: json.RawMessage(args)}, nil
}

// responsesFunctionCallOutput 解析一项 function_call_output 的文本内容。
func responsesFunctionCallOutput(index int, item ResponsesInputItem) (string, error) {
	if len(item.Output) == 0 || string(item.Output) == "null" {
		return "", nil
	}
	return responsesContentText(item.Output, fmt.Sprintf("input[%d].output", index))
}

// responsesJSONString 读取一个 JSON 字符串值。
func responsesJSONString(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}

// parseResponsesToolChoice 映射 tool_choice（扁平 object 与嵌套 object 都支持）。
func parseResponsesToolChoice(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch s {
		case "auto", "none", "required":
			return map[string]string{"auto": "auto", "none": "none", "required": "any"}[s], nil
		default:
			return "", nil // 未知取值忽略，不阻断请求
		}
	}
	var obj struct {
		Type     string `json:"type"`
		Name     string `json:"name"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return "", nil
	}
	if obj.Type == "function" {
		name := obj.Name
		if name == "" {
			name = obj.Function.Name
		}
		if name != "" {
			return "tool:" + name, nil
		}
	}
	return "", nil
}

// responsesTextFormat 把 Responses text.format 翻译为 chat response_format。
// {"type":"text"} / 空 = 不限制；json_schema 包进 chat 的 json_schema 字段。
func responsesTextFormat(raw json.RawMessage) (json.RawMessage, error) {
	var f struct {
		Type   string          `json:"type"`
		Name   string          `json:"name,omitempty"`
		Schema json.RawMessage `json:"schema,omitempty"`
		Strict *bool           `json:"strict,omitempty"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, nil
	}
	switch f.Type {
	case "", "text":
		return nil, nil
	case "json_object":
		return json.RawMessage(`{"type":"json_object"}`), nil
	case "json_schema":
		name := f.Name
		if name == "" {
			name = "response"
		}
		schema := f.Schema
		if len(schema) == 0 || string(schema) == "null" {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		js := map[string]any{"name": name, "schema": schema}
		if f.Strict != nil {
			js["strict"] = *f.Strict
		}
		b, err := json.Marshal(map[string]any{"type": "json_schema", "json_schema": js})
		if err != nil {
			return nil, nil
		}
		return b, nil
	default:
		return nil, nil // 未知 format 忽略
	}
}

// ---- canonical → 非流式响应 ----

// ResponsesUsage 是 Responses 协议的 usage 视图。
// Input 为未缓存输入，CacheRead 为缓存命中（cached_tokens）。
type ResponsesUsage struct {
	Input     int
	Output    int
	CacheRead int
}

// ConvToResponses 把 canonical 非流式响应翻译为 Responses 响应体。
func ConvToResponses(c *ConvResponse) ([]byte, error) {
	if c == nil {
		return nil, fmt.Errorf("nil conv response")
	}
	model := c.Model
	if model == "" {
		model = "unknown"
	}
	output := make([]any, 0, 2)
	if c.Text != "" {
		output = append(output, map[string]any{
			"id":     NewMessageID(),
			"type":   "message",
			"role":   "assistant",
			"status": "completed",
			"content": []any{map[string]any{
				"type": "output_text", "text": c.Text, "annotations": []any{},
			}},
		})
	}
	for _, call := range c.ToolCalls {
		args := string(call.Args)
		if strings.TrimSpace(args) == "" {
			args = "{}"
		}
		callID := call.ID
		if callID == "" {
			callID = NewCallID()
		}
		output = append(output, map[string]any{
			"id":        NewFunctionCallID(),
			"type":      "function_call",
			"call_id":   callID,
			"name":      call.Name,
			"arguments": args,
			"status":    "completed",
		})
	}
	resp := map[string]any{
		"id":         NewResponseID(),
		"object":     "response",
		"created_at": time.Now().Unix(),
		"status":     "completed",
		"model":      model,
		"output":     output,
		"usage":      responsesUsageMap(ResponsesUsage{Input: c.Input + c.CacheRead + c.CacheCreation, Output: c.Output, CacheRead: c.CacheRead}),
	}
	return json.Marshal(resp)
}

// responsesUsageMap 构造 Responses usage 块。
// input_tokens 是输入总量（含缓存命中），与 relay usage 记账口径一致；
// cached_tokens 是其中的缓存命中明细。
func responsesUsageMap(u ResponsesUsage) map[string]any {
	return map[string]any{
		"input_tokens":  u.Input,
		"output_tokens": u.Output,
		"total_tokens":  u.Input + u.Output,
		"input_tokens_details": map[string]any{
			"cached_tokens": u.CacheRead,
		},
		"output_tokens_details": map[string]any{
			"reasoning_tokens": 0,
		},
	}
}

// ---- 标识生成 ----

// NewResponseID 生成 resp_… 标识。
func NewResponseID() string { return "resp_" + randomHex(16) }

// NewMessageID 生成 msg_… 标识。
func NewMessageID() string { return "msg_" + randomHex(16) }

// NewFunctionCallID 生成 fc_… 标识。
func NewFunctionCallID() string { return "fc_" + randomHex(16) }

// NewCallID 生成 call_… 标识（上游未给 call id 时兜底）。
func NewCallID() string { return "call_" + randomHex(12) }

func randomHex(n int) string {
	b := make([]byte, (n+1)/2)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)[:n]
}
