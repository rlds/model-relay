package wire

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// This file converts between the OpenAI and Anthropic text-conversation
// representations via the canonical ConvRequest/ConvResponse. Tool calling
// (OpenAI tool_calls / Anthropic tool_use+tool_result) converts in both
// directions; non-text media (images) remain rejected.

// ---- requests → canonical ----

// OpenAIToConv parses an OpenAI chat request into canonical form.
func OpenAIToConv(body []byte) (*ConvRequest, error) {
	var req OpenAIChatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid openai request: %w", err)
	}
	out := &ConvRequest{
		Model: req.Model,
		// max_completion_tokens（新）优先，缺省回落 max_tokens（旧）
		MaxTokens:   req.MaxCompletionTokens,
		Temperature: req.Temperature,
		TopP:        req.TopP,
		Stop:        ParseOpenAIStop(req.Stop),
		Stream:      req.Stream,
	}
	if out.MaxTokens <= 0 {
		out.MaxTokens = req.MaxTokens
	}
	for _, t := range req.Tools {
		out.Tools = append(out.Tools, ConvTool{
			Name: t.Function.Name, Description: t.Function.Description, Schema: t.Function.Parameters,
		})
	}
	choice, err := parseOpenAIToolChoice(req.ToolChoice)
	if err != nil {
		return nil, err
	}
	out.ToolChoice = choice

	for i, m := range req.Messages {
		switch m.Role {
		case "system", "developer":
			text, err := ParseOpenAIContent(m.Content)
			if err != nil {
				return nil, fmt.Errorf("messages[%d]: %w", i, err)
			}
			out.System += text
		case "assistant":
			msg := ConvMessage{Role: "assistant"}
			text, err := ParseOpenAIContent(m.Content)
			if err != nil {
				return nil, fmt.Errorf("messages[%d]: %w", i, err)
			}
			msg.Text = text
			if len(m.ToolCalls) > 0 && string(m.ToolCalls) != "null" {
				calls, err := parseOpenAIToolCalls(m.ToolCalls)
				if err != nil {
					return nil, fmt.Errorf("messages[%d]: %w", i, err)
				}
				msg.ToolCalls = calls
			}
			out.Messages = append(out.Messages, msg)
		case "user":
			text, err := ParseOpenAIContent(m.Content)
			if err != nil {
				return nil, fmt.Errorf("messages[%d]: %w", i, err)
			}
			out.Messages = append(out.Messages, ConvMessage{Role: "user", Text: text})
		case "tool":
			text, err := ParseOpenAIContent(m.Content)
			if err != nil {
				return nil, fmt.Errorf("messages[%d]: %w", i, err)
			}
			out.Messages = append(out.Messages, ConvMessage{
				Role:        "user",
				ToolResults: []ConvToolResult{{CallID: m.ToolCallID, Content: text}},
			})
		default:
			return nil, fmt.Errorf("messages[%d]: role %q not supported in cross-protocol conversion", i, m.Role)
		}
	}
	return out, nil
}

// parseOpenAIToolChoice maps the raw tool_choice value to the canonical form.
func parseOpenAIToolChoice(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch s {
		case "auto", "none", "required":
			return map[string]string{"auto": "auto", "none": "none", "required": "any"}[s], nil
		}
		return "", fmt.Errorf("unsupported tool_choice %q", s)
	}
	var obj struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil && obj.Type == "function" && obj.Function.Name != "" {
		return "tool:" + obj.Function.Name, nil
	}
	return "", fmt.Errorf("unsupported tool_choice value")
}

// parseOpenAIToolCalls decodes a tool_calls array; arguments is a JSON string
// that must itself contain a JSON object.
func parseOpenAIToolCalls(raw json.RawMessage) ([]ConvToolCall, error) {
	var calls []OpenAIToolCall
	if err := json.Unmarshal(raw, &calls); err != nil {
		return nil, fmt.Errorf("invalid tool_calls: %w", err)
	}
	out := make([]ConvToolCall, 0, len(calls))
	for _, c := range calls {
		args := json.RawMessage(c.Function.Arguments)
		if strings.TrimSpace(c.Function.Arguments) == "" {
			args = json.RawMessage(`{}`)
		} else if !json.Valid(args) {
			return nil, fmt.Errorf("tool call %q: arguments is not valid JSON", c.Function.Name)
		}
		out = append(out, ConvToolCall{ID: c.ID, Name: c.Function.Name, Args: args})
	}
	return out, nil
}

// AnthropicToConv parses an Anthropic messages request into canonical form.
func AnthropicToConv(body []byte) (*ConvRequest, error) {
	var req AnthropicMessagesRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid anthropic request: %w", err)
	}
	sys, err := ParseAnthropicSystem(req.System)
	if err != nil {
		return nil, fmt.Errorf("system: %w", err)
	}
	out := &ConvRequest{
		Model:       req.Model,
		System:      sys,
		MaxTokens:   req.MaxTokens,
		Temperature: req.Temperature,
		TopP:        req.TopP,
		Stop:        req.StopSequences,
		Stream:      req.Stream,
	}
	for _, t := range req.Tools {
		out.Tools = append(out.Tools, ConvTool{Name: t.Name, Description: t.Description, Schema: t.InputSchema})
	}
	if len(req.ToolChoice) > 0 && string(req.ToolChoice) != "null" {
		var tc struct {
			Type string `json:"type"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal(req.ToolChoice, &tc); err != nil {
			return nil, fmt.Errorf("tool_choice: %w", err)
		}
		switch tc.Type {
		case "auto":
			out.ToolChoice = "auto"
		case "none":
			out.ToolChoice = "none"
		case "any":
			out.ToolChoice = "any"
		case "tool":
			out.ToolChoice = "tool:" + tc.Name
		}
	}

	for i, m := range req.Messages {
		if m.Role != "user" && m.Role != "assistant" {
			return nil, fmt.Errorf("messages[%d]: role %q not supported in cross-protocol conversion", i, m.Role)
		}
		blocks, err := ParseAnthropicBlocks(m.Content)
		if err != nil {
			return nil, fmt.Errorf("messages[%d]: %w", i, err)
		}
		msg := ConvMessage{Role: m.Role}
		for _, b := range blocks {
			switch b.Type {
			case "", "text":
				msg.Text += b.Text
			case "tool_use":
				args := b.Input
				if len(args) == 0 || string(args) == "null" {
					args = json.RawMessage(`{}`)
				}
				msg.ToolCalls = append(msg.ToolCalls, ConvToolCall{ID: b.ID, Name: b.Name, Args: args})
			case "tool_result":
				text, err := ParseAnthropicContent(b.Content)
				if err != nil {
					return nil, fmt.Errorf("messages[%d]: tool_result: %w", i, err)
				}
				msg.ToolResults = append(msg.ToolResults, ConvToolResult{CallID: b.ToolUseID, Content: text})
			default:
				return nil, fmt.Errorf("messages[%d]: unsupported content block type %q", i, b.Type)
			}
		}
		out.Messages = append(out.Messages, msg)
	}
	return out, nil
}

// ---- canonical → requests ----

// ConvToOpenAI builds an OpenAI chat request body.
func ConvToOpenAI(c *ConvRequest) ([]byte, error) {
	req := OpenAIChatRequest{Model: c.Model, MaxTokens: c.MaxTokens, Temperature: c.Temperature, TopP: c.TopP, Stream: c.Stream,
		ParallelToolCalls: c.ParallelToolCalls, ReasoningEffort: c.ReasoningEffort, ResponseFormat: c.ResponseFormat}
	if c.Stream && c.IncludeStreamUsage {
		req.StreamOptions = &OpenAIStreamOptions{IncludeUsage: true}
	}
	if len(c.Stop) == 1 {
		req.Stop, _ = json.Marshal(c.Stop[0])
	} else if len(c.Stop) > 1 {
		req.Stop, _ = json.Marshal(c.Stop)
	}
	for _, t := range c.Tools {
		var t2 OpenAITool
		t2.Type = "function"
		t2.Function.Name = t.Name
		t2.Function.Description = t.Description
		t2.Function.Parameters = t.Schema
		req.Tools = append(req.Tools, t2)
	}
	switch c.ToolChoice {
	case "auto":
		req.ToolChoice, _ = json.Marshal("auto")
	case "none":
		req.ToolChoice, _ = json.Marshal("none")
	case "any":
		req.ToolChoice, _ = json.Marshal("required")
	case "":
		// 未指定
	default: // tool:<name>
		name := strings.TrimPrefix(c.ToolChoice, "tool:")
		req.ToolChoice, _ = json.Marshal(map[string]any{
			"type": "function", "function": map[string]any{"name": name},
		})
	}
	if c.System != "" {
		b, _ := json.Marshal(c.System)
		req.Messages = append(req.Messages, OpenAIMessage{Role: "system", Content: b})
	}
	for _, m := range c.Messages {
		switch {
		case m.Role == "assistant" && len(m.ToolCalls) > 0:
			om := OpenAIMessage{Role: "assistant"}
			if m.Text != "" {
				b, _ := json.Marshal(m.Text)
				om.Content = b
			} else {
				om.Content = json.RawMessage("null")
			}
			for _, tc := range m.ToolCalls {
				oc := OpenAIToolCall{ID: tc.ID, Type: "function"}
				oc.Function.Name = tc.Name
				oc.Function.Arguments = string(tc.Args)
				om.ToolCallList = append(om.ToolCallList, oc)
			}
			if b, err := json.Marshal(om.ToolCallList); err == nil {
				om.ToolCalls = b
			}
			req.Messages = append(req.Messages, om)
		case len(m.ToolResults) > 0:
			for _, tr := range m.ToolResults {
				b, _ := json.Marshal(tr.Content)
				req.Messages = append(req.Messages, OpenAIMessage{
					Role: "tool", ToolCallID: tr.CallID, Content: b,
				})
			}
		default:
			b, _ := json.Marshal(m.Text)
			req.Messages = append(req.Messages, OpenAIMessage{Role: m.Role, Content: b})
		}
	}
	return json.Marshal(req)
}

// ConvToAnthropic builds an Anthropic messages request body.
func ConvToAnthropic(c *ConvRequest, defaultMaxTokens int) ([]byte, error) {
	req := AnthropicMessagesRequest{
		Model: c.Model, Temperature: c.Temperature, TopP: c.TopP,
		StopSequences: c.Stop, Stream: c.Stream,
		MaxTokens: c.MaxTokens,
	}
	if req.MaxTokens <= 0 {
		if defaultMaxTokens > 0 {
			req.MaxTokens = defaultMaxTokens
		} else {
			req.MaxTokens = 32768
		}
	}
	for _, t := range c.Tools {
		schema := t.Schema
		if len(schema) == 0 || string(schema) == "null" {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		req.Tools = append(req.Tools, AnthropicTool{Name: t.Name, Description: t.Description, InputSchema: schema})
	}
	switch c.ToolChoice {
	case "auto":
		req.ToolChoice, _ = json.Marshal(map[string]any{"type": "auto"})
	case "none":
		req.ToolChoice, _ = json.Marshal(map[string]any{"type": "none"})
	case "any":
		req.ToolChoice, _ = json.Marshal(map[string]any{"type": "any"})
	case "":
		// 未指定
	default: // tool:<name>
		req.ToolChoice, _ = json.Marshal(map[string]any{"type": "tool", "name": strings.TrimPrefix(c.ToolChoice, "tool:")})
	}
	if c.System != "" {
		req.System, _ = json.Marshal(c.System)
	}
	// Anthropic 要求 user/assistant 严格交替；把相邻同角色消息合并为一条，
	// 内容聚合为 block 数组（tool_result 必须聚合在紧随 tool_use 的 user 消息里）。
	type acc struct {
		role   string
		blocks []AnthropicBlock
	}
	var merged []acc
	flushText := func(a *acc, text string) {
		if text != "" {
			a.blocks = append(a.blocks, AnthropicBlock{Type: "text", Text: text})
		}
	}
	for _, m := range c.Messages {
		if len(merged) > 0 && merged[len(merged)-1].role == m.Role {
			a := &merged[len(merged)-1]
			flushText(a, m.Text)
			for _, tc := range m.ToolCalls {
				a.blocks = append(a.blocks, AnthropicBlock{Type: "tool_use", ID: tc.ID, Name: tc.Name, Input: tc.Args})
			}
			for _, tr := range m.ToolResults {
				cb, _ := json.Marshal(tr.Content)
				a.blocks = append(a.blocks, AnthropicBlock{Type: "tool_result", ToolUseID: tr.CallID, Content: cb})
			}
			continue
		}
		a := acc{role: m.Role}
		flushText(&a, m.Text)
		for _, tc := range m.ToolCalls {
			a.blocks = append(a.blocks, AnthropicBlock{Type: "tool_use", ID: tc.ID, Name: tc.Name, Input: tc.Args})
		}
		for _, tr := range m.ToolResults {
			cb, _ := json.Marshal(tr.Content)
			a.blocks = append(a.blocks, AnthropicBlock{Type: "tool_result", ToolUseID: tr.CallID, Content: cb})
		}
		merged = append(merged, a)
	}
	for _, a := range merged {
		cb, _ := json.Marshal(a.blocks)
		req.Messages = append(req.Messages, AnthropicMessage{Role: a.role, Content: cb})
	}
	return json.Marshal(req)
}

// ---- non-stream responses: upstream → canonical → client ----

// OpenAIRespToConv parses an OpenAI chat completion response.
func OpenAIRespToConv(body []byte) (*ConvResponse, error) {
	var resp OpenAIChatResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("invalid openai response: %w", err)
	}
	out := &ConvResponse{ID: resp.ID, Model: resp.Model}
	if u := resp.Usage; u != nil {
		out.Output = u.CompletionTokens
		if u.PromptDetails != nil {
			out.CacheRead = u.PromptDetails.CachedTokens
		}
		out.Input = u.PromptTokens - out.CacheRead // openai prompt 含缓存部分，规范拆开
		if out.Input < 0 {
			out.Input = 0
		}
	}
	if len(resp.Choices) > 0 {
		ch := resp.Choices[0]
		text, err := ParseOpenAIContent(ch.Message.Content)
		if err != nil {
			return nil, err
		}
		out.Text, out.Reason = text, ReasonFromOpenAI(ch.Reason)
		if len(ch.Message.ToolCalls) > 0 && string(ch.Message.ToolCalls) != "null" {
			calls, err := parseOpenAIToolCalls(ch.Message.ToolCalls)
			if err != nil {
				return nil, err
			}
			out.ToolCalls = calls
		}
	}
	return out, nil
}

// AnthropicRespToConv parses an Anthropic messages response.
func AnthropicRespToConv(body []byte) (*ConvResponse, error) {
	var resp AnthropicResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("invalid anthropic response: %w", err)
	}
	out := &ConvResponse{ID: resp.ID, Model: resp.Model,
		Input: resp.Usage.InputTokens, Output: resp.Usage.OutputTokens,
		CacheRead: resp.Usage.CacheReadInputTokens, CacheCreation: resp.Usage.CacheCreationInputTokens}
	for _, b := range resp.Content {
		switch b.Type {
		case "text":
			out.Text += b.Text
		case "tool_use":
			args := b.Input
			if len(args) == 0 || string(args) == "null" {
				args = json.RawMessage(`{}`)
			}
			out.ToolCalls = append(out.ToolCalls, ConvToolCall{ID: b.ID, Name: b.Name, Args: args})
		}
	}
	out.Reason = ReasonFromAnthropic(resp.StopReason)
	return out, nil
}

// ConvToOpenAIResp builds an OpenAI chat completion response body.
func ConvToOpenAIResp(c *ConvResponse) ([]byte, error) {
	if c.ID == "" {
		c.ID = "chatcmpl-relay"
	}
	if c.Model == "" {
		c.Model = "unknown"
	}
	msg := OpenAIMessage{Role: "assistant"}
	if c.Text != "" {
		b, _ := json.Marshal(c.Text)
		msg.Content = b
	} else {
		msg.Content = json.RawMessage("null")
	}
	for _, tc := range c.ToolCalls {
		oc := OpenAIToolCall{ID: tc.ID, Type: "function"}
		oc.Function.Name = tc.Name
		oc.Function.Arguments = string(tc.Args)
		msg.ToolCallList = append(msg.ToolCallList, oc)
	}
	if len(msg.ToolCallList) > 0 {
		if b, err := json.Marshal(msg.ToolCallList); err == nil {
			msg.ToolCalls = b
		}
	}
	resp := OpenAIChatResponse{
		ID: c.ID, Object: "chat.completion", Created: time.Now().Unix(), Model: c.Model,
		Usage: openaiUsage(c),
	}
	resp.Choices = append(resp.Choices, struct {
		Index   int           `json:"index"`
		Message OpenAIMessage `json:"message"`
		Reason  string        `json:"finish_reason"`
	}{
		Index:   0,
		Message: msg,
		Reason:  ReasonToOpenAI(c.Reason),
	})
	return json.Marshal(resp)
}

// ConvToAnthropicResp builds an Anthropic messages response body.
func ConvToAnthropicResp(c *ConvResponse) ([]byte, error) {
	if c.ID == "" {
		c.ID = "msg_relay"
	}
	if c.Model == "" {
		c.Model = "unknown"
	}
	blocks := []AnthropicBlock{}
	if c.Text != "" {
		blocks = append(blocks, AnthropicBlock{Type: "text", Text: c.Text})
	}
	for _, tc := range c.ToolCalls {
		blocks = append(blocks, AnthropicBlock{Type: "tool_use", ID: tc.ID, Name: tc.Name, Input: tc.Args})
	}
	if len(blocks) == 0 {
		blocks = append(blocks, AnthropicBlock{Type: "text", Text: ""})
	}
	resp := AnthropicResponse{
		ID: c.ID, Type: "message", Role: "assistant", Model: c.Model,
		Content:    blocks,
		StopReason: ReasonToAnthropic(c.Reason),
		Usage:      anthropicUsage(c),
	}
	return json.Marshal(resp)
}

// openaiUsage 规范 usage → openai 语义：prompt 含缓存读取/写入，cached_tokens 只算命中。
func openaiUsage(c *ConvResponse) *OpenAIUsage {
	prompt := c.Input + c.CacheRead + c.CacheCreation
	return &OpenAIUsage{
		PromptTokens:     prompt,
		CompletionTokens: c.Output,
		TotalTokens:      prompt + c.Output,
		PromptDetails:    &OpenAIPromptTokenDetails{CachedTokens: c.CacheRead},
	}
}

// anthropicUsage 规范 usage → anthropic 语义：input_tokens 不含缓存部分。
func anthropicUsage(c *ConvResponse) AnthropicUsage {
	return AnthropicUsage{
		InputTokens:              c.Input,
		OutputTokens:             c.Output,
		CacheReadInputTokens:     c.CacheRead,
		CacheCreationInputTokens: c.CacheCreation,
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
