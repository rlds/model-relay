package wire

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestOpenAIToConvAndBack(t *testing.T) {
	src := `{"model":"gpt-x","messages":[
		{"role":"system","content":"be nice"},
		{"role":"user","content":[{"type":"text","text":"hello"}]},
		{"role":"assistant","content":"hi there"},
		{"role":"user","content":"how are you?"}],
		"max_tokens":123,"temperature":0.5,"stop":"END"}`

	conv, err := OpenAIToConv([]byte(src))
	if err != nil {
		t.Fatalf("OpenAIToConv: %v", err)
	}
	if conv.System != "be nice" || len(conv.Messages) != 3 || conv.MaxTokens != 123 {
		t.Fatalf("unexpected conv: %+v", conv)
	}
	if conv.Stop == nil || conv.Stop[0] != "END" {
		t.Fatalf("stop not parsed: %v", conv.Stop)
	}

	out, err := ConvToAnthropic(conv, 4096)
	if err != nil {
		t.Fatalf("ConvToAnthropic: %v", err)
	}
	var req AnthropicMessagesRequest
	if err := json.Unmarshal(out, &req); err != nil {
		t.Fatal(err)
	}
	if req.MaxTokens != 123 || req.Model != "gpt-x" || len(req.Messages) != 3 {
		t.Fatalf("unexpected anthropic req: %s", out)
	}
	var sys string
	_ = json.Unmarshal(req.System, &sys)
	if sys != "be nice" {
		t.Fatalf("system not converted: %q", sys)
	}
}

func TestAnthropicToConvAndBack(t *testing.T) {
	src := `{"model":"claude-x","system":[{"type":"text","text":"sys block"}],
		"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"text","text":"hello"}]}],
		"max_tokens":50,"stop_sequences":["A","B"]}`
	conv, err := AnthropicToConv([]byte(src))
	if err != nil {
		t.Fatalf("AnthropicToConv: %v", err)
	}
	if conv.System != "sys block" || len(conv.Messages) != 2 || len(conv.Stop) != 2 {
		t.Fatalf("unexpected conv: %+v", conv)
	}
	out, err := ConvToOpenAI(conv)
	if err != nil {
		t.Fatal(err)
	}
	var req OpenAIChatRequest
	if err := json.Unmarshal(out, &req); err != nil {
		t.Fatal(err)
	}
	if len(req.Messages) != 3 || req.Messages[0].Role != "system" {
		t.Fatalf("unexpected openai req: %s", out)
	}
	// system content should be a JSON string
	var sysText string
	if err := json.Unmarshal(req.Messages[0].Content, &sysText); err != nil || sysText != "sys block" {
		t.Fatalf("system conversion broken: %s", req.Messages[0].Content)
	}
}

func TestNonStreamResponseConversion(t *testing.T) {
	openaiResp := `{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"gpt-x",
		"choices":[{"index":0,"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],
		"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18}}`

	conv, err := OpenAIRespToConv([]byte(openaiResp))
	if err != nil {
		t.Fatal(err)
	}
	anth, err := ConvToAnthropicResp(conv)
	if err != nil {
		t.Fatal(err)
	}
	var ar AnthropicResponse
	if err := json.Unmarshal(anth, &ar); err != nil {
		t.Fatal(err)
	}
	var text string
	for _, b := range ar.Content {
		if b.Type == "text" {
			text += b.Text
		}
	}
	if text != "answer" {
		t.Fatalf("text not converted: %s", anth)
	}
	if ar.Usage.InputTokens != 11 || ar.Usage.OutputTokens != 7 {
		t.Fatalf("usage not mapped: %+v", ar.Usage)
	}
	if ar.StopReason != "end_turn" || ar.Type != "message" {
		t.Fatalf("anthropic fields wrong: %+v", ar)
	}

	// and back: anthropic → openai
	conv2, err := AnthropicRespToConv(anth)
	if err != nil {
		t.Fatal(err)
	}
	if conv2.Text != "answer" || conv2.Input != 11 || conv2.Output != 7 {
		t.Fatalf("round trip mismatch: %+v", conv2)
	}
	out, _ := ConvToOpenAIResp(conv2)
	var or OpenAIChatResponse
	if err := json.Unmarshal(out, &or); err != nil {
		t.Fatal(err)
	}
	if or.Usage.PromptTokens != 11 || or.Choices[0].Reason != "stop" {
		t.Fatalf("openai resp wrong: %s", out)
	}
}

func TestOpenAIChunkToAnthropicStream(t *testing.T) {
	var buf strings.Builder
	w := NewSSEWriter(&buf, true)
	conv := &OpenAIChunkToAnthropic{}

	chunk1 := `{"id":"c1","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"Hel"}}]}`
	chunk2 := `{"id":"c1","model":"m","choices":[{"index":0,"delta":{"content":"lo"}}]}`
	chunk3 := `{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`

	for _, raw := range []string{chunk1, chunk2, chunk3} {
		var ch OpenAIChunk
		if err := json.Unmarshal([]byte(raw), &ch); err != nil {
			t.Fatal(err)
		}
		if err := conv.Convert(&ch, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := conv.Flush(w); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{"event: message_start", "content_block_delta", `"text":"Hel"`, `"text":"lo"`, "content_block_stop", `"stop_reason":"end_turn"`, "message_stop", `"input_tokens":3`} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in anthropic stream:\n%s", want, out)
		}
	}
}

func TestAnthropicStreamToOpenAI(t *testing.T) {
	var buf strings.Builder
	w := NewSSEWriter(&buf, false)
	conv := &AnthropicToOpenAIStream{}

	events := []string{
		`{"type":"message_start","message":{"id":"msg_1","role":"assistant","model":"claude-x","usage":{"input_tokens":9,"output_tokens":0}}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hey"}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}`,
		`{"type":"message_stop"}`,
	}
	for _, raw := range events {
		var data map[string]any
		if err := json.Unmarshal([]byte(raw), &data); err != nil {
			t.Fatal(err)
		}
		if err := conv.Convert("", data, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Done(); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{`"role":"assistant"`, `"content":"Hey"`, `"finish_reason":"stop"`, `"prompt_tokens":9`, `"completion_tokens":4`, "data: [DONE]"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in openai stream:\n%s", want, out)
		}
	}
}

func TestScanSSEAndRawFrames(t *testing.T) {
	payload := "event: message_start\ndata: {\"a\":1}\n\ndata: [DONE]\n\n"
	var events []SSEEvent
	if err := ScanSSE(strings.NewReader(payload), func(ev SSEEvent) error {
		events = append(events, ev)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Name != "message_start" || events[1].Name != "" {
		t.Fatalf("scan events wrong: %+v", events)
	}

	var frames []string
	if err := ForEachRawFrame(strings.NewReader(payload), func(frame []byte, ev SSEEvent) error {
		frames = append(frames, string(frame))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(frames) != 2 || !strings.HasPrefix(frames[0], "event: message_start\n") {
		t.Fatalf("raw frames wrong: %+v", frames)
	}
}

// ---- 工具调用跨协议转换（双向）----

func TestOpenAIToAnthropicTools(t *testing.T) {
	src := `{
		"model":"opus","stream":false,"max_tokens":1024,
		"tools":[{"type":"function","function":{"name":"get_weather","description":"查天气","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}],
		"tool_choice":"auto",
		"messages":[
			{"role":"user","content":"北京天气如何"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"北京\"}"}}]},
			{"role":"tool","tool_call_id":"call_1","content":"晴 25度"},
			{"role":"tool","tool_call_id":"call_1","content":"湿度 40%"}
		]}`
	conv, err := OpenAIToConv([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	if len(conv.Tools) != 1 || conv.Tools[0].Name != "get_weather" || conv.ToolChoice != "auto" {
		t.Fatalf("tools/tool_choice 解析错误: %+v choice=%q", conv.Tools, conv.ToolChoice)
	}
	// 助手消息带 tool_use
	if len(conv.Messages[1].ToolCalls) != 1 || conv.Messages[1].ToolCalls[0].ID != "call_1" {
		t.Fatalf("tool_calls 解析错误: %+v", conv.Messages[1])
	}
	if string(conv.Messages[1].ToolCalls[0].Args) != `{"city":"北京"}` {
		t.Fatalf("arguments 未转成 JSON 对象: %s", conv.Messages[1].ToolCalls[0].Args)
	}
	// 两条 tool 消息
	if len(conv.Messages[2].ToolResults) != 1 || len(conv.Messages[3].ToolResults) != 1 {
		t.Fatalf("tool 角色解析错误: %+v %+v", conv.Messages[2], conv.Messages[3])
	}

	out, err := ConvToAnthropic(conv, 0)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	tools, _ := got["tools"].([]any)
	if len(tools) != 1 {
		t.Fatalf("tools 数 = %d", len(tools))
	}
	t0, _ := tools[0].(map[string]any)
	if t0["name"] != "get_weather" || t0["input_schema"] == nil {
		t.Fatalf("anthropic tools 字段错误: %v", t0)
	}
	if choice, _ := got["tool_choice"].(map[string]any); choice == nil || choice["type"] != "auto" {
		t.Fatalf("tool_choice 错误: %v", got["tool_choice"])
	}
	msgs, _ := got["messages"].([]any)
	if len(msgs) != 3 { // user / assistant(tool_use) / user(两个 tool_result 合并)
		t.Fatalf("合并后消息数 = %d（应 3）: %s", len(msgs), out)
	}
	last, _ := msgs[2].(map[string]any)
	if last["role"] != "user" {
		t.Fatalf("tool_result 消息角色 = %v", last["role"])
	}
	blocks, _ := last["content"].([]any)
	if len(blocks) != 2 {
		t.Fatalf("tool_result 块数 = %d（应 2 合并）", len(blocks))
	}
	b0, _ := blocks[0].(map[string]any)
	if b0["type"] != "tool_result" || b0["tool_use_id"] != "call_1" || b0["content"] != "晴 25度" {
		t.Fatalf("tool_result 块错误: %v", b0)
	}
}

func TestAnthropicToOpenAITools(t *testing.T) {
	src := `{
		"model":"glm-5.3","max_tokens":512,
		"tools":[{"name":"get_weather","description":"查天气","input_schema":{"type":"object","properties":{"city":{"type":"string"}}}}],
		"tool_choice":{"type":"tool","name":"get_weather"},
		"messages":[
			{"role":"user","content":[{"type":"text","text":"天气?"}]},
			{"role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"get_weather","input":{"city":"北京"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":[{"type":"text","text":"晴 25度"}]}]}
		]}`
	conv, err := AnthropicToConv([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	if len(conv.Tools) != 1 || conv.ToolChoice != "tool:get_weather" {
		t.Fatalf("tools 解析错误: %+v choice=%q", conv.Tools, conv.ToolChoice)
	}
	if len(conv.Messages[1].ToolCalls) != 1 || conv.Messages[1].ToolCalls[0].Name != "get_weather" {
		t.Fatalf("tool_use 块解析错误: %+v", conv.Messages[1])
	}
	if conv.Messages[2].ToolResults[0].Content != "晴 25度" {
		t.Fatalf("tool_result 内容解析错误: %+v", conv.Messages[2])
	}

	out, err := ConvToOpenAI(conv)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Tools []struct {
			Type     string `json:"type"`
			Function struct {
				Name       string          `json:"name"`
				Parameters json.RawMessage `json:"parameters"`
			} `json:"function"`
		} `json:"tools"`
		ToolChoice json.RawMessage `json:"tool_choice"`
		Messages   []struct {
			Role      string `json:"role"`
			ToolCalls []struct {
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
			ToolCallID string          `json:"tool_call_id"`
			Content    json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Tools) != 1 || got.Tools[0].Type != "function" || got.Tools[0].Function.Name != "get_weather" || got.Tools[0].Function.Parameters == nil {
		t.Fatalf("openai tools 错误: %s", out)
	}
	if string(got.ToolChoice) != `{"function":{"name":"get_weather"},"type":"function"}` &&
		!strings.Contains(string(got.ToolChoice), `"name":"get_weather"`) {
		t.Fatalf("tool_choice 错误: %s", got.ToolChoice)
	}
	var asst bool
	for _, m := range got.Messages {
		if m.Role == "assistant" && len(m.ToolCalls) == 1 {
			asst = true
			if m.ToolCalls[0].ID != "tu_1" || m.ToolCalls[0].Function.Name != "get_weather" ||
				m.ToolCalls[0].Function.Arguments != `{"city":"北京"}` {
				t.Fatalf("tool_calls 错误: %+v", m.ToolCalls[0])
			}
		}
		if m.Role == "tool" && m.ToolCallID != "tu_1" {
			t.Fatalf("tool 消息 tool_call_id = %q", m.ToolCallID)
		}
	}
	if !asst {
		t.Fatalf("assistant tool_calls 消息缺失: %s", out)
	}
}

func TestToolResponseConversion(t *testing.T) {
	// anthropic 响应带 tool_use → openai 响应带 tool_calls
	antResp := `{"id":"msg_1","type":"message","role":"assistant","model":"opus",
		"content":[{"type":"text","text":"我查一下"},{"type":"tool_use","id":"tu_9","name":"get_weather","input":{"city":"北京"}}],
		"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":20}}`
	conv, err := AnthropicRespToConv([]byte(antResp))
	if err != nil {
		t.Fatal(err)
	}
	if conv.Reason != "tool_calls" || len(conv.ToolCalls) != 1 || conv.ToolCalls[0].Name != "get_weather" {
		t.Fatalf("anthropic 响应解析错误: %+v", conv)
	}
	out, err := ConvToOpenAIResp(conv)
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	for _, want := range []string{`"finish_reason":"tool_calls"`, `"id":"tu_9"`, `"name":"get_weather"`, `arguments":"{\"city\":\"北京\"}"`} {
		if !strings.Contains(s, want) {
			t.Fatalf("openai 响应缺 %s: %s", want, s)
		}
	}

	// openai 响应带 tool_calls → anthropic 响应带 tool_use
	oaiResp := `{"id":"c1","object":"chat.completion","model":"glm","created":1,
		"choices":[{"index":0,"message":{"role":"assistant","content":null,
			"tool_calls":[{"id":"call_9","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"北京\"}"}}]},
			"finish_reason":"tool_calls"}],
		"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}`
	conv2, err := OpenAIRespToConv([]byte(oaiResp))
	if err != nil {
		t.Fatal(err)
	}
	if conv2.Reason != "tool_calls" || len(conv2.ToolCalls) != 1 || string(conv2.ToolCalls[0].Args) != `{"city":"北京"}` {
		t.Fatalf("openai 响应解析错误: %+v", conv2)
	}
	out2, err := ConvToAnthropicResp(conv2)
	if err != nil {
		t.Fatal(err)
	}
	s2 := string(out2)
	for _, want := range []string{`"stop_reason":"tool_use"`, `"id":"call_9"`, `"input":{"city":"北京"}`} {
		if !strings.Contains(s2, want) {
			t.Fatalf("anthropic 响应缺 %s: %s", want, s2)
		}
	}
}

// 流式：anthropic 上游 tool_use → openai 客户端 tool_calls 增量
func TestAnthropicToOpenAIStreamTools(t *testing.T) {
	var b bytes.Buffer
	w := NewSSEWriter(&b, false) // openai 客户端
	conv := &AnthropicToOpenAIStream{}
	events := []string{
		`event: message_start
data: {"type":"message_start","message":{"id":"m1","model":"opus","usage":{"input_tokens":9}}}`,
		`event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu_1","name":"get_weather","input":{}}}`,
		`event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"a\":"}}`,
		`event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"1}"}}`,
		`event: content_block_stop
data: {"type":"content_block_stop","index":0}`,
		`event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}`,
	}
	for _, e := range events {
		name, data := splitSSETestLine(e)
		if err := conv.Convert(name, data, w); err != nil {
			t.Fatal(err)
		}
	}
	// 结构化断言（map 键序无语义，不能做严格子串匹配）
	type tcDelta struct {
		Index    int    `json:"index"`
		ID       string `json:"id"`
		Type     string `json:"type"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	type chunkT struct {
		Choices []struct {
			Delta struct {
				ToolCalls []tcDelta `json:"tool_calls"`
			} `json:"delta"`
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
		Usage *struct {
			Prompt     int `json:"prompt_tokens"`
			Completion int `json:"completion_tokens"`
		} `json:"usage"`
	}
	var chunks []chunkT
	for _, line := range strings.Split(b.String(), "\n") {
		if strings.HasPrefix(line, "data: ") {
			var c chunkT
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &c); err == nil {
				chunks = append(chunks, c)
			}
		}
	}
	var sawStart, sawArgs1, sawArgs2, sawFinish bool
	for _, c := range chunks {
		for _, tc := range c.Choices[0].Delta.ToolCalls {
			if tc.ID == "tu_1" && tc.Function.Name == "get_weather" {
				sawStart = true
			}
			if tc.Function.Arguments == `{"a":` {
				sawArgs1 = true
			}
			if tc.Function.Arguments == `1}` {
				sawArgs2 = true
			}
		}
		if c.Choices[0].FinishReason != nil && *c.Choices[0].FinishReason == "tool_calls" {
			sawFinish = true
		}
	}
	if !sawStart || !sawArgs1 || !sawArgs2 || !sawFinish {
		t.Fatalf("流缺组件 start=%v args1=%v args2=%v finish=%v\n%s", sawStart, sawArgs1, sawArgs2, sawFinish, b.String())
	}
	if !strings.Contains(b.String(), `"prompt_tokens":9`) || !strings.Contains(b.String(), `"completion_tokens":5`) {
		t.Fatalf("usage 缺失:\n%s", b.String())
	}
}

// 流式：openai 上游 tool_calls 增量 → anthropic 客户端 tool_use 块
func TestOpenAIToAnthropicStreamTools(t *testing.T) {
	var b bytes.Buffer
	w := NewSSEWriter(&b, true) // anthropic 客户端
	conv := &OpenAIChunkToAnthropic{}
	chunks := []string{
		`{"id":"c1","model":"glm","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
		`{"id":"c1","model":"glm","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}`,
		`{"id":"c1","model":"glm","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":\"北京\"}"}}]}}]}`,
		`{"id":"c1","model":"glm","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}`,
	}
	for _, c := range chunks {
		var ch OpenAIChunk
		if err := json.Unmarshal([]byte(c), &ch); err != nil {
			t.Fatal(err)
		}
		if err := conv.Convert(&ch, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := conv.Flush(w); err != nil {
		t.Fatal(err)
	}
	s := b.String()
	for _, want := range []string{
		`event: content_block_start`,
		`event: content_block_stop`,
		`"stop_reason":"tool_use"`,
		`event: message_stop`,
		`"type":"input_json_delta"`,
		`北京`,
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("流缺 %s:\n%s", want, s)
		}
	}
	if !strings.Contains(s, `"type":"tool_use"`) || !strings.Contains(s, `"id":"call_1"`) ||
		!strings.Contains(s, `"name":"get_weather"`) {
		t.Fatalf("content_block_start 缺 tool_use 结构:\n%s", s)
	}
	// 同一 openai index 的续传片段必须落在同一个 anthropic 块：恰好 1 个 tool_use 块
	if n := strings.Count(s, `"type":"tool_use"`); n != 1 {
		t.Fatalf("tool_use 块数 = %d（应 1，index 续传被拆成新块）:\n%s", n, s)
	}
}

// splitSSETestLine 拆 "event: X\ndata: {...}" 测试行。
func splitSSETestLine(line string) (string, map[string]any) {
	var name string
	var data string
	for _, part := range strings.Split(line, "\n") {
		if strings.HasPrefix(part, "event: ") {
			name = strings.TrimPrefix(part, "event: ")
		} else if strings.HasPrefix(part, "data: ") {
			data = strings.TrimPrefix(part, "data: ")
		}
	}
	var m map[string]any
	_ = json.Unmarshal([]byte(data), &m)
	return name, m
}

// TestCacheUsageConversion 缓存 token 在两协议间按各自语义映射：
// anthropic 的 cache_read/creation 独立于 input；openai 的 prompt 含 cached。
func TestCacheUsageConversion(t *testing.T) {
	// anthropic → openai：prompt = input + cache_read + cache_creation
	ant := `{"id":"m1","type":"message","role":"assistant","model":"opus","content":[{"type":"text","text":"ok"}],
		"stop_reason":"end_turn",
		"usage":{"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":500,"cache_creation_input_tokens":300}}`
	cv, err := AnthropicRespToConv([]byte(ant))
	if err != nil {
		t.Fatal(err)
	}
	if cv.Input != 100 || cv.CacheRead != 500 || cv.CacheCreation != 300 {
		t.Fatalf("anthropic→conv 拆分错误: %+v", cv)
	}
	ob, err := ConvToOpenAIResp(cv)
	if err != nil {
		t.Fatal(err)
	}
	var or OpenAIChatResponse
	if err := json.Unmarshal(ob, &or); err != nil {
		t.Fatal(err)
	}
	if or.Usage.PromptTokens != 900 || or.Usage.PromptDetails.CachedTokens != 500 || or.Usage.TotalTokens != 920 {
		t.Fatalf("conv→openai usage 错误: %+v", or.Usage)
	}
	// openai → anthropic：cached 从 prompt 中拆出
	oa := `{"id":"c1","object":"chat.completion","model":"glm","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],
		"usage":{"prompt_tokens":700,"completion_tokens":15,"total_tokens":715,"prompt_tokens_details":{"cached_tokens":400}}}`
	cv2, err := OpenAIRespToConv([]byte(oa))
	if err != nil {
		t.Fatal(err)
	}
	if cv2.Input != 300 || cv2.CacheRead != 400 {
		t.Fatalf("openai→conv 拆分错误: %+v", cv2)
	}
	ab, err := ConvToAnthropicResp(cv2)
	if err != nil {
		t.Fatal(err)
	}
	var ar AnthropicResponse
	if err := json.Unmarshal(ab, &ar); err != nil {
		t.Fatal(err)
	}
	if ar.Usage.InputTokens != 300 || ar.Usage.CacheReadInputTokens != 400 || ar.Usage.CacheCreationInputTokens != 0 {
		t.Fatalf("conv→anthropic usage 错误: %+v", ar.Usage)
	}
}
