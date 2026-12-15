package wire

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestResponsesToConvStringInput(t *testing.T) {
	body := `{
		"model":"deepseek-v4.1-flash",
		"instructions":"You are Codex.",
		"input":"只回复两个字：可用",
		"max_output_tokens":512,
		"temperature":0.2,
		"tool_choice":"auto",
		"parallel_tool_calls":true,
		"reasoning":{"effort":"low"},
		"store":false,
		"include":[],
		"prompt_cache_key":"sess-1"
	}`
	conv, err := ResponsesToConv([]byte(body))
	if err != nil {
		t.Fatalf("ResponsesToConv: %v", err)
	}
	if conv.Model != "deepseek-v4.1-flash" || conv.System != "You are Codex." {
		t.Fatalf("unexpected conv: %+v", conv)
	}
	if len(conv.Messages) != 1 || conv.Messages[0].Role != "user" || conv.Messages[0].Text != "只回复两个字：可用" {
		t.Fatalf("unexpected messages: %+v", conv.Messages)
	}
	if conv.MaxTokens != 512 || conv.ToolChoice != "auto" || conv.ParallelToolCalls == nil || !*conv.ParallelToolCalls {
		t.Fatalf("unexpected request fields: %+v", conv)
	}
	if conv.ReasoningEffort != "low" || conv.Stream {
		t.Fatalf("reasoning/stream mismatch: %+v", conv)
	}
}

func TestResponsesToConvToolRoundTrip(t *testing.T) {
	body := `{
		"model":"m1",
		"input":[
			{"type":"message","role":"developer","content":[{"type":"input_text","text":"dev rules"}]},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"weather?"}]},
			{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checking"}]},
			{"type":"function_call","call_id":"call_1","name":"get_weather","arguments":"{\"city\":\"SF\"}"},
			{"type":"function_call_output","call_id":"call_1","output":"sunny"},
			{"type":"reasoning","summary":[]}
		],
		"tools":[
			{"type":"function","name":"get_weather","description":"weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}},
			{"type":"local_shell"}
		],
		"tool_choice":{"type":"function","name":"get_weather"},
		"text":{"format":{"type":"json_schema","name":"out","schema":{"type":"object"},"strict":true}}
	}`
	conv, err := ResponsesToConv([]byte(body))
	if err != nil {
		t.Fatalf("ResponsesToConv: %v", err)
	}
	if conv.System != "dev rules" {
		t.Fatalf("system=%q", conv.System)
	}
	if len(conv.Messages) != 3 {
		t.Fatalf("messages=%+v", conv.Messages)
	}
	if conv.Messages[1].Role != "assistant" || len(conv.Messages[1].ToolCalls) != 1 {
		t.Fatalf("function_call not attached to assistant: %+v", conv.Messages[1])
	}
	call := conv.Messages[1].ToolCalls[0]
	if call.ID != "call_1" || call.Name != "get_weather" || string(call.Args) != `{"city":"SF"}` {
		t.Fatalf("unexpected tool call: %+v", call)
	}
	if conv.Messages[2].Role != "user" || len(conv.Messages[2].ToolResults) != 1 ||
		conv.Messages[2].ToolResults[0].CallID != "call_1" || conv.Messages[2].ToolResults[0].Content != "sunny" {
		t.Fatalf("function_call_output not mapped: %+v", conv.Messages[2])
	}
	if len(conv.Tools) != 1 || conv.Tools[0].Name != "get_weather" {
		t.Fatalf("flat tools not converted: %+v", conv.Tools)
	}
	if conv.ToolChoice != "tool:get_weather" {
		t.Fatalf("tool_choice=%q", conv.ToolChoice)
	}
	if !strings.Contains(string(conv.ResponseFormat), `"json_schema"`) ||
		!strings.Contains(string(conv.ResponseFormat), `"strict":true`) {
		t.Fatalf("response_format=%s", conv.ResponseFormat)
	}

	// 上游 chat 请求应保持 assistant.tool_calls + role=tool 形态。
	out, err := ConvToOpenAI(conv)
	if err != nil {
		t.Fatal(err)
	}
	var chat OpenAIChatRequest
	if err := json.Unmarshal(out, &chat); err != nil {
		t.Fatal(err)
	}
	if len(chat.Messages) != 4 { // system + user + assistant(tool_calls) + tool
		t.Fatalf("unexpected chat messages: %s", out)
	}
}

func TestResponsesToConvRejectsUnsupported(t *testing.T) {
	cases := []struct {
		name  string
		body  string
		param string
		code  string
	}{
		{"image", `{"model":"m","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"},{"type":"input_image","image_url":"x"}]}]}`, "input[0].content[1]", "invalid_request_error"},
		{"file", `{"model":"m","input":[{"type":"message","role":"user","content":[{"type":"input_file","file_id":"f"}]}]}`, "input[0].content[0]", "invalid_request_error"},
		{"previous", `{"model":"m","input":"hi","previous_response_id":"resp_1"}`, "previous_response_id", "unsupported_parameter"},
		{"background", `{"model":"m","input":"hi","background":true}`, "background", "unsupported_parameter"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ResponsesToConv([]byte(tc.body))
			re, ok := err.(*ResponsesError)
			if !ok {
				t.Fatalf("want ResponsesError, got %T: %v", err, err)
			}
			if re.Status != 400 || re.Param != tc.param || re.Code != tc.code {
				t.Fatalf("unexpected error: %+v", re)
			}
		})
	}
}

func TestConvToResponsesNonStream(t *testing.T) {
	out, err := ConvToResponses(&ConvResponse{
		Model:     "m1",
		Text:      "hello",
		Reason:    "tool_calls",
		Input:     10,
		Output:    5,
		CacheRead: 3,
		ToolCalls: []ConvToolCall{{ID: "call_1", Name: "f", Args: json.RawMessage(`{"a":1}`)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var resp struct {
		Object string           `json:"object"`
		Status string           `json:"status"`
		Output []map[string]any `json:"output"`
		Usage  struct {
			Input       int `json:"input_tokens"`
			Output      int `json:"output_tokens"`
			Total       int `json:"total_tokens"`
			InputDetail struct {
				Cached int `json:"cached_tokens"`
			} `json:"input_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Object != "response" || resp.Status != "completed" {
		t.Fatalf("unexpected response: %s", out)
	}
	if len(resp.Output) != 2 || resp.Output[0]["type"] != "message" || resp.Output[1]["type"] != "function_call" {
		t.Fatalf("unexpected output: %s", out)
	}
	if resp.Output[1]["call_id"] != "call_1" || resp.Output[1]["arguments"] != `{"a":1}` {
		t.Fatalf("unexpected function_call: %v", resp.Output[1])
	}
	if resp.Usage.Input != 13 || resp.Usage.Output != 5 || resp.Usage.Total != 18 || resp.Usage.InputDetail.Cached != 3 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
}

// collectResponseEvents 解析 Responses SSE 输出为 (event name, data) 列表。
func collectResponseEvents(t *testing.T, raw string) ([]string, []map[string]any) {
	t.Helper()
	var names []string
	var datas []map[string]any
	for _, frame := range strings.Split(strings.TrimSpace(raw), "\n\n") {
		if strings.TrimSpace(frame) == "" {
			continue
		}
		var name string
		var data string
		for _, line := range strings.Split(frame, "\n") {
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				data = strings.TrimPrefix(line, "data: ")
			}
		}
		if name == "" || data == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(data), &m); err != nil {
			t.Fatalf("bad event data %q: %v", data, err)
		}
		if m["type"] != name {
			t.Fatalf("data.type %v != event %s", m["type"], name)
		}
		names = append(names, name)
		datas = append(datas, m)
	}
	return names, datas
}

func TestResponsesSSEEventSequence(t *testing.T) {
	var buf bytes.Buffer
	flushes := 0
	w := NewResponsesSSEWriter(&buf, "m1", func() { flushes++ })
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	if err := w.TextDelta("hello"); err != nil {
		t.Fatal(err)
	}
	if err := w.TextDelta(" world"); err != nil {
		t.Fatal(err)
	}
	// name 先到、arguments 后到：added 必须延迟到 name 完整后才发送。
	if err := w.ToolCallDelta(0, "call_1", "get_weather", ""); err != nil {
		t.Fatal(err)
	}
	if err := w.ToolCallDelta(0, "", "", `{"city":`); err != nil {
		t.Fatal(err)
	}
	if err := w.ToolCallDelta(0, "", "", `"SF"}`); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(ResponsesUsage{Input: 10, Output: 5, CacheRead: 2}); err != nil {
		t.Fatal(err)
	}

	names, datas := collectResponseEvents(t, buf.String())
	wantPrefix := []string{
		"response.created",
		"response.in_progress",
		"response.output_item.added",
		"response.content_part.added",
		"response.output_text.delta",
		"response.output_text.delta",
		"response.output_text.done",
		"response.content_part.done",
		"response.output_item.done",
	}
	if len(names) < len(wantPrefix) {
		t.Fatalf("too few events: %v", names)
	}
	for i, want := range wantPrefix {
		if names[i] != want {
			t.Fatalf("event[%d]=%s want %s\nall=%v", i, names[i], want, names)
		}
	}
	wantTail := []string{
		"response.output_item.added",             // function_call
		"response.function_call_arguments.delta", // {"city":
		"response.function_call_arguments.delta", // "SF"}
		"response.function_call_arguments.done",
		"response.output_item.done",
		"response.completed",
	}
	tail := names[len(names)-len(wantTail):]
	for i, want := range wantTail {
		if tail[i] != want {
			t.Fatalf("tail[%d]=%s want %s\nall=%v", i, tail[i], want, names)
		}
	}
	// sequence_number 必须从 0 连续递增，done 早于 completed。
	for i, d := range datas {
		if int(d["sequence_number"].(float64)) != i {
			t.Fatalf("sequence_number[%d]=%v", i, d["sequence_number"])
		}
	}
	completed := datas[len(datas)-1]
	resp := completed["response"].(map[string]any)
	if resp["status"] != "completed" {
		t.Fatalf("completed status=%v", resp["status"])
	}
	output := resp["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("completed output len=%d: %s", len(output), buf.String())
	}
	msg := output[0].(map[string]any)
	if msg["type"] != "message" || msg["status"] != "completed" {
		t.Fatalf("message item=%v", msg)
	}
	fc := output[1].(map[string]any)
	if fc["type"] != "function_call" || fc["call_id"] != "call_1" || fc["arguments"] != `{"city":"SF"}` {
		t.Fatalf("function_call item=%v", fc)
	}
	usage := resp["usage"].(map[string]any)
	if int(usage["input_tokens"].(float64)) != 10 || int(usage["output_tokens"].(float64)) != 5 {
		t.Fatalf("usage=%v", usage)
	}
	if flushes < len(names) {
		t.Fatalf("expected flush per event, got %d for %d events", flushes, len(names))
	}

	// 幂等：Finish/Fail 之后不再产生事件。
	before := buf.Len()
	if err := w.Fail("boom", "x"); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != before {
		t.Fatalf("event emitted after finish: %q", buf.String()[before:])
	}
}

func TestResponsesSSEFailOnce(t *testing.T) {
	var buf bytes.Buffer
	w := NewResponsesSSEWriter(&buf, "m1", nil)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	if err := w.Fail("stream_error", "upstream interrupted"); err != nil {
		t.Fatal(err)
	}
	if err := w.Fail("stream_error", "again"); err != nil {
		t.Fatal(err)
	}
	names, datas := collectResponseEvents(t, buf.String())
	if names[len(names)-1] != "response.failed" {
		t.Fatalf("last event=%v", names)
	}
	count := 0
	for _, n := range names {
		if n == "response.failed" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("failed event count=%d", count)
	}
	resp := datas[len(datas)-1]["response"].(map[string]any)
	if resp["status"] != "failed" {
		t.Fatalf("failed status=%v", resp["status"])
	}
}

func TestResponsesStreamConverterOpenAI(t *testing.T) {
	var buf bytes.Buffer
	w := NewResponsesSSEWriter(&buf, "m1", nil)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	conv := NewResponsesStreamConverter(w)
	chunks := []string{
		`{"id":"c1","object":"chat.completion.chunk","model":"m1","choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":null}]}`,
		`{"id":"c1","object":"chat.completion.chunk","model":"m1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"run","arguments":""}}]},"finish_reason":null}]}`,
		`{"id":"c1","object":"chat.completion.chunk","model":"m1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":"tool_calls"}]}`,
	}
	for _, c := range chunks {
		var chunk OpenAIChunk
		if err := json.Unmarshal([]byte(c), &chunk); err != nil {
			t.Fatal(err)
		}
		if err := conv.OpenAIChunk(&chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(ResponsesUsage{Input: 1, Output: 2}); err != nil {
		t.Fatal(err)
	}
	names, _ := collectResponseEvents(t, buf.String())
	if names[len(names)-1] != "response.completed" {
		t.Fatalf("last=%s", names[len(names)-1])
	}
	if !strings.Contains(buf.String(), `"name":"run"`) || !strings.Contains(buf.String(), `\"cmd\":\"ls\"`) {
		t.Fatalf("tool call not converted:\n%s", buf.String())
	}
}

func TestResponsesStreamConverterAnthropic(t *testing.T) {
	var buf bytes.Buffer
	w := NewResponsesSSEWriter(&buf, "m1", nil)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	conv := NewResponsesStreamConverter(w)
	events := []struct {
		name string
		data string
	}{
		{"content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`},
		{"content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`},
		{"content_block_stop", `{"type":"content_block_stop","index":0}`},
		{"content_block_start", `{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_1","name":"run","input":{}}}`},
		{"content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"cmd\":\"ls\"}"}}`},
		{"content_block_stop", `{"type":"content_block_stop","index":1}`},
	}
	for _, e := range events {
		var data map[string]any
		if err := json.Unmarshal([]byte(e.data), &data); err != nil {
			t.Fatal(err)
		}
		if err := conv.AnthropicEvent(e.name, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(ResponsesUsage{Input: 3, Output: 4}); err != nil {
		t.Fatal(err)
	}
	names, datas := collectResponseEvents(t, buf.String())
	if names[len(names)-1] != "response.completed" {
		t.Fatalf("last=%s", names[len(names)-1])
	}
	output := datas[len(datas)-1]["response"].(map[string]any)["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("output len=%d: %s", len(output), buf.String())
	}
	fc := output[1].(map[string]any)
	if fc["call_id"] != "toolu_1" || fc["name"] != "run" || fc["arguments"] != `{"cmd":"ls"}` {
		t.Fatalf("unexpected tool item: %v", fc)
	}
}

func TestResponsesAnthropicToolInitialInputFallback(t *testing.T) {
	var buf bytes.Buffer
	w := NewResponsesSSEWriter(&buf, "m1", nil)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	conv := NewResponsesStreamConverter(w)
	var start map[string]any
	if err := json.Unmarshal([]byte(`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_2","name":"run","input":{"cmd":"pwd"}}}`), &start); err != nil {
		t.Fatal(err)
	}
	if err := conv.AnthropicEvent("content_block_start", start); err != nil {
		t.Fatal(err)
	}
	var stop map[string]any
	if err := json.Unmarshal([]byte(`{"type":"content_block_stop","index":0}`), &stop); err != nil {
		t.Fatal(err)
	}
	if err := conv.AnthropicEvent("content_block_stop", stop); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(ResponsesUsage{Input: 1, Output: 1}); err != nil {
		t.Fatal(err)
	}
	_, datas := collectResponseEvents(t, buf.String())
	output := datas[len(datas)-1]["response"].(map[string]any)["output"].([]any)
	fc := output[0].(map[string]any)
	if fc["arguments"] != `{"cmd":"pwd"}` {
		t.Fatalf("initial input fallback failed: %v", fc)
	}
}
