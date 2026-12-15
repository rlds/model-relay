package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// TestE2EToolCallsCrossProtocol 复现"OpenAI 客户端 + opus（anthropic 上游）"
// 场景：tools 定义、assistant tool_calls 历史与 tool 结果都要正确转换为
// anthropic tool_use/tool_result；上游的 tool_use 响应（流式与非流式）转回
// OpenAI tool_calls。
func TestE2EToolCallsCrossProtocol(t *testing.T) {
	// anthropic mock 上游：第 1 次请求（无 tool_result）返回 tool_use；
	// 第 2 次（带 tool_result）返回最终文本。
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
			Tools []struct {
				Name        string          `json:"name"`
				InputSchema json.RawMessage `json:"input_schema"`
			} `json:"tools"`
			ToolChoice json.RawMessage `json:"tool_choice"`
			Stream     bool            `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		hasResult := false
		for _, m := range body.Messages {
			if strings.Contains(string(m.Content), "tool_result") {
				hasResult = true
			}
		}
		// 校验转换：tools 带 input_schema、assistant 带 tool_use 块、tool_choice
		if len(body.Tools) != 1 || body.Tools[0].Name != "get_weather" || body.Tools[0].InputSchema == nil {
			t.Errorf("upstream tools 未正确转换: %v", body.Tools)
		}
		if len(body.ToolChoice) == 0 || !strings.Contains(string(body.ToolChoice), "auto") {
			t.Errorf("tool_choice 未正确转换: %s", body.ToolChoice)
		}
		if hasResult {
			// 第二轮：倒数第二条应为 assistant(tool_use)，最后是 user(tool_result)
			n := len(body.Messages)
			if n < 3 {
				t.Errorf("第二轮消息数 = %d: %v", n, body.Messages)
			} else {
				if !strings.Contains(string(body.Messages[n-2].Content), "tool_use") {
					t.Errorf("assistant tool_use 块缺失: %s", body.Messages)
				}
				if !strings.Contains(string(body.Messages[n-1].Content), "tool_result") {
					t.Errorf("tool_result 块缺失: %s", body.Messages)
				}
			}
		}

		w.Header().Set("Content-Type", "application/json")
		if !body.Stream {
			// 非流式：tool_use 或最终文本
			if !hasResult {
				fmt.Fprintf(w, `{"id":"msg_t","type":"message","role":"assistant","model":"opus",
					"content":[{"type":"tool_use","id":"tu_1","name":"get_weather","input":{"city":"北京"}}],
					"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":5}}`)
			} else {
				fmt.Fprintf(w, `{"id":"msg_f","type":"message","role":"assistant","model":"opus",
					"content":[{"type":"text","text":"北京晴，25度"}],
					"stop_reason":"end_turn","usage":{"input_tokens":20,"output_tokens":8}}`)
			}
			return
		}
		// 流式
		w.Header().Set("Content-Type", "text/event-stream")
		fl, _ := w.(http.Flusher)
		wr := func(s string) { io.WriteString(w, s); fl.Flush() }
		if !hasResult {
			wr("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"opus\",\"usage\":{\"input_tokens\":10}}}\n\n")
			wr("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_2\",\"name\":\"get_weather\",\"input\":{}}}\n\n")
			wr("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\": \\\"北京\\\"}\"}}\n\n")
			wr("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n")
			wr("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":6}}\n\n")
			wr("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		} else {
			wr("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m2\",\"model\":\"opus\",\"usage\":{\"input_tokens\":22}}}\n\n")
			wr("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n")
			wr("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"北京晴 25度\"}}\n\n")
			wr("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n")
			wr("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\n")
			wr("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		}
	}))
	defer up.Close()

	f := newFixture(t, 0, &atomic.Int64{})
	f.doAdmin(t, "POST", "/admin/channels", map[string]any{
		"name": "tool-chan", "provider": "anthropic", "model_name": "opus",
		"endpoint": up.URL, "api_key": "sk-ant", "priority": 10,
	}).Body.Close()

	// ---- 第 1 轮（非流式）：client 带 tools 问天气，期望收到 tool_calls ----
	reqBody := `{
		"model":"opus","stream":false,
		"tools":[{"type":"function","function":{"name":"get_weather","description":"查天气","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}],
		"tool_choice":"auto",
		"messages":[{"role":"user","content":"北京天气"}]}`
	req, _ := http.NewRequest("POST", f.ts.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+f.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	s := string(b)
	for _, want := range []string{`"finish_reason":"tool_calls"`, `"id":"tu_1"`, `"name":"get_weather"`, `arguments":"{\"city\":\"北京\"}"`} {
		if !strings.Contains(s, want) {
			t.Fatalf("第1轮响应缺 %s: %s", want, s)
		}
	}

	// ---- 第 2 轮（流式）：带 tool_calls 历史 + tool 结果，期望最终文本流 ----
	reqBody2 := `{
		"model":"opus","stream":true,
		"tools":[{"type":"function","function":{"name":"get_weather","description":"查天气","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}],
		"tool_choice":"auto",
		"messages":[
			{"role":"user","content":"北京天气"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"tu_2","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"北京\"}"}}]},
			{"role":"tool","tool_call_id":"tu_2","content":"晴 25度"}
		]}`
	req2, _ := http.NewRequest("POST", f.ts.URL+"/v1/chat/completions", strings.NewReader(reqBody2))
	req2.Header.Set("Authorization", "Bearer "+f.token)
	req2.Header.Set("Content-Type", "application/json")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var sawText, sawDone bool
	sc := bufio.NewScanner(resp2.Body)
	for sc.Scan() {
		line := sc.Text()
		if strings.Contains(line, "北京晴 25度") {
			sawText = true
		}
		if strings.HasPrefix(line, "data: [DONE]") {
			sawDone = true
		}
	}
	if !sawText || !sawDone {
		t.Fatalf("第2轮流不完整 text=%v done=%v", sawText, sawDone)
	}
	// 记录里应存下实际上游请求（含转换后的 anthropic 工具载荷）
	lg := f.logDetail(t, f.latestLogID(t))
	if !strings.Contains(lg.UpstreamRequestBody, `"tool_result"`) {
		t.Fatalf("日志上游请求缺 tool_result: %.300s", lg.UpstreamRequestBody)
	}
	if !strings.Contains(lg.ResponseBody, "北京晴 25度") {
		t.Fatalf("日志客户端响应不完整: %.300s", lg.ResponseBody)
	}
}
