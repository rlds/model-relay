package wire

// Responses 流式事件编码器（SSE）。
//
// 输出序列见任务书 §4.5：response.created → in_progress → output_item /
// content_part / delta / done → response.completed；失败只发一次
// response.failed。每个事件独立 flush，不攒批。

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// responsesTextState 是一段 assistant 文本消息的状态。
type responsesTextState struct {
	itemID      string
	outputIndex int
	text        strings.Builder
}

// responsesToolState 是一次 function_call 输出项的状态。
type responsesToolState struct {
	itemID      string
	callID      string
	name        strings.Builder
	args        strings.Builder
	initialArgs string // 上游在 tool_use 起始块直接给出完整 input（无增量时兜底）
	argsEmitted bool   // 已向客户端发过 arguments.delta
	outputIndex int
	started     bool
	done        bool
}

// ResponsesSSEWriter 把增量内容编码为 Responses SSE 事件。
type ResponsesSSEWriter struct {
	w          io.Writer
	flush      func()
	model      string
	responseID string
	createdAt  int64
	seq        int
	nextIndex  int
	text       *responsesTextState
	tools      map[int]*responsesToolState
	completed  map[int]any // output_index → 已完成的 item
	finished   bool
}

// NewResponsesSSEWriter 创建 Responses 事件写入器。flush 可为 nil。
func NewResponsesSSEWriter(w io.Writer, model string, flush func()) *ResponsesSSEWriter {
	if strings.TrimSpace(model) == "" {
		model = "unknown"
	}
	return &ResponsesSSEWriter{
		w:          w,
		flush:      flush,
		model:      model,
		responseID: NewResponseID(),
		createdAt:  time.Now().Unix(),
		tools:      map[int]*responsesToolState{},
		completed:  map[int]any{},
	}
}

// Start 发送 response.created 与 response.in_progress。
func (r *ResponsesSSEWriter) Start() error {
	if err := r.event("response.created", map[string]any{
		"response": r.responseSnapshot("queued", nil),
	}); err != nil {
		return err
	}
	return r.event("response.in_progress", map[string]any{
		"response": r.responseSnapshot("in_progress", nil),
	})
}

// TextDelta 追加文本增量；首段文本会自动打开 message item 与 content part。
func (r *ResponsesSSEWriter) TextDelta(text string) error {
	if r.finished || text == "" {
		return nil
	}
	if r.text == nil {
		idx := r.nextIndex
		r.nextIndex++
		r.text = &responsesTextState{itemID: NewMessageID(), outputIndex: idx}
		if err := r.event("response.output_item.added", map[string]any{
			"output_index": idx,
			"item": map[string]any{
				"id": r.text.itemID, "type": "message", "role": "assistant",
				"content": []any{}, "status": "in_progress",
			},
		}); err != nil {
			return err
		}
		if err := r.event("response.content_part.added", map[string]any{
			"item_id": r.text.itemID, "output_index": idx, "content_index": 0,
			"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
		}); err != nil {
			return err
		}
	}
	r.text.text.WriteString(text)
	return r.event("response.output_text.delta", map[string]any{
		"item_id": r.text.itemID, "output_index": r.text.outputIndex,
		"content_index": 0, "delta": text,
	})
}

// closeText 结束当前文本段：output_text.done → content_part.done →
// output_item.done，并把完整 item 记入 completed。
func (r *ResponsesSSEWriter) closeText() error {
	if r.text == nil {
		return nil
	}
	t := r.text
	r.text = nil
	text := t.text.String()
	part := map[string]any{"type": "output_text", "text": text, "annotations": []any{}}
	if err := r.event("response.output_text.done", map[string]any{
		"item_id": t.itemID, "output_index": t.outputIndex, "content_index": 0, "text": text,
	}); err != nil {
		return err
	}
	if err := r.event("response.content_part.done", map[string]any{
		"item_id": t.itemID, "output_index": t.outputIndex, "content_index": 0, "part": part,
	}); err != nil {
		return err
	}
	item := map[string]any{
		"id": t.itemID, "type": "message", "role": "assistant",
		"content": []any{part}, "status": "completed",
	}
	if err := r.event("response.output_item.done", map[string]any{
		"output_index": t.outputIndex, "item": item,
	}); err != nil {
		return err
	}
	r.completed[t.outputIndex] = item
	return nil
}

// StartTool 显式开始一个 function_call 输出项（Anthropic tool_use 已知
// 完整 id/name，可立即发送 added）。
func (r *ResponsesSSEWriter) StartTool(index int, id, name string) error {
	if r.finished {
		return nil
	}
	st, created := r.tool(index)
	if st == nil {
		return nil
	}
	if created {
		// 工具调用开始意味着文本段结束：先发完文本 done，再开新 item。
		if err := r.closeText(); err != nil {
			return err
		}
		if err := r.closeToolsBefore(index); err != nil {
			return err
		}
	}
	if id != "" {
		st.callID = id
	}
	if name != "" && st.name.Len() == 0 {
		st.name.WriteString(name)
	}
	return r.startTool(st)
}

// ToolCallDelta 处理 OpenAI tool_calls 增量。name 可能分片：在收到首个
// arguments 片段（name 必然完整）或流结束时才发送 output_item.added。
func (r *ResponsesSSEWriter) ToolCallDelta(index int, id, nameFrag, argsFrag string) error {
	if r.finished {
		return nil
	}
	st, created := r.tool(index)
	if st == nil {
		return nil
	}
	if created {
		// 工具调用开始意味着文本段结束。
		if err := r.closeText(); err != nil {
			return err
		}
		if err := r.closeToolsBefore(index); err != nil {
			return err
		}
	}
	if id != "" && st.callID == "" {
		st.callID = id
	}
	if nameFrag != "" {
		st.name.WriteString(nameFrag)
	}
	if !st.started && st.name.Len() > 0 && argsFrag != "" {
		if err := r.startTool(st); err != nil {
			return err
		}
	}
	if !st.started {
		if argsFrag != "" {
			st.args.WriteString(argsFrag)
		}
		return nil
	}
	if argsFrag == "" {
		return nil
	}
	st.args.WriteString(argsFrag)
	st.argsEmitted = true
	return r.event("response.function_call_arguments.delta", map[string]any{
		"item_id": st.itemID, "output_index": st.outputIndex, "delta": argsFrag,
	})
}

// ToolInitialArgs 记录上游在 tool_use 起始块直接给出的完整参数；
// 若后续没有任何 input_json_delta，endTool 用它兜底。
func (r *ResponsesSSEWriter) ToolInitialArgs(index int, args string) {
	if r.finished || args == "" || args == "{}" || args == "null" {
		return
	}
	if st := r.tools[index]; st != nil && !st.done {
		st.initialArgs = args
	}
}

// ToolArgumentsDelta 处理 Anthropic input_json_delta 增量。
func (r *ResponsesSSEWriter) ToolArgumentsDelta(index int, args string) error {
	if r.finished {
		return nil
	}
	st := r.tools[index]
	if st == nil || st.done {
		return nil
	}
	if !st.started {
		if err := r.startTool(st); err != nil {
			return err
		}
	}
	if args == "" {
		return nil
	}
	st.args.WriteString(args)
	st.argsEmitted = true
	return r.event("response.function_call_arguments.delta", map[string]any{
		"item_id": st.itemID, "output_index": st.outputIndex, "delta": args,
	})
}

// EndTool 结束一个 function_call 输出项（Anthropic content_block_stop）。
func (r *ResponsesSSEWriter) EndTool(index int) error {
	st := r.tools[index]
	if st == nil || st.done {
		return nil
	}
	return r.endTool(st)
}

// startTool 发送 output_item.added（含已缓存的参数增量）。
func (r *ResponsesSSEWriter) startTool(st *responsesToolState) error {
	if st.started || st.done {
		return nil
	}
	if err := r.closeText(); err != nil {
		return err
	}
	st.started = true
	st.outputIndex = r.nextIndex
	r.nextIndex++
	st.itemID = NewFunctionCallID()
	if st.callID == "" {
		st.callID = NewCallID()
	}
	if err := r.event("response.output_item.added", map[string]any{
		"output_index": st.outputIndex,
		"item": map[string]any{
			"id": st.itemID, "type": "function_call", "call_id": st.callID,
			"name": st.name.String(), "arguments": "", "status": "in_progress",
		},
	}); err != nil {
		return err
	}
	if st.args.Len() > 0 {
		st.argsEmitted = true
		return r.event("response.function_call_arguments.delta", map[string]any{
			"item_id": st.itemID, "output_index": st.outputIndex, "delta": st.args.String(),
		})
	}
	return nil
}

// endTool 发送 arguments.done + output_item.done。
func (r *ResponsesSSEWriter) endTool(st *responsesToolState) error {
	if st.done {
		return nil
	}
	if !st.started {
		if err := r.startTool(st); err != nil {
			return err
		}
	}
	args := st.args.String()
	if args == "" && st.initialArgs != "" {
		args = st.initialArgs
	}
	if args == "" {
		args = "{}"
	}
	if !st.argsEmitted {
		st.argsEmitted = true
		if err := r.event("response.function_call_arguments.delta", map[string]any{
			"item_id": st.itemID, "output_index": st.outputIndex, "delta": args,
		}); err != nil {
			return err
		}
	}
	if err := r.event("response.function_call_arguments.done", map[string]any{
		"item_id": st.itemID, "output_index": st.outputIndex, "arguments": args,
	}); err != nil {
		return err
	}
	item := map[string]any{
		"id": st.itemID, "type": "function_call", "call_id": st.callID,
		"name": st.name.String(), "arguments": args, "status": "completed",
	}
	if err := r.event("response.output_item.done", map[string]any{
		"output_index": st.outputIndex, "item": item,
	}); err != nil {
		return err
	}
	st.done = true
	r.completed[st.outputIndex] = item
	return nil
}

// closeToolsBefore 关闭所有 index 小于当前值的工具项（上游进入下一项）。
func (r *ResponsesSSEWriter) closeToolsBefore(index int) error {
	keys := make([]int, 0, len(r.tools))
	for k, st := range r.tools {
		if k < index && !st.done {
			keys = append(keys, k)
		}
	}
	sort.Ints(keys)
	for _, k := range keys {
		if err := r.endTool(r.tools[k]); err != nil {
			return err
		}
	}
	return nil
}

// closeAllTools 关闭全部未结束的工具项。
func (r *ResponsesSSEWriter) closeAllTools() error {
	keys := make([]int, 0, len(r.tools))
	for k := range r.tools {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	for _, k := range keys {
		if err := r.endTool(r.tools[k]); err != nil {
			return err
		}
	}
	return nil
}

// tool 取或创建工具状态；created 表示本次新建（需要关闭更早的项）。
func (r *ResponsesSSEWriter) tool(index int) (*responsesToolState, bool) {
	if st, ok := r.tools[index]; ok {
		return st, false
	}
	st := &responsesToolState{}
	r.tools[index] = st
	return st, true
}

// Finish 关闭所有未完成 item 后发送 response.completed。
func (r *ResponsesSSEWriter) Finish(u ResponsesUsage) error {
	if r.finished {
		return nil
	}
	if err := r.closeText(); err != nil {
		return err
	}
	if err := r.closeAllTools(); err != nil {
		return err
	}
	err := r.event("response.completed", map[string]any{
		"response": r.responseSnapshot("completed", &u),
	})
	r.finished = true
	return err
}

// Fail 发送 response.failed；幂等，之后的事件全部丢弃。
func (r *ResponsesSSEWriter) Fail(code, message string) error {
	if r.finished || r.w == nil {
		return nil
	}
	if code == "" {
		code = "upstream_error"
	}
	err := r.event("response.failed", map[string]any{
		"response": map[string]any{
			"id":         r.responseID,
			"object":     "response",
			"created_at": r.createdAt,
			"status":     "failed",
			"model":      r.model,
			"output":     []any{},
			"error":      map[string]any{"code": code, "message": message},
		},
	})
	r.finished = true
	return err
}

// responseSnapshot 构造 response 对象（created/in_progress/completed）。
func (r *ResponsesSSEWriter) responseSnapshot(status string, usage *ResponsesUsage) map[string]any {
	out := make([]any, 0, len(r.completed))
	if status == "completed" {
		out = r.completedOutputs()
	}
	resp := map[string]any{
		"id":         r.responseID,
		"object":     "response",
		"created_at": r.createdAt,
		"status":     status,
		"model":      r.model,
		"output":     out,
	}
	if usage != nil {
		resp["usage"] = responsesUsageMap(*usage)
	}
	return resp
}

// completedOutputs 按 output_index 升序返回已完成 item。
func (r *ResponsesSSEWriter) completedOutputs() []any {
	keys := make([]int, 0, len(r.completed))
	for k := range r.completed {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	out := make([]any, 0, len(keys))
	for _, k := range keys {
		out = append(out, r.completed[k])
	}
	return out
}

// event 写一个 Responses SSE 事件（event 名与 data.type 一致）并 flush。
func (r *ResponsesSSEWriter) event(name string, fields map[string]any) error {
	if r.finished {
		return nil
	}
	if fields == nil {
		fields = map[string]any{}
	}
	fields["type"] = name
	fields["sequence_number"] = r.seq
	r.seq++
	b, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(r.w, "event: %s\ndata: %s\n\n", name, b); err != nil {
		return err
	}
	if r.flush != nil {
		r.flush()
	}
	return nil
}

// ---- 上游流 → Responses 编码器 ----

// ResponsesStreamConverter 把上游 chat/messages 增量转换为 Responses 事件。
// 同一个实例只用于一条流。
type ResponsesStreamConverter struct {
	W *ResponsesSSEWriter

	// OpenAI 上游省略 tool_calls.index 时按出现顺序编号。
	toolSeq int

	// Anthropic 上游 content block index → 本端 tool index。
	blockTool map[int]int
	nextTool  int
}

// NewResponsesStreamConverter 创建上游流转换器。
func NewResponsesStreamConverter(w *ResponsesSSEWriter) *ResponsesStreamConverter {
	return &ResponsesStreamConverter{W: w, blockTool: map[int]int{}}
}

// OpenAIChunk 处理一个 chat.completion.chunk。
func (c *ResponsesStreamConverter) OpenAIChunk(ch *OpenAIChunk) error {
	if ch == nil || c.W.finished {
		return nil
	}
	for _, choice := range ch.Choices {
		if txt := choice.Delta.Content; txt != "" {
			if err := c.W.TextDelta(txt); err != nil {
				return err
			}
		}
		if len(choice.Delta.ToolCalls) > 0 {
			if err := c.openAIToolCalls(choice.Delta.ToolCalls); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *ResponsesStreamConverter) openAIToolCalls(raw json.RawMessage) error {
	var calls []struct {
		Index    *int   `json:"index"`
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	if err := json.Unmarshal(raw, &calls); err != nil {
		return nil // 跳过坏块，不杀流
	}
	for _, tc := range calls {
		var idx int
		switch {
		case tc.Index != nil:
			idx = *tc.Index
			if idx >= c.toolSeq {
				c.toolSeq = idx + 1
			}
		case tc.ID != "" || tc.Function.Name != "":
			idx = c.toolSeq
			c.toolSeq++
		default:
			idx = c.toolSeq - 1
			if idx < 0 {
				idx = 0
			}
		}
		if err := c.W.ToolCallDelta(idx, tc.ID, tc.Function.Name, tc.Function.Arguments); err != nil {
			return err
		}
	}
	return nil
}

// AnthropicEvent 处理一个 Anthropic messages SSE 事件（name + data）。
func (c *ResponsesStreamConverter) AnthropicEvent(name string, data map[string]any) error {
	if c.W.finished || data == nil {
		return nil
	}
	etype, _ := data["type"].(string)
	if etype == "" {
		etype = name
	}
	switch etype {
	case "error":
		msg := "anthropic stream error"
		if obj, ok := data["error"].(map[string]any); ok {
			if m, _ := obj["message"].(string); m != "" {
				msg = m
			}
		}
		return fmt.Errorf("%s", msg)
	case "content_block_start":
		blk, _ := data["content_block"].(map[string]any)
		if blk == nil {
			return nil
		}
		if t, _ := blk["type"].(string); t != "tool_use" {
			return nil
		}
		blockIdx := intFromAny(data["index"])
		toolIdx := c.nextTool
		c.nextTool++
		c.blockTool[blockIdx] = toolIdx
		id, _ := blk["id"].(string)
		nm, _ := blk["name"].(string)
		if err := c.W.StartTool(toolIdx, id, nm); err != nil {
			return err
		}
		// 少数上游直接在 content_block_start 给出完整 input（无增量事件）。
		if input, ok := blk["input"]; ok && input != nil {
			if b, err := json.Marshal(input); err == nil {
				c.W.ToolInitialArgs(toolIdx, string(b))
			}
		}
		return nil
	case "content_block_delta":
		delta, _ := data["delta"].(map[string]any)
		if delta == nil {
			return nil
		}
		switch t, _ := delta["type"].(string); t {
		case "text_delta":
			text, _ := delta["text"].(string)
			return c.W.TextDelta(text)
		case "input_json_delta":
			blockIdx := intFromAny(data["index"])
			toolIdx, ok := c.blockTool[blockIdx]
			if !ok {
				return nil
			}
			pj, _ := delta["partial_json"].(string)
			return c.W.ToolArgumentsDelta(toolIdx, pj)
		}
	case "content_block_stop":
		blockIdx := intFromAny(data["index"])
		toolIdx, ok := c.blockTool[blockIdx]
		if !ok {
			return nil
		}
		delete(c.blockTool, blockIdx)
		return c.W.EndTool(toolIdx)
	}
	return nil
}
