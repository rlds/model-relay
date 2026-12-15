package wire

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// ---- SSE reading ----

// SSEEvent is one server-sent event: an optional event name and a data line.
type SSEEvent struct {
	Name string // "" for plain "data:" events (OpenAI style)
	Data []byte
}

// ScanSSE reads an SSE stream and invokes fn per event. It stops cleanly on
// EOF and returns any transport error.
func ScanSSE(r io.Reader, fn func(SSEEvent) error) error {
	br := bufio.NewReaderSize(r, 64*1024)
	var (
		event string
		data  []byte
	)
	flush := func() error {
		if len(data) > 0 || event != "" {
			err := fn(SSEEvent{Name: event, Data: data})
			event, data = "", nil
			return err
		}
		return nil
	}
	for {
		line, err := br.ReadString('\n')
		trimmed := strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(trimmed, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
		case strings.HasPrefix(trimmed, "data:"):
			d := strings.TrimPrefix(trimmed, "data:")
			d = strings.TrimPrefix(d, " ") // single optional space
			if data != nil {
				data = append(data, '\n')
			}
			data = append(data, d...)
		case trimmed == "":
			if err := flush(); err != nil {
				return err
			}
		}
		if err != nil {
			if err == io.EOF {
				return flush()
			}
			return err
		}
	}
}

// ForEachRawFrame reads an SSE stream frame by frame and invokes fn with the
// raw frame bytes (verbatim, including the terminating blank line) plus a
// parsed view. Used for same-protocol passthrough with usage sniffing.
func ForEachRawFrame(r io.Reader, fn func(frame []byte, ev SSEEvent) error) error {
	br := bufio.NewReaderSize(r, 64*1024)
	var frame bytes.Buffer
	var event string
	var data []byte

	parse := func() (SSEEvent, bool) {
		if frame.Len() == 0 {
			return SSEEvent{}, false
		}
		return SSEEvent{Name: event, Data: data}, true
	}
	deliver := func() error {
		ev, ok := parse()
		if !ok {
			return nil
		}
		f := make([]byte, frame.Len())
		copy(f, frame.Bytes())
		event, data = "", nil
		frame.Reset()
		return fn(f, ev)
	}

	for {
		line, err := br.ReadBytes('\n')
		frame.Write(line)
		trimmed := strings.TrimRight(string(line), "\r\n")
		switch {
		case strings.HasPrefix(trimmed, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
		case strings.HasPrefix(trimmed, "data:"):
			d := strings.TrimPrefix(strings.TrimPrefix(trimmed, "data:"), " ")
			if data != nil {
				data = append(data, '\n')
			}
			data = append(data, d...)
		}
		if trimmed == "" { // blank line ends a frame
			if err := deliver(); err != nil {
				return err
			}
		}
		if err != nil {
			// EOF with trailing content: deliver the partial frame
			if err == io.EOF {
				return deliver()
			}
			return err
		}
	}
}

// SSEWriter emits SSE events in the client's dialect.
type SSEWriter struct {
	w         io.Writer
	anthropic bool // emit "event:" lines and Anthropic event names
}

// NewSSEWriter creates a writer for the given client protocol.
func NewSSEWriter(w io.Writer, anthropic bool) *SSEWriter {
	return &SSEWriter{w: w, anthropic: anthropic}
}

// Raw writes a pre-formatted SSE frame verbatim.
func (s *SSEWriter) Raw(frame []byte) error {
	_, err := s.w.Write(frame)
	return err
}

// Event writes one named event (anthropic dialect) or data-only (openai).
func (s *SSEWriter) Event(name string, payload any) error {
	j, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	var b bytes.Buffer
	if s.anthropic && name != "" {
		fmt.Fprintf(&b, "event: %s\n", name)
	}
	b.Write([]byte("data: "))
	b.Write(j)
	b.Write([]byte("\n\n"))
	_, err = s.w.Write(b.Bytes())
	return err
}

// Done writes the OpenAI terminator when the client speaks OpenAI.
func (s *SSEWriter) Done() error {
	if s.anthropic {
		return nil
	}
	_, err := s.w.Write([]byte("data: [DONE]\n\n"))
	return err
}

// Flush flushes the underlying writer when it supports flushing.
func (s *SSEWriter) Flush() {
	if f, ok := s.w.(httpFlusher); ok {
		f.Flush()
	}
}

type httpFlusher interface{ Flush() }

// ---- OpenAI stream → client protocol conversion state machines ----

// OpenAIChunkToAnthropic is a streaming converter emitting Anthropic events
// from OpenAI chat.completion.chunk events.
type OpenAIChunkToAnthropic struct {
	id          string
	model       string
	started     bool // message_start sent
	blockOpen   bool // text content_block_start sent
	prompt      int
	completion  int
	reason      string
	pendingStop bool // finish 已处理，等流结束后 Flush 发 message_delta+message_stop

	nextBlockIdx   int               // 下一个 anthropic content block 的 index
	toolBlockIdx   map[int]int       // 工具序号 → anthropic block index
	toolIDName     map[int][2]string // 工具序号 → [id, name]
	openToolBlocks map[int]bool      // 尚未 content_block_stop 的 anthropic block index
	toolSeq        int               // 已见到的工具调用计数（OpenAI 的 index 字段不可靠，按出现顺序计）
	textBlockIdx   int               // 文本块占用的 anthropic index（惰性开启）
}

func (c *OpenAIChunkToAnthropic) ensureToolMaps() {
	if c.toolBlockIdx == nil {
		c.toolBlockIdx = map[int]int{}
		c.toolIDName = map[int][2]string{}
		c.openToolBlocks = map[int]bool{}
	}
}

// Convert transforms one OpenAI chunk (already JSON-parsed) into 0..n
// Anthropic SSE events on w.
func (c *OpenAIChunkToAnthropic) Convert(ch *OpenAIChunk, w *SSEWriter) error {
	if ch == nil {
		return nil
	}
	if !c.started {
		c.started = true
		c.id, c.model = ch.ID, ch.Model
		if err := w.Event("message_start", map[string]any{
			"type": "message_start",
			"message": map[string]any{
				"id": c.id, "type": "message", "role": "assistant", "model": c.model,
				"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
				"usage": map[string]any{"input_tokens": 0, "output_tokens": 0},
			},
		}); err != nil {
			return err
		}
	}
	for _, choice := range ch.Choices {
		if err := c.convertToolCalls(choice.Delta.ToolCalls, w); err != nil {
			return err
		}
		if txt := choice.Delta.Content; txt != "" {
			if !c.blockOpen {
				c.blockOpen = true
				c.textBlockIdx = c.nextBlockIdx
				c.nextBlockIdx++
				if err := w.Event("content_block_start", map[string]any{
					"type": "content_block_start", "index": c.textBlockIdx,
					"content_block": map[string]any{"type": "text", "text": ""},
				}); err != nil {
					return err
				}
			}
			if err := w.Event("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": c.textBlockIdx,
				"delta": map[string]any{"type": "text_delta", "text": txt},
			}); err != nil {
				return err
			}
		}
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			c.reason = ReasonToAnthropic(ReasonFromOpenAI(*choice.FinishReason))
		}
	}
	if ch.Usage != nil {
		c.prompt, c.completion = ch.Usage.PromptTokens, ch.Usage.CompletionTokens
	}
	if c.reason != "" {
		if c.blockOpen {
			if err := w.Event("content_block_stop", map[string]any{
				"type": "content_block_stop", "index": c.textBlockIdx,
			}); err != nil {
				return err
			}
			c.blockOpen = false
		}
		// 关闭已打开的工具块（按 anthropic index 顺序）
		if len(c.openToolBlocks) > 0 {
			idxs := make([]int, 0, len(c.openToolBlocks))
			for idx := range c.openToolBlocks {
				idxs = append(idxs, idx)
			}
			sort.Ints(idxs)
			for _, idx := range idxs {
				if err := w.Event("content_block_stop", map[string]any{
					"type": "content_block_stop", "index": idx,
				}); err != nil {
					return err
				}
				delete(c.openToolBlocks, idx)
			}
		}
		// message_delta+message_stop 挂起到 Flush：usage 块常在 finish 之后
		// 才到，等流结束用最终 usage 一次性发出
		c.pendingStop = true
		return nil
	}
	return nil
}

// Flush 在上游流正常结束后调用：发送最终 message_delta 与 message_stop。
// usage 以已见最新值为准（openai 的 usage 块通常在 finish_reason 之后）。
func (c *OpenAIChunkToAnthropic) Flush(w *SSEWriter) error {
	if !c.pendingStop {
		return nil
	}
	c.pendingStop = false
	if err := w.Event("message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": c.reason, "stop_sequence": nil},
		"usage": map[string]any{"input_tokens": c.prompt, "output_tokens": c.completion},
	}); err != nil {
		return err
	}
	return w.Event("message_stop", map[string]any{"type": "message_stop"})
}

// convertToolCalls 处理一个 OpenAI chunk 里的 tool_calls 增量：首次出现的
// index 发 content_block_start(tool_use)，arguments 片段透传为
// input_json_delta。所有块在 finish_reason 时统一关闭。
func (c *OpenAIChunkToAnthropic) convertToolCalls(raw json.RawMessage, w *SSEWriter) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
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
	c.ensureToolMaps()
	for _, tc := range calls {
		// OpenAI 的 index 标识同一次调用的续传片段；省略时按出现顺序
		idx := 0
		if tc.Index != nil {
			idx = *tc.Index
		} else {
			idx = c.toolSeq
		}
		if _, seen := c.toolBlockIdx[idx]; !seen {
			c.toolBlockIdx[idx] = c.nextBlockIdx
			c.toolIDName[idx] = [2]string{tc.ID, tc.Function.Name}
			c.openToolBlocks[c.nextBlockIdx] = true
			if err := w.Event("content_block_start", map[string]any{
				"type": "content_block_start", "index": c.nextBlockIdx,
				"content_block": map[string]any{
					"type": "tool_use", "id": tc.ID, "name": tc.Function.Name, "input": map[string]any{},
				},
			}); err != nil {
				return err
			}
			c.nextBlockIdx++
			c.toolSeq++
		}
		if tc.Function.Arguments != "" {
			if err := w.Event("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": c.toolBlockIdx[idx],
				"delta": map[string]any{"type": "input_json_delta", "partial_json": tc.Function.Arguments},
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---- Anthropic stream → OpenAI chunk conversion ----

// AnthropicToOpenAIStream converts Anthropic SSE events to OpenAI chunks.
type AnthropicToOpenAIStream struct {
	id, model  string
	prompt     int
	completion int
	reason     string
	started    bool
	seenUsage  bool

	toolCount int // 已开始的 tool_use 数（= OpenAI tool_calls index）
}

// Convert transforms one Anthropic event (name + parsed data map) into 0..n
// OpenAI chunks on w. data is the parsed JSON object of the event.
func (o *AnthropicToOpenAIStream) Convert(name string, data map[string]any, w *SSEWriter) error {
	etype, _ := data["type"].(string)
	if etype == "" {
		etype = name
	}
	switch etype {
	case "message_start":
		msg, _ := data["message"].(map[string]any)
		if msg != nil {
			o.id, _ = msg["id"].(string)
			o.model, _ = msg["model"].(string)
			if u, ok := msg["usage"].(map[string]any); ok {
				o.prompt = intFromAny(u["input_tokens"])
			}
		}
		o.started = true
		return w.writeOpenAIChunk(o.id, o.model, map[string]any{"role": "assistant", "content": ""}, "", nil)
	case "content_block_start":
		blk, _ := data["content_block"].(map[string]any)
		if blk == nil {
			return nil
		}
		if t, _ := blk["type"].(string); t == "tool_use" {
			idx := o.toolCount
			o.toolCount++
			id, _ := blk["id"].(string)
			name, _ := blk["name"].(string)
			tc := map[string]any{
				"index": idx, "id": id, "type": "function",
				"function": map[string]any{"name": name, "arguments": ""},
			}
			return w.writeOpenAIChunk(o.id, o.model, map[string]any{"tool_calls": []any{tc}}, "", nil)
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
			return w.writeOpenAIChunk(o.id, o.model, map[string]any{"content": text}, "", nil)
		case "input_json_delta":
			pj, _ := delta["partial_json"].(string)
			if pj == "" {
				return nil
			}
			tc := map[string]any{
				"index":    o.toolCount - 1, // 当前（最后开始）的工具块
				"function": map[string]any{"arguments": pj},
			}
			return w.writeOpenAIChunk(o.id, o.model, map[string]any{"tool_calls": []any{tc}}, "", nil)
		}
		return nil
	case "message_delta":
		delta, _ := data["delta"].(map[string]any)
		if delta != nil {
			if sr, ok := delta["stop_reason"].(string); ok && sr != "" {
				o.reason = ReasonToOpenAI(ReasonFromAnthropic(sr))
			}
		}
		if u, ok := data["usage"].(map[string]any); ok {
			if v := intFromAny(u["input_tokens"]); v > 0 {
				o.prompt = v
			}
			if v := intFromAny(u["output_tokens"]); v > 0 {
				o.completion = v
			}
		}
		usage := map[string]any{
			"prompt_tokens":     o.prompt,
			"completion_tokens": o.completion,
			"total_tokens":      o.prompt + o.completion,
		}
		return w.writeOpenAIChunk(o.id, o.model, map[string]any{}, o.reason, usage)
	default: // content_block_start/stop, ping, message_stop: nothing to emit
		return nil
	}
}

func (s *SSEWriter) writeOpenAIChunk(id, model string, delta map[string]any, finish string, usage map[string]any) error {
	if id == "" {
		id = "chatcmpl-relay"
	}
	if model == "" {
		model = "unknown"
	}
	chunk := map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []any{map[string]any{
			"index":         0,
			"delta":         delta,
			"finish_reason": nilIfEmpty(finish),
		}},
	}
	if usage != nil {
		chunk["usage"] = usage
	}
	return s.Event("", chunk)
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	default:
		return 0
	}
}
