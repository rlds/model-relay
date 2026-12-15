package gateway

import "testing"

// TestSniffStreamUsageNameFallback 部分上游 SSE 的 data 不带 "type" 字段
// （只有 event: 行），usage 嗅探必须用事件名兜底。
func TestSniffStreamUsageNameFallback(t *testing.T) {
	u := TokenUsage{}
	sniffStreamUsage("anthropic", "message_start",
		[]byte(`{"message":{"id":"m","model":"opus","usage":{"input_tokens":60,"cache_read_input_tokens":2816,"cache_creation_input_tokens":0}}}`), &u, nil)
	if u.Prompt != 2876 || u.CacheRead != 2816 {
		t.Fatalf("无 type 时兜底失败: Prompt=%d CacheRead=%d", u.Prompt, u.CacheRead)
	}
	sniffStreamUsage("anthropic", "message_delta",
		[]byte(`{"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":16}}`), &u, nil)
	u.fillTotal()
	if u.Completion != 16 || u.Total != 2892 {
		t.Fatalf("delta 解析失败: Completion=%d Total=%d", u.Completion, u.Total)
	}
	// data 带 type 时优先用 data 的（不受事件名影响）
	u2 := TokenUsage{}
	sniffStreamUsage("anthropic", "content_block_delta",
		[]byte(`{"type":"message_start","message":{"usage":{"input_tokens":10}}}`), &u2, nil)
	if u2.Prompt != 10 {
		t.Fatalf("data type 优先失败: %d", u2.Prompt)
	}
}

// TestSniffStreamUsageDeltaCarryFull 部分上游 message_start 的 usage 全 0，
// 真实值在 message_delta 里——必须合并取到。
func TestSniffStreamUsageDeltaCarryFull(t *testing.T) {
	u := TokenUsage{}
	sniffStreamUsage("anthropic", "message_start",
		[]byte(`{"message":{"usage":{"input_tokens":0,"output_tokens":0,"cache_read_input_tokens":0}}}`), &u, nil)
	sniffStreamUsage("anthropic", "message_delta",
		[]byte(`{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"cache_creation_input_tokens":0,"cache_read_input_tokens":2816,"input_tokens":60,"output_tokens":16}}`), &u, nil)
	u.fillTotal()
	if u.Prompt != 2876 || u.CacheRead != 2816 || u.Completion != 16 || u.Total != 2892 {
		t.Fatalf("ddmc 形态合并失败: %+v", u)
	}
}
