package gateway

import (
	"net/http"
	"testing"
)

// TestUpstreamHTTPClientDisablesResponseHeaderTimeout 回归：relay 上游客户端不得
// 继承共享 Transport 的 10s ResponseHeaderTimeout。非流式上游要等模型生成完才返回
// 响应头，10s 头超时会导致正常长生成请求被误判失败（真实环境 2026-12-03 事故根因）。
// 超时应由 relay 的 TTFB/idle guard 与渠道 timeout 控制。
func TestUpstreamHTTPClientDisablesResponseHeaderTimeout(t *testing.T) {
	client := newUpstreamHTTPClient()
	if client == nil {
		t.Fatal("上游客户端不应为 nil")
	}
	if client.Timeout != 0 {
		t.Fatalf("上游客户端不应设置整体 Timeout（由 guard 控制），实际 %v", client.Timeout)
	}
	tr, ok := client.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("Transport 应为 *http.Transport，实际 %T", client.Transport)
	}
	if tr.ResponseHeaderTimeout != 0 {
		t.Fatalf("ResponseHeaderTimeout 必须为 0，实际 %v（会导致非流式长生成被 10s 误杀）", tr.ResponseHeaderTimeout)
	}
	if tr.TLSHandshakeTimeout <= 0 || tr.DialContext == nil {
		t.Fatalf("应保留连接/TLS 基础超时: %+v", tr)
	}
}
