package api

// 两阶段超时语义的端到端回归测试（见 internal/gateway/timeout.go）：
//   - 首响应超时：等到上游开始响应的上限；
//   - 空闲超时：响应开始后每段数据之间的最大间隔；
//   - 没有总时长限制：只要上游持续输出，流式/非流式都不允许被超时掐断。

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store/sqlite"
)

// newTimeoutFixture builds a relay server with one openai channel whose
// timeout_sec equals timeoutSec, against a caller-provided upstream.
// 空闲超时同步取 timeoutSec：让"可检测的无输出"判定时间在测试里可控。
func newTimeoutFixture(t *testing.T, up *httptest.Server, timeoutSec int) *fixture {
	t.Helper()
	cfg := config.Defaults()
	cfg.AdminKey = "test-admin-key"
	cfg.BreakerThreshold = 100 // keep the breaker out of the picture
	cfg.BreakerCooldownSec = 1
	cfg.MaxAttempts = 1
	cfg.UpstreamTimeoutSec = 120
	cfg.UpstreamIdleTimeoutSec = timeoutSec
	cfg.DefaultTPM = 0 // 超时语义测试放开 TPM 限制

	st, err := sqlite.Open(t.TempDir() + "/relay.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close(); up.Close() })

	gw := gateway.New(st, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := NewServer(cfg, st, gw, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	f := &fixture{ts: ts, st: st, admin: cfg.AdminKey, upOpen: up, upAnt: up}
	f.token = f.createToken(t, "timeout-e2e", nil)
	resp := f.doAdmin(t, "POST", "/admin/channels", map[string]any{
		"name": "slow", "provider": "openai", "model_name": "mock-model",
		"endpoint": up.URL, "api_key": "mock-key", "priority": 10,
		"weight": 1, "timeout_sec": timeoutSec,
	})
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create channel: %d %s", resp.StatusCode, b)
	}
	resp.Body.Close()
	return f
}

// slowStreamUpstream streams one SSE chunk every interval, count times,
// then finishes normally. Total duration = interval*count.
func slowStreamUpstream(t *testing.T, interval time.Duration, count int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		for i := 0; i < count; i++ {
			_, _ = w.Write([]byte("data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"model\":\"mock-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"chunk" + itoaTimeout(i) + "\"}}]}\n\n"))
			flusher.Flush()
			time.Sleep(interval)
		}
		_, _ = w.Write([]byte(`data: {"id":"c","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n" + "data: [DONE]\n\n"))
		flusher.Flush()
	}))
}

func itoaTimeout(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	return string(b[p:])
}

func failureKinds(t *testing.T, f *fixture) []string {
	t.Helper()
	logs, err := f.st.ListFailureLogs(20, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	kinds := make([]string, 0, len(logs))
	for _, l := range logs {
		kinds = append(kinds, l.Kind)
	}
	return kinds
}

// TestStreamOutlivesTimeoutWhenDataFlows：核心语义回归。
// 上游每 300ms 一帧共 6 帧（总时长 1.8s）远超渠道超时 1s——旧实现
// （WithTimeout 包整个请求）会在 1s 整把还在正常吐流的响应掐断；
// 新语义只要数据持续流动就永不超时，必须完整收完 6 帧 + [DONE]。
func TestStreamOutlivesTimeoutWhenDataFlows(t *testing.T) {
	up := slowStreamUpstream(t, 300*time.Millisecond, 6)
	f := newTimeoutFixture(t, up, 1)

	start := time.Now()
	resp, body := f.chat(t, "openai", f.token, "mock-model", true)
	elapsed := time.Since(start)

	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	for i := 0; i < 6; i++ {
		if !strings.Contains(body, "chunk"+itoaTimeout(i)) {
			t.Fatalf("stream ended prematurely at chunk %d (elapsed %s): %s", i, elapsed, body)
		}
	}
	if !strings.Contains(body, "[DONE]") {
		t.Fatalf("stream did not complete: %s", body)
	}
	if kinds := failureKinds(t, f); len(kinds) != 0 {
		t.Fatalf("no failure expected, got %v", kinds)
	}
}

// TestNonStreamOutlivesTimeoutWhenBodyFlows：非流式响应同样不限总时长。
// 上游立即返回响应头，之后每 300ms 吐一段 body，共 1.8s > 超时 1s，
// ReadAll 期间只要数据在流动就不允许被掐断。
func TestNonStreamOutlivesTimeoutWhenBodyFlows(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		flusher := w.(http.Flusher)
		// 逐段写出合法 JSON 的各个部分
		parts := []string{
			`{"id":"x","object":"chat.completion","created":1,"model":"mock-model",`,
			`"choices":[{"index":0,"message":{"role":"assistant","content":"hello`,
			` slow world"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,`,
			`"completion_tokens":3,"total_tokens":5}}`,
		}
		for _, p := range parts {
			_, _ = w.Write([]byte(p))
			flusher.Flush()
			time.Sleep(300 * time.Millisecond)
		}
	}))
	f := newTimeoutFixture(t, up, 1)

	start := time.Now()
	resp, body := f.chat(t, "openai", f.token, "mock-model", false)
	elapsed := time.Since(start)

	if resp.StatusCode != 200 {
		t.Fatalf("status = %d after %s, body = %s", resp.StatusCode, elapsed, body)
	}
	if !strings.Contains(body, "hello slow world") {
		t.Fatalf("body should arrive fully: %s", body)
	}
	if kinds := failureKinds(t, f); len(kinds) != 0 {
		t.Fatalf("no failure expected, got %v", kinds)
	}
}

// TestStreamIdleTimeoutKillsStalledUpstream：流式响应开始后上游彻底停流，
// 连续 1s（渠道超时）没有任何新数据 → 空闲超时掐断并记 kind=timeout。
func TestStreamIdleTimeoutKillsStalledUpstream(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"model\":\"mock-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first\"}}]}\n\n"))
		fl.Flush()
		select {
		case <-time.After(30 * time.Second): // 之后彻底停流
		case <-r.Context().Done(): // relay 空闲超时断开，立即退出
		}
	}))
	f := newTimeoutFixture(t, up, 1)

	start := time.Now()
	resp, body := f.chat(t, "openai", f.token, "mock-model", true)
	elapsed := time.Since(start)

	if resp.StatusCode != 200 {
		t.Fatalf("SSE headers should have been relayed, status = %d", resp.StatusCode)
	}
	if !strings.Contains(body, "first") {
		t.Fatalf("first chunk should reach the client: %s", body)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("stalled stream should be killed ~1s after last byte, took %s", elapsed)
	}
	kinds := failureKinds(t, f)
	if len(kinds) == 0 || kinds[0] != gateway.KindTimeout {
		t.Fatalf("failure log kind = %v, want [%s]", kinds, gateway.KindTimeout)
	}
}

// TestNonStreamFirstResponseTimeout：上游迟迟不响应（无响应头），
// 超过首响应超时 → 记 kind=timeout，且不会傻等到上游 3s 后才返回。
func TestNonStreamFirstResponseTimeout(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(3 * time.Second)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x","object":"chat.completion","created":1,"model":"mock-model","choices":[{"index":0,"message":{"role":"assistant","content":"late"},"finish_reason":"stop"}]}`))
	}))
	f := newTimeoutFixture(t, up, 1)

	start := time.Now()
	resp, _ := f.chat(t, "openai", f.token, "mock-model", false)
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("should fail at first-response timeout (~1s), took %s", elapsed)
	}
	kinds := failureKinds(t, f)
	if len(kinds) == 0 || kinds[0] != gateway.KindTimeout {
		t.Fatalf("failure log kind = %v, want [%s]", kinds, gateway.KindTimeout)
	}
}
