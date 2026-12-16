package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/rlds/model-relay/config"
)

// TestE2ESpendLimitCooldownSkipsSource：402 后该源冷却 2 分钟，冷却期内
// 后续请求直接跳过它（不再尝试）；同时上游 402 的原始状态码/响应体
// 仍原样透传，不做改写。
func TestE2ESpendLimitCooldownSkipsSource(t *testing.T) {
	const spendBody = `{"error":{"code":"app_daily_cost_exceeded","message":"应用当日费用已超限，请求被拦截"}}`
	var badHits, goodHits atomic.Int64
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusPaymentRequired)
		_, _ = w.Write([]byte(spendBody))
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-ok","object":"chat.completion","created":1,"model":"cd-model",
			"choices":[{"index":0,"message":{"role":"assistant","content":"good source"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`))
	}))
	defer good.Close()

	// 显式使用默认 120s 冷却、不排队，模拟线上默认配置。
	f := newFixtureWithConfig(t, 0, &atomic.Int64{}, func(cfg *config.Config) {
		cfg.SpendLimitCooldownSec = 120
		cfg.QueueWaitSec = 0
	})
	// 高优先级 402 源 + 低优先级健康源；同模型、同池。
	chBad := f.createChannel(t, "cd-bad", "custom", "cd-model", bad.URL+"/v1", "cd-bad-key", 20)
	f.createChannel(t, "cd-good", "custom", "cd-model", good.URL+"/v1", "cd-good-key", 10)

	// 第一次请求：先命中 402 源，再换到健康源成功。
	resp, body := f.chat(t, "openai", f.token, "cd-model", false)
	if resp.StatusCode != 200 {
		t.Fatalf("first request status=%d body=%s", resp.StatusCode, body)
	}
	logs := f.getRequestLogs(t)
	if len(logs) == 0 {
		t.Fatal("no request logs")
	}
	first := logs[0]
	if first.ChannelName != "cd-good" || first.Attempts != 2 {
		t.Fatalf("first request should fail over bad→good with attempts=2, got channel=%s attempts=%d",
			first.ChannelName, first.Attempts)
	}

	// 第二次请求（立即）：402 源仍在 2 分钟冷却，必须直接走健康源。
	resp, body = f.chat(t, "openai", f.token, "cd-model", false)
	if resp.StatusCode != 200 {
		t.Fatalf("second request status=%d body=%s", resp.StatusCode, body)
	}
	logs = f.getRequestLogs(t)
	second := logs[0]
	if second.ChannelName != "cd-good" || second.Attempts != 1 {
		t.Fatalf("second request must skip cooling 402 source (attempts=1), got channel=%s attempts=%d",
			second.ChannelName, second.Attempts)
	}
	if badHits.Load() != 1 {
		t.Fatalf("402 source hit %d times, want 1 (must be cooling for 2min)", badHits.Load())
	}
	if goodHits.Load() != 2 {
		t.Fatalf("healthy source hit %d times, want 2", goodHits.Load())
	}

	// 调度器快照：该源处于 spend_limit 冷却，剩余时间接近 2 分钟。
	adminResp := f.doAdmin(t, http.MethodGet, "/admin/scheduler", nil)
	var snap struct {
		Slots []struct {
			ChannelID  int64  `json:"channel_id"`
			Model      string `json:"model"`
			State      string `json:"state"`
			CoolReason string `json:"cool_reason"`
			RecoverMS  int64  `json:"recover_in_ms"`
		} `json:"slots"`
	}
	_ = json.NewDecoder(adminResp.Body).Decode(&snap)
	adminResp.Body.Close()
	var found bool
	for _, s := range snap.Slots {
		if s.ChannelID == chBad.ID && s.Model == "cd-model" {
			found = true
			if s.State != "cooling" || s.CoolReason != "spend_limit" {
				t.Fatalf("402 source slot = %+v, want cooling/spend_limit", s)
			}
			if s.RecoverMS < 100_000 {
				t.Fatalf("recover_in_ms = %d, want ~120000 (2min cooldown)", s.RecoverMS)
			}
		}
	}
	if !found {
		t.Fatalf("spend-limited slot not found in scheduler snapshot: %+v", snap.Slots)
	}
}

// TestE2ESpendLimitOriginalErrorPassthrough：所有候选都 402 时，客户端
// 拿到的是最后一个上游的原始 402（状态码 + 字节级响应体），不发生改写。
func TestE2ESpendLimitOriginalErrorPassthrough(t *testing.T) {
	const spendBody = `{"error":{"code":"app_daily_cost_exceeded","message":"应用当日费用已超限，请求被拦截"}}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusPaymentRequired)
		_, _ = w.Write([]byte(spendBody))
	}))
	defer up.Close()
	f := newFixtureWithConfig(t, 0, &atomic.Int64{}, func(cfg *config.Config) {
		cfg.SpendLimitCooldownSec = 120
		cfg.QueueWaitSec = 0
	})
	f.createChannel(t, "only-spend", "custom", "only-spend-model", up.URL+"/v1", "only-spend-key", 10)

	resp, body := f.chat(t, "openai", f.token, "only-spend-model", false)
	if resp.StatusCode != http.StatusPaymentRequired {
		t.Fatalf("status=%d, want upstream 402 verbatim; body=%s", resp.StatusCode, body)
	}
	if body != spendBody {
		t.Fatalf("body must be upstream bytes verbatim:\nwant %q\ngot  %q", spendBody, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type=%q, want upstream application/json", ct)
	}
	// 日志记录 failure_kind=spend_limit，但客户端响应体未被改写。
	logs := f.getRequestLogs(t)
	if len(logs) == 0 || logs[0].HTTPStatus != http.StatusPaymentRequired || logs[0].FailureKind != "spend_limit" {
		t.Fatalf("request log mismatch: %+v", logs)
	}
}
