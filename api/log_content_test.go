package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rlds/model-relay/store"
)

// TestE2EMultiModelChannel 验证同一渠道（端点+密钥）服务多个模型：
// 命中 models 列表 → 模型名原样透传；命中别名 → 改写为主模型。
func TestE2EMultiModelChannel(t *testing.T) {
	var gotModel atomic.Value // model string received by the mock upstream
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotModel.Store(body.Model)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"cmpl-x","object":"chat.completion","created":1,"model":%q,
			"choices":[{"index":0,"message":{"role":"assistant","content":"multi ok"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}`, body.Model)
	}))
	defer up.Close()

	f := newFixture(t, 0, &atomic.Int64{})
	resp := f.doAdmin(t, "POST", "/admin/channels", map[string]any{
		"name": "multi", "provider": "custom", "model_name": "primary-model",
		"models": []string{"extra-a", "extra-b"}, "aliases": []string{"ali-a"},
		"endpoint": up.URL, "api_key": "k", "priority": 10,
	})
	resp.Body.Close()

	// 1. models 列表命中 → 原样透传
	r, body := f.chat(t, "openai", f.token, "extra-b", false)
	if r.StatusCode != 200 {
		t.Fatalf("extra-b: %d %s", r.StatusCode, body)
	}
	if m := gotModel.Load(); m != "extra-b" {
		t.Fatalf("upstream got model %q, want extra-b (verbatim)", m)
	}

	// 2. 别名命中 → 改写为主模型
	r, body = f.chat(t, "openai", f.token, "ali-a", false)
	if r.StatusCode != 200 || !strings.Contains(body, "multi ok") {
		t.Fatalf("ali-a: %d %s", r.StatusCode, body)
	}
	if m := gotModel.Load(); m != "primary-model" {
		t.Fatalf("alias: upstream got %q, want primary-model", m)
	}

	// 3. /v1/models 包含 models 列表
	req, _ := http.NewRequest("GET", f.ts.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+f.token)
	w, err2 := http.DefaultClient.Do(req)
	if err2 != nil {
		t.Fatal(err2)
	}
	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	_ = json.NewDecoder(w.Body).Decode(&out)
	w.Body.Close()
	ids := map[string]bool{}
	for _, d := range out.Data {
		ids[d.ID] = true
	}
	for _, want := range []string{"primary-model", "extra-a", "extra-b", "ali-a"} {
		if !ids[want] {
			t.Fatalf("/v1/models missing %q: %v", want, ids)
		}
	}
}

// TestE2ELogContent 验证调用记录内容完整入库（请求体 + 响应体/流式原样字节，不截断）。
func TestE2ELogContent(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})

	// 非流式
	r, _ := f.chat(t, "openai", f.token, "mock-model", false)
	if r.StatusCode != 200 {
		t.Fatalf("chat: %d", r.StatusCode)
	}
	id := f.latestLogID(t)
	lg := f.logDetail(t, id)
	if !strings.Contains(lg.RequestBody, `"hi"`) || !strings.Contains(lg.RequestBody, `"mock-model"`) {
		t.Fatalf("request_body incomplete: %.200s", lg.RequestBody)
	}
	if !strings.Contains(lg.ResponseBody, "mock says hi") {
		t.Fatalf("response_body incomplete: %.200s", lg.ResponseBody)
	}
	if lg.Stream {
		t.Fatal("non-stream log flagged as stream")
	}
	// 上游侧内容：请求体与上游收到的完全一致，响应体是转换前的原始上游 JSON
	if !strings.Contains(lg.UpstreamRequestBody, `"mock-model"`) {
		t.Fatalf("upstream_request_body incomplete: %.200s", lg.UpstreamRequestBody)
	}
	if !strings.Contains(lg.UpstreamResponseBody, "mock says hi") {
		t.Fatalf("upstream_response_body incomplete: %.200s", lg.UpstreamResponseBody)
	}

	// 流式：response_body 必须是完整的 SSE 原样字节
	r, body := f.chat(t, "openai", f.token, "mock-model", true)
	if r.StatusCode != 200 {
		t.Fatalf("stream: %d", r.StatusCode)
	}
	lg = f.logDetail(t, f.latestLogID(t))
	if !lg.Stream {
		t.Fatal("stream log not flagged")
	}
	if !strings.HasPrefix(lg.ResponseBody, "data: ") && !strings.HasPrefix(lg.ResponseBody, "event:") {
		t.Fatalf("stream response_body not raw SSE: %.120s", lg.ResponseBody)
	}
	if !strings.Contains(lg.ResponseBody, `"content":"Hel"`) || !strings.Contains(body, `"content":"Hel"`) {
		t.Fatalf("stream capture mismatch client body: %.200s", lg.ResponseBody)
	}
	if strings.Contains(lg.ResponseBody, "…") || strings.Contains(lg.ResponseBody, "truncated") {
		t.Fatal("content must never be truncated")
	}
	if !strings.Contains(lg.UpstreamRequestBody, `"mock-model"`) {
		t.Fatalf("stream upstream_request_body missing: %.200s", lg.UpstreamRequestBody)
	}
	if !strings.HasPrefix(lg.UpstreamResponseBody, "data: ") && !strings.HasPrefix(lg.UpstreamResponseBody, "event:") {
		t.Fatalf("upstream_response_body not raw upstream SSE: %.120s", lg.UpstreamResponseBody)
	}
}

// TestE2EUpstreamModelInLog 验证别名请求的日志记录实际上游模型 id。
func TestE2EUpstreamModelInLog(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	resp := f.doAdmin(t, "PUT", fmt.Sprintf("/admin/channels/%d", f.st_channel(t, "openai-main")), map[string]any{
		"aliases": []string{"m2"},
	})
	resp.Body.Close()
	f.chat(t, "openai", f.token, "m2", false)
	lg := f.logDetail(t, f.latestLogID(t))
	if lg.UpstreamModel != "mock-model" || lg.RequestedModel != "m2" {
		t.Fatalf("upstream_model=%q requested=%q", lg.UpstreamModel, lg.RequestedModel)
	}
}

// ---- helpers ----

func (f *fixture) latestLogID(t *testing.T) int64 {
	t.Helper()
	resp := f.doAdmin(t, "GET", "/admin/logs/requests?limit=1", nil)
	var out struct {
		Logs []struct {
			ID int64 `json:"id"`
		} `json:"logs"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if len(out.Logs) == 0 {
		t.Fatal("no request logs")
	}
	return out.Logs[0].ID
}

func (f *fixture) logDetail(t *testing.T, id int64) *store.RequestLog {
	t.Helper()
	resp := f.doAdmin(t, "GET", fmt.Sprintf("/admin/logs/requests/%d", id), nil)
	var l store.RequestLog
	_ = json.NewDecoder(resp.Body).Decode(&l)
	resp.Body.Close()
	return &l
}

// TestE2EClientCloseAfterTerminal 复现完整交付后被误记 client_canceled 的时序：
// 上游发完 [DONE] 后挂住连接不关；客户端读到 [DONE] 立即断开。此时泵正阻塞
// 读上游下一帧、被 ctx 取消打断——客户端明明已收到完整响应，记录必须 success。
func TestE2EClientCloseAfterTerminal(t *testing.T) {
	release := make(chan struct{}) // 上游挂住，测试结束时放行
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl, _ := w.(http.Flusher)
		io.WriteString(w, "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"完整回复\"}}]}\n\n")
		fl.Flush()
		io.WriteString(w, "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n")
		fl.Flush()
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
		<-release // 挂住：模拟上游未及时关闭 SSE 连接
	}))
	defer up.Close()
	defer close(release)

	f := newFixture(t, 0, &atomic.Int64{})
	f.doAdmin(t, "POST", "/admin/channels", map[string]any{
		"name": "term-chan", "provider": "custom", "model_name": "term-model",
		"endpoint": up.URL, "api_key": "sk-up", "priority": 10,
	}).Body.Close()

	// 客户端流式请求，读到 [DONE] 立即断开（不读剩余、不等服务端收尾）
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", f.ts.URL+"/v1/chat/completions",
		bytes.NewReader([]byte(`{"model":"term-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`)))
	req.Header.Set("Authorization", "Bearer "+f.token)
	req.Header.Set("Content-Type", "application/json")
	cresp, err := f.ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	sawDone := false
	sc := bufio.NewScanner(cresp.Body)
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "data: [DONE]") {
			sawDone = true
			break
		}
	}
	cresp.Body.Close() // 关闭连接 → 服务端 r.Context() 取消
	cancel()
	if !sawDone {
		t.Fatal("client did not receive data: [DONE]")
	}

	// 等服务端收尾写日志（不能直接用 f.latestLogID：它在无日志时会 t.Fatalf）
	deadline := time.Now().Add(3 * time.Second)
	var lg *store.RequestLog
	for time.Now().Before(deadline) {
		req2, _ := http.NewRequest("GET", f.ts.URL+"/admin/logs/requests?limit=1", nil)
		req2.Header.Set("Authorization", "Bearer "+f.admin)
		if r2, err := f.ts.Client().Do(req2); err == nil {
			var list struct {
				Logs []struct {
					ID     int64  `json:"id"`
					Status string `json:"status"`
					Error  string `json:"error"`
				} `json:"logs"`
			}
			err2 := json.NewDecoder(r2.Body).Decode(&list)
			r2.Body.Close()
			if err2 == nil && len(list.Logs) > 0 {
				got := list.Logs[0]
				if got.Status == "success" || got.Error != "" { // 收尾完成
					lg = f.logDetail(t, got.ID)
					break
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lg == nil {
		t.Fatal("stream log not written in time")
	}
	if lg.Status != "success" || lg.Error != "" {
		t.Fatalf("完整交付被误记为失败: status=%s error=%q（应 success/空）", lg.Status, lg.Error)
	}
	if lg.ChannelName != "term-chan" {
		t.Fatalf("channel = %q", lg.ChannelName)
	}
}
