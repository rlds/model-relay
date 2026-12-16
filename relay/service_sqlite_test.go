package relay

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/store"
	"github.com/rlds/model-relay/store/sqlite"
)

// TestServiceSQLiteEndToEnd 覆盖统一门面的单机版装配路径：
// SQLite 存储 + StateLocal + 内嵌 API（数据面/管理面）+ 请求日志落库。
func TestServiceSQLiteEndToEnd(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("upstream path = %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"mock-model",
			"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`))
	}))
	defer upstream.Close()

	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.DataDir = dir
	cfg.AdminKey = "admin-test-key"
	cfg.QueueWaitSec = 1

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := NewService(Options{
		Settings:  StaticProvider{S: SettingsFromConfig(cfg)},
		OpenStore: func(context.Context) (*store.Store, error) { return sqlite.Open(dir + "/relay.db") },
		StateMode: StateLocal,
		Logger:    logger,
	})
	if err := svc.Init(context.Background()); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if !svc.Enabled() {
		t.Fatal("relay should be enabled")
	}

	st := svc.Store()
	if st == nil {
		t.Fatal("store nil")
	}
	if _, err := st.CreateChannel(&store.Channel{
		Name: "mock", Provider: "openai", ModelName: "mock-model",
		Models: store.StringList{"mock-model"}, Endpoint: upstream.URL + "/v1",
		APIKey: "sk-mock", Enabled: true, MaxTokens: 1024,
	}); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	_, secret, err := st.CreateToken("e2e", nil, "auto", "", "")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}

	ts := httptest.NewServer(svc.Handler())
	defer ts.Close()

	// 数据面：/v1/chat/completions
	body := `{"model":"mock-model","messages":[{"role":"user","content":"hi"}]}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("chat status = %d body=%s", resp.StatusCode, raw)
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			Total int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Choices) == 0 || out.Choices[0].Message.Content != "ok" {
		t.Fatalf("unexpected body: %s", raw)
	}
	if out.Usage.Total != 5 {
		t.Fatalf("usage total = %d, want 5", out.Usage.Total)
	}

	// 请求日志必须落库（SQLite 方言路径）。
	deadline := time.Now().Add(3 * time.Second)
	var logs []*store.RequestLog
	for time.Now().Before(deadline) {
		logs, err = st.ListRequestLogs(10, store.RequestLogFilter{}, 0)
		if err == nil && len(logs) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil || len(logs) == 0 {
		t.Fatalf("request log not written: %v", err)
	}
	if logs[0].Status != "success" || logs[0].TotalTokens != 5 {
		t.Fatalf("unexpected log: %+v", logs[0])
	}

	// 管理面：admin key 鉴权 + 统计接口。
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/admin/stats?hours=24", nil)
	req.Header.Set("Authorization", "Bearer admin-test-key")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("admin do: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin stats status = %d body=%s", resp.StatusCode, raw)
	}

	// 未初始化/禁用外：默认数据面 503 由 DataHandler 保证，此处只验证关闭后 503。
	if err := svc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	resp, err = http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("get healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("after close status = %d, want 503", resp.StatusCode)
	}
}
