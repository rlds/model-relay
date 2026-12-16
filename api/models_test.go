package api

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/store"
)

func TestResponsesWebSocketUpgradeReturns405(t *testing.T) {
	srv := NewServer(&config.Config{}, nil, nil, slog.Default())
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Authorization", "Bearer sk-test")

	// 真实 HTTP 客户端验证状态码；Connection 属于逐跳头，客户端 Transport
	// 可能丢弃，因此另用 Recorder 验证服务端实际写出的头。
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status=%d want 405", resp.StatusCode)
	}

	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("recorder status=%d want 405", rr.Code)
	}
	if got := rr.Header().Get("Connection"); got != "close" {
		t.Fatalf("Connection=%q want close", got)
	}
}

func TestModelMetadata(t *testing.T) {
	channels := []*store.Channel{
		{
			ID: 1, Enabled: true, ModelName: "deepseek-v4.1-flash",
			Models:          store.StringList{"deepseek-v4.1-flash", "glm-5.3"},
			Aliases:         store.StringList{"codex-default"},
			ModelCapacities: store.ModelCapacities{"glm-5.3": {ContextWindow: 200000, MaxTokens: 16384}},
			ContextWindow:   128000, MaxTokens: 8192,
		},
		{ID: 2, Enabled: false, ModelName: "disabled-model"},
	}

	meta, ok := modelMetadata(channels, "deepseek-v4.1-flash")
	if !ok {
		t.Fatal("known model must be found")
	}
	if meta["context_window"] != 128000 || meta["max_output_tokens"] != 8192 {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	// 别名与多模型都要命中，并优先使用 model_capacities。
	meta, ok = modelMetadata(channels, "codex-default")
	if !ok || meta["id"] != "codex-default" {
		t.Fatalf("alias not resolved: %v %+v", ok, meta)
	}
	meta, ok = modelMetadata(channels, "glm-5.3")
	if !ok || meta["context_window"] != 200000 || meta["max_output_tokens"] != 16384 {
		t.Fatalf("capacity not applied: %+v", meta)
	}
	if _, ok := modelMetadata(channels, "disabled-model"); ok {
		t.Fatal("disabled channel model must not be exposed")
	}
	if _, ok := modelMetadata(channels, "unknown-model"); ok {
		t.Fatal("unknown model must be not found")
	}
	// auto 永远可用（任意渠道上游模型），给保守默认值。
	meta, ok = modelMetadata(channels, "auto")
	if !ok || meta["context_window"] != defaultContextWindow {
		t.Fatalf("auto defaults: %v %+v", ok, meta)
	}
}
