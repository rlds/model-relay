package relay

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	relayapi "github.com/rlds/model-relay/api"
	relayconfig "github.com/rlds/model-relay/config"
)

// TestDataHandlerLazyInit：数据面 handler 在路由注册后、异步 Init 完成前
// 不能固化 503；后续 Init 成功必须立即可用（否则 /v1/* 永远 disabled）。
func TestDataHandlerLazyInit(t *testing.T) {
	s := &Service{
		log:             slog.Default(),
		maintenanceStop: make(chan struct{}),
		heartbeatStop:   make(chan struct{}),
		instanceID:      "test",
	}
	h := s.DataHandler()

	// 初始化前：503
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("before init: status=%d, want 503", rec.Code)
	}

	// 模拟异步 Init 完成
	s.mu.Lock()
	s.api = relayapi.NewServer(relayconfig.Defaults(), nil, nil, s.log)
	s.active = true
	s.mu.Unlock()
	time.Sleep(10 * time.Millisecond)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("after init: status=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
}
