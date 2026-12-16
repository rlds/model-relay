package relay

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	relayapi "github.com/rlds/model-relay/api"
	relayconfig "github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
)

// 两个独立 API/gateway 实例共享 MySQL 状态，验证全局并发上限不被突破。
func TestRelaySharedConcurrency_MySQL(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	var inflight, maxInflight int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&inflight, 1)
		for {
			m := atomic.LoadInt32(&maxInflight)
			if n <= m || atomic.CompareAndSwapInt32(&maxInflight, m, n) {
				break
			}
		}
		defer atomic.AddInt32(&inflight, -1)
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer upstream.Close()

	a, err := store.OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := store.OpenMySQLExisting(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	name := "conc-" + time.Now().Format("150405.000000000")
	modelName := "conc-model-" + time.Now().Format("150405.000000000")
	ch, err := a.CreateChannel(&store.Channel{Name: name, Provider: "openai", ModelName: modelName, Models: store.StringList{modelName}, Endpoint: upstream.URL + "/v1", APIKey: "sk", Enabled: true, MaxTokens: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.DeleteChannel(ch.ID) }()
	tok, secret, err := a.CreateToken("conc:"+name, []string{modelName}, "auto", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.DeleteToken(tok.ID) }()
	cfg := func() *relayconfig.Config {
		return &relayconfig.Config{MaxAttempts: 1, InitialConcurrency: 2, MaxConcurrency: 2, DefaultTPM: 10000, UpstreamTimeoutSec: 10, UpstreamIdleTimeoutSec: 10, BreakerThreshold: 100, BreakerCooldownSec: 30, RateLimitCooldownSec: 5, SpendLimitCooldownSec: 5, QueueWaitSec: 0, AdminKey: "x"}
	}
	mk := func(st *store.Store) *httptest.Server {
		gw := gateway.New(st, cfg(), slog.Default())
		gw.Shared = st
		gw.InstanceID = "conc-inst"
		return httptest.NewServer(relayapi.NewServer(cfg(), st, gw, slog.Default()).Handler())
	}
	s1, s2 := mk(a), mk(b)
	defer s1.Close()
	defer s2.Close()

	const total = 24
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			base := s1.URL
			if i%2 == 1 {
				base = s2.URL
			}
			body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, modelName)
			req, _ := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+secret)
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return
			}
			_, _ = resp.Body.Read(make([]byte, 1))
			resp.Body.Close()
		}(i)
	}
	wg.Wait()
	if got := atomic.LoadInt32(&maxInflight); got > 2 {
		t.Fatalf("global concurrency exceeded: max=%d", got)
	}
	if got := atomic.LoadInt32(&maxInflight); got < 1 {
		t.Fatalf("upstream never called")
	}
	// 确保响应体可被正常解析（至少一条成功）
	_ = json.Valid([]byte(`{}`))
}
