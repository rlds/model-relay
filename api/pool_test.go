package api

import (
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
)

// newPoolAPITestServer 用 sqlite（表名与 MySQL 前缀一致，store.New 会走
// MySQL 方言改写）覆盖池管理 API、令牌默认池与按池筛选。
func newPoolAPITestServer(t *testing.T) (*httptest.Server, *store.Store, *sql.DB, int64, int64) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	ddl := []string{
		`CREATE TABLE model_relay_pools (
			id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE,
			description TEXT NOT NULL DEFAULT '', is_default INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`,
		`CREATE TABLE model_relay_channels (
			id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, provider TEXT NOT NULL,
			model_name TEXT NOT NULL, models TEXT NOT NULL, aliases TEXT NOT NULL,
			model_priorities TEXT NOT NULL, model_capacities TEXT NOT NULL, endpoint TEXT NOT NULL,
			api_key TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 0, weight INTEGER NOT NULL DEFAULT 1,
			max_tokens INTEGER NOT NULL DEFAULT 4096, context_window INTEGER NOT NULL DEFAULT 0,
			timeout_sec INTEGER NOT NULL DEFAULT 0, tpm_limit INTEGER NOT NULL DEFAULT 0,
			enabled INTEGER NOT NULL DEFAULT 1, source TEXT NULL,
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL, pool_id INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE model_relay_channel_models (channel_id INTEGER NOT NULL, model TEXT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
			PRIMARY KEY (channel_id, model))`,
		`CREATE TABLE model_relay_tokens (
			id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, key_hash TEXT NOT NULL UNIQUE,
			key_prefix TEXT NOT NULL, allowed_models TEXT NOT NULL, route_mode TEXT NOT NULL DEFAULT '',
			expires_at TEXT NOT NULL DEFAULT '', enabled INTEGER NOT NULL DEFAULT 1,
			created_at TEXT NOT NULL, last_used_at TEXT NOT NULL DEFAULT '',
			pool_id INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE model_relay_request_logs (
			id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, token_id INTEGER DEFAULT 0,
			token_name TEXT DEFAULT '', channel_id INTEGER DEFAULT 0, channel_name TEXT DEFAULT '',
			status TEXT NOT NULL, duration_ms INTEGER DEFAULT 0)`,
		`CREATE TABLE model_relay_usage_daily_stats (
			day TEXT NOT NULL, token_id INTEGER DEFAULT 0, token_name TEXT DEFAULT '',
			agent_nickname TEXT DEFAULT '', channel_id INTEGER DEFAULT 0, channel_name TEXT DEFAULT '',
			model TEXT NOT NULL, requests INTEGER DEFAULT 0, successes INTEGER DEFAULT 0,
			failures INTEGER DEFAULT 0, input_tokens INTEGER DEFAULT 0, output_tokens INTEGER DEFAULT 0,
			total_tokens INTEGER DEFAULT 0, cache_read_tokens INTEGER DEFAULT 0,
			cache_creation_tokens INTEGER DEFAULT 0, updated_at TEXT NOT NULL,
			PRIMARY KEY (day, token_id, channel_id, model))`,
	}
	for _, q := range ddl {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("create schema: %v", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO model_relay_pools(name,description,is_default,created_at,updated_at)
		VALUES('默认模型池','',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`); err != nil {
		t.Fatalf("insert default pool: %v", err)
	}
	var defID int64
	if err := db.QueryRow(`SELECT id FROM model_relay_pools WHERE is_default=1`).Scan(&defID); err != nil {
		t.Fatal(err)
	}
	st := store.New(db)
	cfg := &config.Config{
		AdminKey: "admin", MaxAttempts: 2, InitialConcurrency: 2, MaxConcurrency: 4,
		UpstreamTimeoutSec: 10, UpstreamIdleTimeoutSec: 10, BreakerThreshold: 3,
		BreakerCooldownSec: 1, RateLimitCooldownSec: 1, SpendLimitCooldownSec: 1,
	}
	gw := gateway.New(st, cfg, slog.Default())
	srv := NewServer(cfg, st, gw, slog.Default())
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	// 默认池 id + 后续测试可用的第二个池 id（由调用方按需创建/读取）。
	var second int64
	_ = db.QueryRow(`SELECT id FROM model_relay_pools WHERE is_default=0 ORDER BY id LIMIT 1`).Scan(&second)
	return ts, st, db, defID, second
}

func adminReq(t *testing.T, ts *httptest.Server, method, path, body string) (int, map[string]any) {
	t.Helper()
	var rdr *strings.Reader
	if body == "" {
		rdr = strings.NewReader("")
	} else {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, ts.URL+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func insertTestChannel(t *testing.T, db *sql.DB, name, model string, poolID int64) int64 {
	return insertTestChannelAt(t, db, name, model, poolID, "", "")
}

func insertTestChannelAt(t *testing.T, db *sql.DB, name, model string, poolID int64, endpoint, apiKey string) int64 {
	t.Helper()
	res, err := db.Exec(`INSERT INTO model_relay_channels
		(name,provider,model_name,models,aliases,model_priorities,model_capacities,endpoint,api_key,
		 priority,weight,max_tokens,context_window,timeout_sec,tpm_limit,enabled,source,created_at,updated_at,pool_id)
		VALUES(?,?,?,?, '[]','{}','{}',?,?,0,1,4096,0,0,0,1,NULL,'','',?)`,
		name, "openai", model, `["`+model+`"]`, endpoint, apiKey, poolID)
	if err != nil {
		t.Fatalf("insert channel: %v", err)
	}
	id, _ := res.LastInsertId()
	return id
}

func TestPoolAPI_CRUDAndDeleteProtection(t *testing.T) {
	ts, _, db, defID, _ := newPoolAPITestServer(t)

	code, out := adminReq(t, ts, "GET", "/admin/pools", "")
	if code != 200 {
		t.Fatalf("list pools status=%d", code)
	}
	pools, _ := out["pools"].([]any)
	if len(pools) != 1 {
		t.Fatalf("default pool must exist: %+v", out)
	}

	code, out = adminReq(t, ts, "POST", "/admin/pools", `{"name":"p2","description":"second"}`)
	if code != 201 {
		t.Fatalf("create pool status=%d %+v", code, out)
	}
	p2 := int64(out["id"].(float64))

	code, out = adminReq(t, ts, "PUT", "/admin/pools/"+itoa(p2), `{"name":"p2-renamed"}`)
	if code != 200 || out["name"] != "p2-renamed" {
		t.Fatalf("update pool: %d %+v", code, out)
	}

	if code, _ = adminReq(t, ts, "DELETE", "/admin/pools/"+itoa(defID), ""); code != 409 {
		t.Fatalf("default pool delete should be 409, got %d", code)
	}

	insertTestChannel(t, db, "ch-in-p2", "m", p2)
	if code, _ = adminReq(t, ts, "DELETE", "/admin/pools/"+itoa(p2), ""); code != 409 {
		t.Fatalf("referenced pool delete should be 409, got %d", code)
	}
	if _, err := db.Exec(`DELETE FROM model_relay_channels WHERE pool_id=?`, p2); err != nil {
		t.Fatal(err)
	}
	if code, _ = adminReq(t, ts, "DELETE", "/admin/pools/"+itoa(p2), ""); code != 200 {
		t.Fatalf("empty pool delete should succeed, got %d", code)
	}
}

func TestPoolAPI_TokenDefaultPoolAndFilters(t *testing.T) {
	ts, _, db, defID, _ := newPoolAPITestServer(t)
	code, out := adminReq(t, ts, "POST", "/admin/pools", `{"name":"b"}`)
	if code != 201 {
		t.Fatalf("create pool: %d %+v", code, out)
	}
	poolB := int64(out["id"].(float64))

	// 不传 pool_id → 默认池
	code, out = adminReq(t, ts, "POST", "/admin/tokens", `{"name":"legacy-style"}`)
	if code != 201 {
		t.Fatalf("create token: %d %+v", code, out)
	}
	tok, _ := out["token"].(map[string]any)
	if int64(tok["pool_id"].(float64)) != defID {
		t.Fatalf("token should default to default pool: %+v", tok)
	}

	// 显式选池
	code, out = adminReq(t, ts, "POST", "/admin/tokens", `{"name":"in-b","pool_id":`+itoa(poolB)+`}`)
	if code != 201 || int64(out["token"].(map[string]any)["pool_id"].(float64)) != poolB {
		t.Fatalf("token pool selection: %d %+v", code, out)
	}

	code, out = adminReq(t, ts, "GET", "/admin/tokens?pool_id="+itoa(poolB), "")
	if code != 200 || len(out["tokens"].([]any)) != 1 {
		t.Fatalf("token pool filter: %d %+v", code, out)
	}

	// 渠道按池筛选 + 默认池兼容历史 pool_id=0
	insertTestChannel(t, db, "legacy", "m", 0)
	insertTestChannel(t, db, "in-b", "m", poolB)
	code, out = adminReq(t, ts, "GET", "/admin/channels?pool_id="+itoa(poolB), "")
	if code != 200 || len(out["channels"].([]any)) != 1 {
		t.Fatalf("channel pool filter: %d %+v", code, out)
	}
	code, out = adminReq(t, ts, "GET", "/admin/channels?pool_id="+itoa(defID), "")
	if code != 200 || len(out["channels"].([]any)) != 1 {
		t.Fatalf("default pool should include legacy channel: %d %+v", code, out)
	}
}

func TestPoolAPI_StatsPoolDimension(t *testing.T) {
	ts, _, db, defID, _ := newPoolAPITestServer(t)
	chID := insertTestChannel(t, db, "ch", "m", defID)
	nowTS := time.Now().UTC().Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO model_relay_request_logs
		(ts,token_id,token_name,channel_id,channel_name,status,duration_ms)
		VALUES(?,1,'t',?, 'ch','success',10)`, nowTS, chID); err != nil {
		t.Fatal(err)
	}
	code, out := adminReq(t, ts, "GET", "/admin/stats?pool_id="+itoa(defID), "")
	if code != 200 {
		t.Fatalf("stats status=%d %+v", code, out)
	}
	rows, _ := out["stats"].([]any)
	if len(rows) != 1 {
		t.Fatalf("stats rows: %+v", out)
	}
	row, _ := rows[0].(map[string]any)
	if int64(row["pool_id"].(float64)) != defID || row["pool_name"] != "默认模型池" {
		t.Fatalf("stats pool dimension missing: %+v", row)
	}

	if _, err := db.Exec(`INSERT INTO model_relay_usage_daily_stats
		(day,token_id,token_name,channel_id,channel_name,model,requests,successes,failures,
		 input_tokens,output_tokens,total_tokens,cache_read_tokens,cache_creation_tokens,updated_at)
		VALUES('2026-01-01',1,'t',?,'ch','m',1,1,0,1,1,2,0,0,'2026-01-01T00:00:00Z')`, chID); err != nil {
		t.Fatal(err)
	}
	code, out = adminReq(t, ts, "GET", "/admin/stats/tokens?pool_id="+itoa(defID), "")
	if code != 200 {
		t.Fatalf("token stats status=%d %+v", code, out)
	}
	byPool, _ := out["by_pool"].([]any)
	if len(byPool) != 1 || int64(byPool[0].(map[string]any)["pool_id"].(float64)) != defID {
		t.Fatalf("by_pool aggregation missing: %+v", out["by_pool"])
	}
}

func TestPoolRouting_CrossPoolIsolation(t *testing.T) {
	ts, _, db, defID, _ := newPoolAPITestServer(t)
	upstream := func(tag string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "chatcmpl-" + tag, "object": "chat.completion", "created": 1, "model": "m",
				"choices": []any{map[string]any{
					"index": 0, "finish_reason": "stop",
					"message": map[string]any{"role": "assistant", "content": "from-" + tag},
				}},
				"usage": map[string]any{"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
			})
		}))
	}
	upA, upB := upstream("default"), upstream("poolb")
	defer upA.Close()
	defer upB.Close()
	insertTestChannelAt(t, db, "ch-default", "m", defID, upA.URL+"/v1", "sk-a")
	code, out := adminReq(t, ts, "POST", "/admin/pools", `{"name":"routing-b"}`)
	if code != 201 {
		t.Fatalf("create pool: %d %+v", code, out)
	}
	poolB := int64(out["id"].(float64))
	insertTestChannelAt(t, db, "ch-b", "m", poolB, upB.URL+"/v1", "sk-b")

	issue := func(poolID int64) string {
		code, out := adminReq(t, ts, "POST", "/admin/tokens",
			`{"name":"tok","pool_id":`+itoa(poolID)+`}`)
		if code != 201 {
			t.Fatalf("issue token: %d %+v", code, out)
		}
		return out["secret"].(string)
	}
	call := func(secret string) string {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("relay status=%d", resp.StatusCode)
		}
		var body struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return body.Choices[0].Message.Content
	}

	if got := call(issue(defID)); got != "from-default" {
		t.Fatalf("default pool routed to %q, want from-default", got)
	}
	if got := call(issue(poolB)); got != "from-poolb" {
		t.Fatalf("pool B routed to %q, want from-poolb (cross-pool leak)", got)
	}
}

func itoa(v int64) string { return strconv.FormatInt(v, 10) }
