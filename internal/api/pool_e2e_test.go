package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// anyModelUpstream 接受任意模型名与密钥，仅用于验证池内路由。
func anyModelUpstream(t *testing.T) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"chatcmpl-pool","object":"chat.completion","created":1,"model":%q,
			"choices":[{"index":0,"message":{"role":"assistant","content":"pool ok"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`, body["model"])
	}))
}

// TestPoolIsolationAndAdminAPI 覆盖多模型池：
//   - 令牌只能路由到所属池内的渠道；
//   - 渠道/令牌/状态接口支持池维度；
//   - 默认池与在用池拒绝删除；同 API 密钥渠道去重。
func TestPoolIsolationAndAdminAPI(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	up := anyModelUpstream(t)
	defer up.Close()

	// 新建池 p2
	resp := f.doAdmin(t, http.MethodPost, "/admin/pools", map[string]any{"name": "p2", "description": "测试池"})
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create pool: %d %s", resp.StatusCode, b)
	}
	var pool struct {
		ID int64 `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&pool)
	resp.Body.Close()
	if pool.ID <= 0 {
		t.Fatal("pool id missing")
	}

	// 池内渠道
	resp = f.doAdmin(t, http.MethodPost, "/admin/channels", map[string]any{
		"name": "pool-chan", "provider": "custom", "model_name": "pool-model",
		"endpoint": up.URL + "/v1", "api_key": "pool-key", "priority": 10,
		"max_tokens": 64, "pool_id": pool.ID,
	})
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create pool channel: %d %s", resp.StatusCode, b)
	}
	resp.Body.Close()

	// 同 API 密钥重复建渠道必须 409（去重约束）
	resp = f.doAdmin(t, http.MethodPost, "/admin/channels", map[string]any{
		"name": "dup", "provider": "openai", "model_name": "x",
		"endpoint": up.URL + "/v1", "api_key": "pool-key", "priority": 1,
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate api key status=%d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// 池内令牌
	resp = f.doAdmin(t, http.MethodPost, "/admin/tokens", map[string]any{"name": "pool-token", "pool_id": pool.ID})
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create pool token: %d %s", resp.StatusCode, b)
	}
	var tok struct {
		Secret string `json:"secret"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&tok)
	resp.Body.Close()
	if tok.Secret == "" {
		t.Fatal("token secret missing")
	}

	// 池内令牌可访问池内模型
	if r, body := f.chat(t, "openai", tok.Secret, "pool-model", false); r.StatusCode != 200 {
		t.Fatalf("pool token should reach pool channel: %d %s", r.StatusCode, body)
	}
	// 默认池令牌看不到池内模型
	if r, _ := f.chat(t, "openai", f.token, "pool-model", false); r.StatusCode != http.StatusNotFound {
		t.Fatalf("default token must not see pool channel, got %d", r.StatusCode)
	}
	// 池内令牌看不到默认池模型
	if r, _ := f.chat(t, "openai", tok.Secret, "mock-model", false); r.StatusCode != http.StatusNotFound {
		t.Fatalf("pool token must not see default channel, got %d", r.StatusCode)
	}

	// 管理接口按池筛选
	resp = f.doAdmin(t, http.MethodGet, fmt.Sprintf("/admin/channels?pool_id=%d", pool.ID), nil)
	var chList struct {
		Channels []struct {
			Name   string `json:"name"`
			PoolID int64  `json:"pool_id"`
		} `json:"channels"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&chList)
	resp.Body.Close()
	if len(chList.Channels) != 1 || chList.Channels[0].Name != "pool-chan" || chList.Channels[0].PoolID != pool.ID {
		t.Fatalf("pool channel filter wrong: %+v", chList.Channels)
	}

	// 池状态汇总
	resp = f.doAdmin(t, http.MethodGet, "/admin/pools/status?hours=24", nil)
	var status struct {
		Pools []PoolStatus `json:"pools"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&status)
	resp.Body.Close()
	var found bool
	for _, p := range status.Pools {
		if p.PoolID == pool.ID {
			found = true
			if p.ChannelCount != 1 || p.Slots != 1 || p.Capacity < 1 {
				t.Fatalf("pool status wrong: %+v", p)
			}
		}
	}
	if !found {
		t.Fatalf("pool status missing pool %d: %+v", pool.ID, status.Pools)
	}

	// 默认池不可删除；被引用的池不可删除
	// status.Pools[0] 一定是默认池（ListPools 默认池在前）
	resp = f.doAdmin(t, http.MethodDelete, fmt.Sprintf("/admin/pools/%d", status.Pools[0].PoolID), nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete default pool status=%d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
	resp = f.doAdmin(t, http.MethodDelete, fmt.Sprintf("/admin/pools/%d", pool.ID), nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete in-use pool status=%d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
}
