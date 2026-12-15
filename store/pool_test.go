package store

import (
	"database/sql"
	"errors"
	"testing"

	_ "modernc.org/sqlite"
)

// newPoolTestStore 用 sqlite 内存库覆盖 pool 相关 store 逻辑（无需 MySQL）。
// 表结构与 MySQL DDL 的列对齐；store 走 mysql=false 的原始 SQL 路径。
func newPoolTestStore(t *testing.T) *Store {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	ddl := []string{
		`CREATE TABLE pools (
			id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE,
			description TEXT NOT NULL DEFAULT '', is_default INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`,
		`CREATE TABLE channels (
			id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, provider TEXT NOT NULL,
			model_name TEXT NOT NULL, models TEXT NOT NULL, aliases TEXT NOT NULL,
			model_priorities TEXT NOT NULL, model_capacities TEXT NOT NULL, endpoint TEXT NOT NULL,
			api_key TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 0, weight INTEGER NOT NULL DEFAULT 1,
			max_tokens INTEGER NOT NULL DEFAULT 4096, context_window INTEGER NOT NULL DEFAULT 0,
			timeout_sec INTEGER NOT NULL DEFAULT 0, tpm_limit INTEGER NOT NULL DEFAULT 0,
			enabled INTEGER NOT NULL DEFAULT 1, source TEXT NULL,
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL, pool_id INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE channel_models (channel_id INTEGER NOT NULL, model TEXT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
			PRIMARY KEY (channel_id, model))`,
		`CREATE TABLE tokens (
			id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, key_hash TEXT NOT NULL UNIQUE,
			key_prefix TEXT NOT NULL, allowed_models TEXT NOT NULL, route_mode TEXT NOT NULL DEFAULT '',
			expires_at TEXT NOT NULL DEFAULT '', enabled INTEGER NOT NULL DEFAULT 1,
			created_at TEXT NOT NULL, last_used_at TEXT NOT NULL DEFAULT '',
			pool_id INTEGER NOT NULL DEFAULT 0)`,
	}
	for _, q := range ddl {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("create schema: %v", err)
		}
	}
	return &Store{db: &dbConn{DB: db}}
}

func TestPoolDefaultCompatibility(t *testing.T) {
	st := newPoolTestStore(t)

	def1, err := st.EnsureDefaultPool()
	if err != nil {
		t.Fatalf("ensure default: %v", err)
	}
	def2, err := st.EnsureDefaultPool()
	if err != nil || def1.ID != def2.ID {
		t.Fatalf("default pool must be unique/idempotent: %+v %+v %v", def1, def2, err)
	}
	if !def1.IsDefault || def1.Name != DefaultPoolName {
		t.Fatalf("unexpected default pool: %+v", def1)
	}

	// 新建渠道不传 pool_id → 默认池
	ch, err := st.CreateChannel(&Channel{Name: "c1", Provider: "openai", Models: StringList{"m1"}, Enabled: true})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	if ch.PoolID != def1.ID {
		t.Fatalf("channel pool_id=%d want default %d", ch.PoolID, def1.ID)
	}

	// 历史 pool_id=0 的渠道仍归默认池
	if _, err := st.db.Exec(`INSERT INTO channels
		(name,provider,model_name,models,aliases,model_priorities,model_capacities,endpoint,api_key,
		 priority,weight,max_tokens,context_window,timeout_sec,tpm_limit,enabled,source,created_at,updated_at,pool_id)
		VALUES('legacy','openai','m1','["m1"]','[]','{}','{}','','',0,1,4096,0,0,0,1,NULL,'','',0)`); err != nil {
		t.Fatalf("insert legacy channel: %v", err)
	}
	chs, err := st.ListChannelsRawByPool(def1.ID)
	if err != nil {
		t.Fatalf("list default pool: %v", err)
	}
	if len(chs) != 2 {
		t.Fatalf("default pool should include legacy pool_id=0: got %d", len(chs))
	}

	// 新建令牌不传 pool_id → 默认池
	tok, _, err := st.CreateToken("legacy-token", nil, "auto", "", "")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	if tok.PoolID != def1.ID {
		t.Fatalf("token pool_id=%d want default %d", tok.PoolID, def1.ID)
	}
}

func TestPoolFilterAndCrossPoolIsolation(t *testing.T) {
	st := newPoolTestStore(t)
	def, err := st.EnsureDefaultPool()
	if err != nil {
		t.Fatal(err)
	}
	poolA, err := st.CreatePool("pool-a", "")
	if err != nil {
		t.Fatal(err)
	}
	poolB, err := st.CreatePool("pool-b", "")
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name   string
		poolID int64
		model  string
	}{
		{"default-ch", def.ID, "m-default"},
		{"a-ch", poolA.ID, "m-a"},
		{"b-ch", poolB.ID, "m-b"},
	} {
		if _, err := st.CreateChannel(&Channel{Name: tc.name, Provider: "openai",
			Models: StringList{tc.model}, PoolID: tc.poolID, Enabled: true}); err != nil {
			t.Fatalf("create %s: %v", tc.name, err)
		}
	}

	cases := []struct {
		poolID int64
		want   string
	}{
		{def.ID, "default-ch"},
		{poolA.ID, "a-ch"},
		{poolB.ID, "b-ch"},
	}
	for _, c := range cases {
		chs, err := st.ListChannelsRawByPool(c.poolID)
		if err != nil {
			t.Fatalf("list pool %d: %v", c.poolID, err)
		}
		if len(chs) != 1 || chs[0].Name != c.want {
			t.Fatalf("pool %d isolation broken: %+v", c.poolID, chs)
		}
	}

	if _, _, err := st.CreateTokenInPool("tok-a", nil, "auto", "", "", poolA.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.CreateTokenInPool("tok-b", nil, "auto", "", "", poolB.ID); err != nil {
		t.Fatal(err)
	}
	toksA, err := st.ListTokensByPool(poolA.ID)
	if err != nil || len(toksA) != 1 || toksA[0].PoolID != poolA.ID {
		t.Fatalf("token pool filter: %+v %v", toksA, err)
	}
}

func TestTokenPoolSelectionAndUpdate(t *testing.T) {
	st := newPoolTestStore(t)
	def, err := st.EnsureDefaultPool()
	if err != nil {
		t.Fatal(err)
	}
	poolB, err := st.CreatePool("b", "")
	if err != nil {
		t.Fatal(err)
	}
	tok, secret, err := st.CreateToken("t", nil, "auto", "", "")
	if err != nil || tok.PoolID != def.ID {
		t.Fatalf("default token pool: %+v %v", tok, err)
	}
	tok.PoolID = poolB.ID
	if _, err := st.UpdateToken(tok); err != nil {
		t.Fatal(err)
	}
	got, err := st.FindTokenBySecret(secret)
	if err != nil || got.PoolID != poolB.ID {
		t.Fatalf("token pool update: %+v %v", got, err)
	}
}

func TestDeletePoolProtection(t *testing.T) {
	st := newPoolTestStore(t)
	def, err := st.EnsureDefaultPool()
	if err != nil {
		t.Fatal(err)
	}
	if err := st.DeletePool(def.ID); !errors.Is(err, ErrPoolDefault) {
		t.Fatalf("default pool delete should be rejected: %v", err)
	}

	withChannel, _ := st.CreatePool("with-channel", "")
	ch, err := st.CreateChannel(&Channel{Name: "x", Provider: "openai",
		Models: StringList{"m"}, PoolID: withChannel.ID, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.DeletePool(withChannel.ID); !errors.Is(err, ErrPoolInUse) {
		t.Fatalf("pool referenced by channel should be rejected: %v", err)
	}
	if err := st.DeleteChannel(ch.ID); err != nil {
		t.Fatal(err)
	}

	withToken, _ := st.CreatePool("with-token", "")
	if _, _, err := st.CreateTokenInPool("t", nil, "auto", "", "", withToken.ID); err != nil {
		t.Fatal(err)
	}
	if err := st.DeletePool(withToken.ID); !errors.Is(err, ErrPoolInUse) {
		t.Fatalf("pool referenced by token should be rejected: %v", err)
	}

	empty, _ := st.CreatePool("empty", "")
	if err := st.DeletePool(empty.ID); err != nil {
		t.Fatalf("empty pool delete: %v", err)
	}
	if _, err := st.GetPool(empty.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted pool should be gone: %v", err)
	}
}

func TestPoolCRUD(t *testing.T) {
	st := newPoolTestStore(t)
	if _, err := st.EnsureDefaultPool(); err != nil {
		t.Fatal(err)
	}
	p, err := st.CreatePool("alpha", "desc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreatePool("alpha", ""); !errors.Is(err, ErrPoolExists) {
		t.Fatalf("duplicate name should fail: %v", err)
	}
	up, err := st.UpdatePool(p.ID, "alpha2", "d2")
	if err != nil || up.Name != "alpha2" || up.Description != "d2" {
		t.Fatalf("update pool: %+v %v", up, err)
	}
	pools, err := st.ListPools()
	if err != nil || len(pools) != 2 || !pools[0].IsDefault {
		t.Fatalf("list pools: %+v %v", pools, err)
	}
}
