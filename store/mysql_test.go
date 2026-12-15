package store

import (
	"strings"
	"testing"
)

func TestRewriteMySQL_PrefixAndUpsert(t *testing.T) {
	q := "INSERT INTO channel_models(channel_id, model, priority, created_at) VALUES(?,?,?,?) ON CONFLICT(channel_id, model) DO UPDATE SET priority=excluded.priority"
	got := rewriteMySQL(q)
	if !strings.Contains(got, "INSERT INTO model_relay_channel_models") {
		t.Fatalf("table prefix missing: %s", got)
	}
	if !strings.Contains(got, "ON DUPLICATE KEY UPDATE priority=VALUES(priority)") {
		t.Fatalf("upsert rewrite mismatch: %s", got)
	}
}

func TestRewriteMySQL_DoNothing(t *testing.T) {
	q := "INSERT INTO schema_meta(key,value) VALUES(?,?) ON CONFLICT(key) DO NOTHING"
	got := rewriteMySQL(q)
	if !strings.Contains(got, "INSERT IGNORE INTO model_relay_schema_meta") || strings.Contains(got, "ON CONFLICT") {
		t.Fatalf("insert-ignore rewrite mismatch: %s", got)
	}
}

func TestRewriteMySQL_SchemaMetaKey(t *testing.T) {
	got := rewriteMySQL("SELECT value FROM schema_meta WHERE key=?")
	if !strings.Contains(got, "FROM model_relay_schema_meta WHERE `key`=?") {
		t.Fatalf("schema_meta key rewrite mismatch: %s", got)
	}
}

// TestRewriteMySQL_RepairMarker 会话名修复标记：key 为 MySQL 保留字，
// INSERT ... ON CONFLICT 需翻译为 model_relay_schema_meta(`key`,value) +
// ON DUPLICATE KEY UPDATE。
func TestRewriteMySQL_RepairMarker(t *testing.T) {
	got := rewriteMySQL("INSERT INTO schema_meta(key,value) VALUES('session_name_injected_v1','done') ON CONFLICT(key) DO UPDATE SET value='done'")
	if !strings.Contains(got, "INSERT INTO model_relay_schema_meta(`key`,value)") {
		t.Fatalf("schema_meta key must be quoted: %s", got)
	}
	if !strings.Contains(got, "ON DUPLICATE KEY UPDATE value='done'") || strings.Contains(got, "ON CONFLICT") {
		t.Fatalf("upsert rewrite mismatch: %s", got)
	}
}
