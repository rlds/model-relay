package store

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
)

// dbConn 把 MySQL 方言适配注入 store；SQLite 测试路径保持原 SQL。
type dbConn struct {
	*sql.DB
	mysql bool
}

func (d *dbConn) Exec(query string, args ...any) (sql.Result, error) {
	return d.DB.Exec(d.rewrite(query), args...)
}
func (d *dbConn) Query(query string, args ...any) (*sql.Rows, error) {
	return d.DB.Query(d.rewrite(query), args...)
}
func (d *dbConn) QueryRow(query string, args ...any) *sql.Row {
	return d.DB.QueryRow(d.rewrite(query), args...)
}
func (d *dbConn) Begin() (*dbTx, error) {
	tx, err := d.DB.Begin()
	if err != nil {
		return nil, err
	}
	return &dbTx{Tx: tx, mysql: d.mysql}, nil
}
func (d *dbConn) rewrite(q string) string {
	if !d.mysql {
		return q
	}
	return rewriteMySQL(q)
}

type dbTx struct {
	*sql.Tx
	mysql bool
}

func (t *dbTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.Tx.ExecContext(ctx, rewriteIf(t.mysql, query), args...)
}
func (t *dbTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return t.Tx.QueryContext(ctx, rewriteIf(t.mysql, query), args...)
}
func (t *dbTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.Tx.QueryRowContext(ctx, rewriteIf(t.mysql, query), args...)
}

func (t *dbTx) Exec(query string, args ...any) (sql.Result, error) {
	return t.Tx.Exec(rewriteIf(t.mysql, query), args...)
}
func (t *dbTx) Query(query string, args ...any) (*sql.Rows, error) {
	return t.Tx.Query(rewriteIf(t.mysql, query), args...)
}
func (t *dbTx) QueryRow(query string, args ...any) *sql.Row {
	return t.Tx.QueryRow(rewriteIf(t.mysql, query), args...)
}
func (t *dbTx) Prepare(query string) (*sql.Stmt, error) {
	return t.Tx.Prepare(rewriteIf(t.mysql, query))
}
func (t *dbTx) Commit() error   { return t.Tx.Commit() }
func (t *dbTx) Rollback() error { return t.Tx.Rollback() }

func rewriteIf(mysql bool, q string) string {
	if !mysql {
		return q
	}
	return rewriteMySQL(q)
}

var (
	reDoNothing = regexp.MustCompile(`(?is)\s+ON\s+CONFLICT\s*\([^)]*\)\s+DO\s+NOTHING`)
	reDoUpdate  = regexp.MustCompile(`(?is)\s+ON\s+CONFLICT\s*\([^)]*\)\s+DO\s+UPDATE\s+SET\s+(.+)$`)
	reExcluded  = regexp.MustCompile(`(?i)\bexcluded\.([a-zA-Z0-9_]+)`)
)

var relayTablePrefixes = map[string]string{
	"pools":    "model_relay_pools",
	"channels": "model_relay_channels", "channel_models": "model_relay_channel_models",
	"tokens": "model_relay_tokens", "request_logs": "model_relay_request_logs",
	"failure_logs": "model_relay_failure_logs", "schema_meta": "model_relay_schema_meta",
	"data_units": "model_relay_data_units", "seq_nodes": "model_relay_seq_nodes",
	"request_seqs": "model_relay_request_seqs", "usage_daily_stats": "model_relay_usage_daily_stats",
	"session_titles": "model_relay_session_titles", "scheduler_state": "model_relay_scheduler_state",
	"scheduler_leases": "model_relay_scheduler_leases", "breaker_state": "model_relay_breaker_state",
	"rate_limit_state": "model_relay_rate_limit_state", "instance_heartbeat": "model_relay_instance_heartbeat",
}

var reRelayTable = regexp.MustCompile(`\b(` + func() string {
	keys := make([]string, 0, len(relayTablePrefixes))
	for k := range relayTablePrefixes {
		keys = append(keys, k)
	}
	return strings.Join(keys, "|")
}() + `)\b`)

// rewriteMySQL 只做 SQLite 语法到 MySQL 的保守翻译；不改变业务语义。
func rewriteMySQL(q string) string {
	q = reRelayTable.ReplaceAllStringFunc(q, func(name string) string {
		if pref, ok := relayTablePrefixes[name]; ok {
			return pref
		}
		return name
	})
	// schema_meta 的 key 是 MySQL 保留字。
	q = strings.ReplaceAll(q, "model_relay_schema_meta(key,value)", "model_relay_schema_meta(`key`,value)")
	q = strings.ReplaceAll(q, "model_relay_schema_meta WHERE key=", "model_relay_schema_meta WHERE `key`=")

	if reDoNothing.MatchString(q) {
		cleaned := reDoNothing.ReplaceAllString(q, "")
		trimmed := strings.TrimSpace(cleaned)
		if strings.HasPrefix(strings.ToUpper(trimmed), "INSERT INTO") {
			return "INSERT IGNORE INTO" + trimmed[len("INSERT INTO"):]
		}
		return cleaned
	}
	if m := reDoUpdate.FindStringSubmatch(q); m != nil {
		assign := reExcluded.ReplaceAllString(m[1], "VALUES($1)")
		prefix := reDoUpdate.ReplaceAllString(q, "")
		return strings.TrimSpace(prefix) + " ON DUPLICATE KEY UPDATE " + assign
	}
	return q
}
