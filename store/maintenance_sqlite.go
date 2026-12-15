package store

// SQLite 维护实现：单进程（单机版）无需多实例命名锁，直接用普通连接执行。
// 与 MySQL 版语义一致：按期清理日志/序列指针/会话标题，并回收前缀树孤儿
// 节点与无引用数据单元。

import (
	"context"
	"database/sql"
	"time"
)

// purgeOldLogsSQLite 是 PurgeOldLogs 的 SQLite 分支。
func (s *Store) purgeOldLogsSQLite(days int) (int64, error) {
	cutoff := time.Now().AddDate(0, 0, -days).UTC().Format(time.RFC3339)
	var total int64
	for _, table := range []string{"request_logs", "failure_logs"} {
		res, err := s.db.Exec(`DELETE FROM `+table+` WHERE ts < ?`, cutoff)
		if err != nil {
			return total, err
		}
		if n, err := res.RowsAffected(); err == nil {
			total += n
		}
	}
	_ = s.purgeUsageStats(cutoff[:10])
	if _, err := s.db.Exec(`DELETE FROM request_seqs WHERE request_id NOT IN
		(SELECT id FROM request_logs)`); err != nil {
		return total, err
	}
	if _, err := s.gcSeqNodesSQLite(); err != nil {
		return total, err
	}
	cutoff2 := time.Now().Add(-time.Duration(days) * 24 * time.Hour).UTC().Format(time.RFC3339)
	_, _ = s.db.Exec(`DELETE FROM session_titles WHERE updated_at < ?`, cutoff2)
	if _, err := s.gcUnitsSQLite(); err != nil {
		return total, err
	}
	return total, nil
}

// gcSeqNodesSQLite 用递归 CTE 求存活节点集合并删除孤儿节点。
func (s *Store) gcSeqNodesSQLite() (int64, error) {
	res, err := s.db.Exec(`DELETE FROM seq_nodes WHERE id NOT IN (
		WITH RECURSIVE live(id) AS (
			SELECT head_id FROM request_seqs
			UNION
			SELECT n.parent_id FROM seq_nodes n JOIN live l ON n.id = l.id
			WHERE n.parent_id > 0
		)
		SELECT id FROM live)`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// gcUnitsSQLite 删除不再被任何前缀树节点引用的数据单元。
func (s *Store) gcUnitsSQLite() (int64, error) {
	res, err := s.db.Exec(`DELETE FROM data_units WHERE NOT EXISTS
		(SELECT 1 FROM seq_nodes n WHERE n.unit_hash = data_units.hash)`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// sqliteConn 返回维护用连接（SQLite 不需要命名锁）。
func sqliteConn(ctx context.Context, db *sql.DB) (*sql.Conn, error) {
	return db.Conn(ctx)
}
