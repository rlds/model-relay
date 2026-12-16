// Package sqlite 提供单机版 SQLite 存储打开入口。
//
// 核心 store 包不 import 任何数据库驱动；只有本子包（及 cmd/relay）依赖
// modernc.org/sqlite，server 内嵌形态因此不会链接 SQLite 驱动。
package sqlite

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // 纯 Go SQLite 驱动（无 CGO）

	"github.com/rlds/model-relay/schema"
	"github.com/rlds/model-relay/store"
)

// Open 打开（必要时创建）SQLite 数据库并执行幂等建表/增量迁移。
// 单机版专用；server 内嵌形态使用 store.OpenMySQLExisting。
//
// 迁移完成后异步执行历史数据自愈/回填（幂等），与单机版原行为一致。
func Open(path string) (*store.Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	if err := schema.MigrateSQLite(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: migrate sqlite: %w", err)
	}
	st := store.OpenSQLiteDB(db)
	st.BootstrapSQLite()
	return st, nil
}
