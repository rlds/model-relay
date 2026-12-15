package store

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // 纯 Go SQLite 驱动（无 CGO）

	"model-relay/schema"
)

// OpenSQLite 打开（必要时创建）SQLite 数据库并执行幂等建表/增量迁移。
// 单机版专用；server 内嵌形态使用 OpenMySQLExisting。
//
// 迁移完成后异步执行历史数据自愈/回填（幂等），与单机版原行为一致。
func OpenSQLite(path string) (*Store, error) {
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
	st := &Store{db: &dbConn{DB: db, mysql: false}, ownsDB: true}
	st.loadPendingTitles()
	// 历史数据自愈/回填：异步执行，不阻塞启动；全部幂等。
	go func() {
		st.BackfillUsageStats()
		// 用量日期口径由 UTC 日切换为本地日：一次性从日志重建聚合（幂等）。
		_ = st.RebuildUsageStatsLocal()
		// 会话标题跨令牌回填（标题属于会话，不随令牌变化）。
		st.BackfillSessionTitlesCrossToken()
		// 修复被 <goal_round>/<task_round>/<runtime_context> 等注入标签污染
		// 的会话名（按新标签清单重推导；幂等）。
		st.RepairInjectedSessionNames()
		st.RepairChagentMemorySessionNames()
		// 模型列表归一：把存量 model_name 补入 channel_models。
		st.BackfillPeerModels()
	}()
	return st, nil
}
