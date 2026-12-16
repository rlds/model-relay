// Package store implements MySQL persistence for the embedded model relay:
// channels (upstream models), API tokens, request/failure logs, four content
// segments (CDC + SHA-256 + zstd + prefix tree), usage stats and session
// titles.
//
// 本包由 model-relay/internal/store 移植：表名统一加 model_relay_ 前缀，
// 驱动从 modernc SQLite 换成 server 现有的 database/sql + go-sql-driver/mysql。
// 业务 SQL 保持 relay 原语义，由 mysql.go 的方言适配层做保守翻译（表前缀、
// ON CONFLICT → ON DUPLICATE KEY UPDATE / INSERT IGNORE、schema_meta.key）。
//
// SQLite-only 启动迁移（MigrateRequestUnits/MigrateRequestBodies/
// MigrateUnitRowid/MigrateUnitCompression 等）已移除，不再调用：新项目在
// 全新空库初始化，不读取/迁移旧 SQLite（任务书 §4.4）。建表由 migrations
// 包 + cmd/modelrelay-schema 完成；Open 只做 schema 版本检查并 fail fast。
package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql" // server 现有 MySQL 驱动

	"github.com/rlds/model-relay/schema"
)

// Store wraps the MySQL database.
type Store struct {
	db     *dbConn
	ownsDB bool
	// pending + pendMu：待关联会话标题（session_titles 中 session_id=''
	// 行的内存镜像），见 titles.go。
	pendMu  sync.Mutex
	pending []pendingTitle
}

// New 用 server 现有 *sql.DB（例如 gorm DB.DB()）构造 Store，不接管连接
// 生命周期（Close 不会关闭传入的 DB）。启动时必须先做 schema 检查：
// 调用 CheckSchema；这里不自动执行 DDL。
func New(db *sql.DB) *Store {
	return &Store{db: &dbConn{DB: db, mysql: true}}
}

// OpenMySQLExisting 打开已由 migration 建好的生产库；应用进程不执行 DDL，
// 只做 schema 版本检查（缺表/版本不符 fail fast）。
func OpenMySQLExisting(dsn string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open mysql: %w", err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: ping mysql: %w", err)
	}
	if err := schema.Check(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	st := &Store{db: &dbConn{DB: db, mysql: true}, ownsDB: true}
	// 装载未关联会话标题（重启后仍可继续关联）；新库为空时只是一次轻查询。
	st.loadPendingTitles()
	// 一次性修复被 <goal_round>/<task_round>/... 注入标签污染的会话名
	// （幂等：schema_meta.session_name_injected_v1）。
	st.RepairInjectedSessionNames()
	// 一次性修复 chagent 记忆索引/今日日记抢占的会话名。
	st.RepairChagentMemorySessionNames()
	return st, nil
}

// OpenMySQL 打开 MySQL、执行 DDL 迁移（幂等）并校验 schema；供独立迁移
// 命令/测试使用。应用实例启动应使用 OpenMySQLExisting（只检查，不做 DDL）。
func OpenMySQL(dsn string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open mysql: %w", err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: ping mysql: %w", err)
	}
	if err := schema.Migrate(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	if err := schema.Check(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	st := &Store{db: &dbConn{DB: db, mysql: true}, ownsDB: true}
	// 装载未关联会话标题（重启后仍可继续关联）；新库为空时只是一次轻查询。
	st.loadPendingTitles()
	// 修复 chagent 记忆上下文抢占的旧会话名（幂等）。
	st.RepairChagentMemorySessionNames()
	return st, nil
}

// Open 是 OpenMySQL 的别名，便于旧 relay 调用点平移。
func Open(dsn string) (*Store, error) { return OpenMySQL(dsn) }

// OpenSQLiteDB 用已打开的 SQLite *sql.DB 构造 Store（ownsDB=true：Close
// 时关闭连接池）。建表迁移由调用方（store/sqlite 子包）先执行。
func OpenSQLiteDB(db *sql.DB) *Store {
	return &Store{db: &dbConn{DB: db, mysql: false}, ownsDB: true}
}

// Close closes the store-owned database pool.
func (s *Store) Close() error {
	if s == nil || s.db == nil || !s.ownsDB {
		return nil
	}
	return s.db.DB.Close()
}

// DB 返回底层 *sql.DB（只读排障/迁移/测试用；业务写入必须走 Store）。
func (s *Store) DB() *sql.DB { return s.db.DB }

// CheckSchema 校验 relay 表齐全且 schema 版本匹配。server 启动时调用；
// 缺表/版本不符返回明确错误，调用方应 fail fast（不自动建表）。
func (s *Store) CheckSchema(ctx context.Context) error {
	return schema.Check(ctx, s.db.DB)
}

// Migrate 执行 MySQL DDL + 版本写入（仅独立迁移命令/测试使用）。
func Migrate(ctx context.Context, db *sql.DB) error { return schema.Migrate(ctx, db) }

// CheckSchema 校验任意 *sql.DB（迁移命令使用）。
func CheckSchema(ctx context.Context, db *sql.DB) error { return schema.Check(ctx, db) }

// PurgeOldLogs deletes request/failure logs older than the given number of
// days. days <= 0 is a no-op. Returns the number of log rows removed.
//
// MySQL 版：先删 request_seqs 孤儿指针，再回收前缀树节点与无引用单元。
// GC 使用 GET_LOCK 序列化多实例清理；删除日志本身幂等。残留并发窗口见
// gcSeqNodes 注释（R11 维护调度负责单实例编排）。
func (s *Store) PurgeOldLogs(days int) (int64, error) {
	if days <= 0 {
		return 0, nil
	}
	if !s.db.mysql {
		return s.purgeOldLogsSQLite(days)
	}
	cutoff := time.Now().AddDate(0, 0, -days).UTC().Format(time.RFC3339)
	// P1-15：多实例每小时都会触发清理，日志/序列删除用 GET_LOCK 串行化，
	// 避免 4 实例并发 DELETE 抢锁与重复全表扫；抢锁失败直接跳过本轮（幂等）。
	total, err := s.withMaintenanceLock("model_relay_purge_logs", func(ctx context.Context, conn *sql.Conn) (int64, error) {
		var total int64
		for _, table := range []string{"request_logs", "failure_logs"} {
			res, err := conn.ExecContext(ctx, `DELETE FROM `+table+` WHERE ts < ?`, cutoff)
			if err != nil {
				return total, err
			}
			if n, err := res.RowsAffected(); err == nil {
				total += n
			}
		}
		// 清理过期请求的序列指针：LEFT JOIN ... IS NULL 替代 NOT IN 子查询，
		// 避免每轮全表扫 + 物化（线上 EXPLAIN ALL 78 万行）。
		if _, err := conn.ExecContext(ctx, `DELETE rs FROM request_seqs rs
			LEFT JOIN request_logs rl ON rl.id = rs.request_id
			WHERE rl.id IS NULL`); err != nil {
			return total, err
		}
		// 会话标题保留期：超期未关联的待关联标题直接删除（days>0 恒成立）。
		_, _ = conn.ExecContext(ctx, `DELETE FROM session_titles WHERE updated_at < ?`, cutoff)
		return total, nil
	})
	if err != nil {
		return total, err
	}
	// 用量统计按天保留（与日志同保留期）；GC 内部各自使用独立 GET_LOCK。
	_ = s.purgeUsageStats(cutoff[:10])
	if _, err := s.gcSeqNodes(); err != nil {
		return total, err
	}
	if _, err := s.gcUnits(); err != nil {
		return total, err
	}
	return total, nil
}

// StringList is a []string persisted as a JSON array column.
type StringList []string

// ModelPriorities 模型→优先级映射（channels.model_priorities JSON 列）。
type ModelPriorities map[string]int

// Value implements driver.Valuer.
func (m ModelPriorities) Value() (driver.Value, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	b, err := jsonMarshal(m)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// Scan implements sql.Scanner.
func (m *ModelPriorities) Scan(src any) error {
	if src == nil || src == "" || src == "{}" {
		*m = nil
		return nil
	}
	b, ok := src.([]byte)
	if !ok {
		s, ok2 := src.(string)
		if !ok2 {
			return fmt.Errorf("model_priorities: unsupported type %T", src)
		}
		b = []byte(s)
	}
	var out ModelPriorities
	if err := json.Unmarshal(b, &out); err != nil {
		return fmt.Errorf("model_priorities: %w", err)
	}
	*m = out
	return nil
}

// ModelCapacity 是 model-relay 管理台登记的单个模型容量。
type ModelCapacity struct {
	ContextWindow int `json:"context_window"`
	MaxTokens     int `json:"max_tokens"`
}

// ModelCapacities 是模型名 → 容量的 JSON 映射。
type ModelCapacities map[string]ModelCapacity

// Value implements driver.Valuer.
func (m ModelCapacities) Value() (driver.Value, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	b, err := jsonMarshal(m)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// Scan implements sql.Scanner.
func (m *ModelCapacities) Scan(src any) error {
	if src == nil || src == "" || src == "{}" {
		*m = nil
		return nil
	}
	b, ok := src.([]byte)
	if !ok {
		s, ok2 := src.(string)
		if !ok2 {
			return fmt.Errorf("model_capacities: unsupported type %T", src)
		}
		b = []byte(s)
	}
	var out ModelCapacities
	if err := json.Unmarshal(b, &out); err != nil {
		return fmt.Errorf("model_capacities: %w", err)
	}
	*m = out
	return nil
}

// Value implements driver.Valuer.
func (l StringList) Value() (driver.Value, error) {
	if len(l) == 0 {
		return "[]", nil
	}
	b, err := jsonMarshal(l)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// Scan implements sql.Scanner.
func (l *StringList) Scan(src any) error {
	if src == nil {
		*l = nil
		return nil
	}
	switch v := src.(type) {
	case string:
		return jsonUnmarshalStringList(v, l)
	case []byte:
		return jsonUnmarshalStringList(string(v), l)
	default:
		return fmt.Errorf("StringList: unsupported source type %T", src)
	}
}

// Normalize trims entries and drops empty ones.
func (l StringList) Normalize() StringList {
	out := make(StringList, 0, len(l))
	for _, s := range l {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// Contains reports whether the list contains an exact match.
func (l StringList) Contains(s string) bool {
	for _, v := range l {
		if v == s {
			return true
		}
	}
	return false
}
