// Package store implements SQLite persistence for channels (upstream
// models), API tokens, request logs and failure logs.
package store

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (no CGO)
) // Store wraps the SQLite database.
type Store struct {
	db *sql.DB
	// pending + pendMu：待关联会话标题（session_titles 中 session_id=''
	// 行的内存镜像），见 titles.go。
	pendMu  sync.Mutex
	pending []pendingTitle
	// poolIDCache 缓存默认模型池 id：数据面每个请求都会用到默认池语义，
	// 避免每次路由都回查 pools 表。
	poolIDCache atomic.Int64
}

// Open opens (creating if needed) the database at path and runs migrations.
func Open(path string) (*Store, error) {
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
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	// 历史会话自愈（v1 指纹/未分组行 → v2），异步不阻塞启动；幂等。
	// 会话回填读取 request_body 列，须先于存量 body 迁移执行（迁移会
	// 清空该列），故同一 goroutine 串行。
	go func() {
		// 清单结构 v2：旧 request_units 清单 → seq_nodes 前缀树（幂等断点，
		// 完成后 DROP 旧表）。先于其它回填执行，读路径双读兼容窗口期不变。
		s.MigrateRequestUnits()
		s.BackfillDerivedSessions()
		s.MigrateRequestBodies()
		// 会话标题关联回填：读单元重组后的请求体，须在 body 迁移后。
		s.loadPendingTitles()
		s.BackfillSessionTitles()
		// 会话标题跨令牌回填（标题属于会话，不随令牌变化）
		s.BackfillSessionTitlesCrossToken()
		// 修复被 <goal_round>/<task_round>/<runtime_context> 等注入标签
		// 污染的会话名（按新标签清单重推导；幂等）。
		s.RepairInjectedSessionNames()
		// 单元压缩（zstd）存量回填（幂等断点；压缩后读路径透明解压）。
		// 放在内容回填之后：功能类回填优先，压缩只影响存储体积。
		s.MigrateUnitCompression()
		// data_units WITHOUT ROWID → rowid 表重建（压缩单元不再落 overflow 页，
		// 省 ~44MB 磁盘）。须在压缩之后：复制的是压缩后的行。
		s.MigrateUnitRowid()
		// 用量统计：存量日志一次性回填（幂等，仅明细表为空时执行）
		s.BackfillUsageStats()
		// 用量日期口径由 UTC 日切换为本地日：一次性从日志重建聚合（幂等）。
		_ = s.RebuildUsageStatsLocal()
		// 模型列表归一：把存量 model_name 补入 channel_models（所有模型等价）
		s.BackfillPeerModels()
	}()
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	stmts := []string{
		// 模型池：一组渠道 + 令牌的隔离集合。默认池始终存在且唯一；
		// 历史 pool_id=0 的渠道/令牌在迁移时归入默认池（读路径仍兼容 0）。
		`CREATE TABLE IF NOT EXISTS pools (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			name        TEXT NOT NULL UNIQUE,
			description TEXT NOT NULL DEFAULT '',
			is_default  INTEGER NOT NULL DEFAULT 0,
			created_at  TEXT NOT NULL,
			updated_at  TEXT NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pools_default ON pools(is_default)`,
		`CREATE TABLE IF NOT EXISTS channels (
			id            INTEGER PRIMARY KEY AUTOINCREMENT,
			name          TEXT NOT NULL,
			provider      TEXT NOT NULL,            -- openai | anthropic | local | custom
			model_name    TEXT NOT NULL,            -- primary upstream model id
			models        TEXT NOT NULL DEFAULT '', -- JSON array: extra models served by this endpoint
			aliases       TEXT NOT NULL DEFAULT '', -- JSON array of extra external names
			endpoint      TEXT NOT NULL DEFAULT '', -- base url, e.g. https://api.openai.com/v1
			api_key       TEXT NOT NULL DEFAULT '',
			priority      INTEGER NOT NULL DEFAULT 0,
			weight        INTEGER NOT NULL DEFAULT 1,
			max_tokens    INTEGER NOT NULL DEFAULT 4096,
			timeout_sec   INTEGER NOT NULL DEFAULT 0, -- 0 = server default
			enabled       INTEGER NOT NULL DEFAULT 1,
			source        TEXT NOT NULL DEFAULT 'manual', -- manual | claude:<file>
			created_at    TEXT NOT NULL,
			updated_at    TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS tokens (
			id             INTEGER PRIMARY KEY AUTOINCREMENT,
			name           TEXT NOT NULL,
			key_hash       TEXT NOT NULL UNIQUE, -- sha256 hex of the full key
			key_prefix     TEXT NOT NULL,        -- display prefix, e.g. sk-relay-ab12…
			allowed_models TEXT NOT NULL DEFAULT '', -- JSON array; empty = all models
			route_mode     TEXT NOT NULL DEFAULT '', -- '' | auto | failover | any
			expires_at     TEXT NOT NULL DEFAULT '', -- RFC3339; empty = never
			enabled        INTEGER NOT NULL DEFAULT 1,
			created_at     TEXT NOT NULL,
			last_used_at   TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS request_logs (
			id               INTEGER PRIMARY KEY AUTOINCREMENT,
			ts               TEXT NOT NULL,
			request_id       TEXT NOT NULL,
			token_id         INTEGER NOT NULL DEFAULT 0,
			token_name       TEXT NOT NULL DEFAULT '',
			entry            TEXT NOT NULL,  -- openai | anthropic (client-facing protocol)
			requested_model  TEXT NOT NULL,
			channel_id       INTEGER NOT NULL DEFAULT 0,
			channel_name     TEXT NOT NULL DEFAULT '',
			provider         TEXT NOT NULL DEFAULT '',
			upstream_model   TEXT NOT NULL DEFAULT '',
			status           TEXT NOT NULL,  -- success | error
			http_status      INTEGER NOT NULL DEFAULT 0,
			attempts         INTEGER NOT NULL DEFAULT 1,
			prompt_tokens    INTEGER NOT NULL DEFAULT 0,
			completion_tokens INTEGER NOT NULL DEFAULT 0,
			total_tokens     INTEGER NOT NULL DEFAULT 0,
			duration_ms      INTEGER NOT NULL DEFAULT 0,
			stream           INTEGER NOT NULL DEFAULT 0,
			error            TEXT NOT NULL DEFAULT '',
			failure_kind     TEXT NOT NULL DEFAULT '', -- 失败类型（限流/限费等结果列简短描述）
			session_id       TEXT NOT NULL DEFAULT '', -- 会话关联 id（头/身份字段提取）
			request_headers  TEXT NOT NULL DEFAULT '', -- 客户端完整请求头 JSON（密钥已脱敏）
			upstream_headers TEXT NOT NULL DEFAULT '', -- 实际发往上游的请求头 JSON（密钥已脱敏）
			session_name     TEXT NOT NULL DEFAULT '', -- 会话名（首条用户消息摘要，组内共享）
			client_meta      TEXT NOT NULL DEFAULT '', -- 客户端元信息 JSON（UA/x-request-id 等）
			request_body     TEXT NOT NULL DEFAULT '', -- complete client request JSON
			response_body    TEXT NOT NULL DEFAULT '', -- complete client-facing response (body / raw SSE)
			upstream_request_body  TEXT NOT NULL DEFAULT '', -- complete request sent to the upstream
			upstream_response_body TEXT NOT NULL DEFAULT ''  -- complete raw upstream response (body / raw SSE)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_request_logs_ts ON request_logs(ts)`,
		`CREATE INDEX IF NOT EXISTS idx_request_logs_model ON request_logs(requested_model)`,
		`CREATE TABLE IF NOT EXISTS failure_logs (
			id             INTEGER PRIMARY KEY AUTOINCREMENT,
			ts             TEXT NOT NULL,
			request_id     TEXT NOT NULL DEFAULT '',
			channel_id     INTEGER NOT NULL DEFAULT 0,
			channel_name   TEXT NOT NULL DEFAULT '',
			provider       TEXT NOT NULL DEFAULT '',
			upstream_model TEXT NOT NULL DEFAULT '',
			kind           TEXT NOT NULL,  -- timeout|connection|rate_limited|http_5xx|auth|bad_request|stream_error|circuit_opened|circuit_recovered|circuit_probe_failed
			http_status    INTEGER NOT NULL DEFAULT 0,
			detail         TEXT NOT NULL DEFAULT '',
			upstream_body  TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE INDEX IF NOT EXISTS idx_failure_logs_ts ON failure_logs(ts)`,
		`CREATE INDEX IF NOT EXISTS idx_failure_logs_channel ON failure_logs(channel_id)`,
		`CREATE TABLE IF NOT EXISTS schema_meta (
			key   TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,
		// 多模型独立记录表：每模型一行（模型 + 优先级），页面增删行即增删记录。
		`CREATE TABLE IF NOT EXISTS channel_models (
			channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
			model      TEXT NOT NULL,
			priority   INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			UNIQUE(channel_id, model)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_models_channel ON channel_models(channel_id)`,
		// 请求内容去重存储：数据单元（内容寻址分块，重复只存一份，可选压缩）+
		// 请求序列前缀树（每请求每段一条单元链，相同前置序列共享节点）。见 units.go。
		// data_units 用普通 rowid 表（hash 建唯一索引）而非 WITHOUT ROWID：
		// WITHOUT ROWID 是索引型 B 树，单行本地 payload 上限仅 ~1KB，压缩后的
		// 单元（平均 ~2.8KB）几乎全部落到 overflow 页，实占比 payload 多约 56%
		// （实测 38,750 行：170.8MB vs 109.1MB）。改 rowid 表后压缩单元基本
		// 内联，实占 ~124.8MB，省 44MB disk。
		`CREATE TABLE IF NOT EXISTS data_units (
			hash       BLOB NOT NULL PRIMARY KEY, -- sha256(块内容)，32 字节（唯一索引）
			size       INTEGER NOT NULL, -- 未压缩原始字节数
			codec      INTEGER NOT NULL DEFAULT 0, -- 0=raw 1=zstd
			csize      INTEGER NOT NULL DEFAULT 0, -- data 列实际字节数（0=存量未回填）
			data       BLOB NOT NULL,
			created_at TEXT NOT NULL
		)`,
		// 单元序列节点：内容寻址前缀树。节点身份 = (parent_id, unit_hash)，
		// 相同前置序列 → 相同节点链，全局只存一份；parent_id=0 = 段起点。
		`CREATE TABLE IF NOT EXISTS seq_nodes (
			id        INTEGER PRIMARY KEY,
			parent_id INTEGER NOT NULL DEFAULT 0,
			unit_hash BLOB NOT NULL,              -- → data_units.hash
			bytes     INTEGER NOT NULL DEFAULT 0, -- 根→本节点的未压缩字节累计（逻辑体积）
			UNIQUE(parent_id, unit_hash)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_seq_nodes_hash ON seq_nodes(unit_hash)`,
		// 每请求每段：序列头（终节点）指针；无内容段 = 无行。
		`CREATE TABLE IF NOT EXISTS request_seqs (
			request_id INTEGER NOT NULL, -- request_logs.id
			segment    INTEGER NOT NULL, -- 1=客户端请求体 2=客户端响应体 3=上游请求体 4=上游响应体
			head_id    INTEGER NOT NULL, -- → seq_nodes.id（链尾，向前可回溯整段）
			nchunks    INTEGER NOT NULL, -- 段内单元数（统计）
			PRIMARY KEY (request_id, segment)
		) WITHOUT ROWID`,
		`CREATE INDEX IF NOT EXISTS idx_request_seqs_head ON request_seqs(head_id)`,
		// 用量统计明细：天 × 令牌 × 渠道 × 实际上游模型。
		// 令牌/渠道/模型/按日/历史各维度汇总在查询时 GROUP BY 得出
		// （明细每请求只写一行，实时累加）。
		`CREATE TABLE IF NOT EXISTS usage_daily_stats (
			day            TEXT NOT NULL,              -- YYYY-MM-DD (UTC)
			token_id       INTEGER NOT NULL DEFAULT 0,
			token_name     TEXT NOT NULL DEFAULT '',
			channel_id     INTEGER NOT NULL DEFAULT 0,
			channel_name   TEXT NOT NULL DEFAULT '',
			model          TEXT NOT NULL,              -- 实际发送/上游返回的模型 id
			requests       INTEGER NOT NULL DEFAULT 0,
			successes      INTEGER NOT NULL DEFAULT 0,
			failures       INTEGER NOT NULL DEFAULT 0,
			input_tokens   INTEGER NOT NULL DEFAULT 0,
			output_tokens  INTEGER NOT NULL DEFAULT 0,
			total_tokens   INTEGER NOT NULL DEFAULT 0,
			cache_read_tokens     INTEGER NOT NULL DEFAULT 0, -- 缓存命中（读取）
			cache_creation_tokens INTEGER NOT NULL DEFAULT 0, -- 缓存写入
			updated_at     TEXT NOT NULL,
			PRIMARY KEY(day, token_id, channel_id, model)
		) WITHOUT ROWID`,
		`CREATE INDEX IF NOT EXISTS idx_usage_stats_day ON usage_daily_stats(day)`,
		`CREATE INDEX IF NOT EXISTS idx_usage_stats_token ON usage_daily_stats(token_id, day)`,
		`CREATE INDEX IF NOT EXISTS idx_usage_stats_channel ON usage_daily_stats(channel_id, day)`,
		`CREATE INDEX IF NOT EXISTS idx_usage_stats_model ON usage_daily_stats(model, day)`,
		// 旧版按「令牌×模型」的统计表（无渠道维度）已废弃：数据可由
		// request_logs 重建，直接删除避免与新表口径混淆。
		`DROP TABLE IF EXISTS token_model_daily_stats`,
		// 会话标题表：调用方自动标题生成请求产生的会话标题记录。
		// session_id='' = 待关联（标题请求已入库、目标会话未到达）；
		// texts = 标题请求携带的人类消息 JSON 数组（后续请求到达时匹配）。
		`CREATE TABLE IF NOT EXISTS session_titles (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			token_id    INTEGER NOT NULL DEFAULT 0,
			session_id  TEXT NOT NULL DEFAULT '',
			title       TEXT NOT NULL,
			texts       TEXT NOT NULL DEFAULT '',  -- JSON array of human messages
			source_log  INTEGER NOT NULL DEFAULT 0, -- 标题生成请求的 request_logs.id
			created_at  TEXT NOT NULL,
			updated_at  TEXT NOT NULL,
			UNIQUE(token_id, source_log)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_session_titles_session ON session_titles(token_id, session_id)`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	// Incremental migration for databases created before the source column.
	var gotSource int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='source'`).Scan(&gotSource)
	if gotSource == 0 {
		if _, err := s.db.Exec(`ALTER TABLE channels ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'`); err != nil {
			return fmt.Errorf("migrate source column: %w", err)
		}
	}
	// Incremental migration: channels.model_priorities.
	var gotMP int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='model_priorities'`).Scan(&gotMP)
	if gotMP == 0 {
		if _, err := s.db.Exec(`ALTER TABLE channels ADD COLUMN model_priorities TEXT NOT NULL DEFAULT '{}'`); err != nil {
			return fmt.Errorf("migrate channels.model_priorities: %w", err)
		}
	}

	// Incremental migration: channels.tpm_limit（渠道×模型每分钟请求数上限；
	// 0 = 不限。存量行默认 0，由 config.DefaultTPMLimit 在网关层兜底，
	// 管理台/API 可按渠道覆盖）。
	var gotTPM int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='tpm_limit'`).Scan(&gotTPM)
	if gotTPM == 0 {
		if _, err := s.db.Exec(`ALTER TABLE channels ADD COLUMN tpm_limit INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("migrate channels.tpm_limit: %w", err)
		}
	}

	// Incremental migration: channels.models.
	var gotModels int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='models'`).Scan(&gotModels)
	if gotModels == 0 {
		if _, err := s.db.Exec(`ALTER TABLE channels ADD COLUMN models TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate models column: %w", err)
		}
	}
	// Incremental migration: failure_logs upstream body column.
	var nFB int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('failure_logs') WHERE name='upstream_body'`).Scan(&nFB)
	if nFB == 0 {
		if _, err := s.db.Exec(`ALTER TABLE failure_logs ADD COLUMN upstream_body TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate failure upstream_body column: %w", err)
		}
	}
	// Incremental migration: request_logs cache token columns.
	for _, col := range []string{"cache_read_tokens", "cache_creation_tokens"} {
		var n int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name=?`, col).Scan(&n)
		if n == 0 {
			if _, err := s.db.Exec(`ALTER TABLE request_logs ADD COLUMN ` + col + ` INTEGER NOT NULL DEFAULT 0`); err != nil {
				return fmt.Errorf("migrate %s column: %w", col, err)
			}
		}
	}
	// Incremental migration: request_logs session columns.
	for _, col := range []string{"session_id", "session_name", "client_meta", "request_headers", "upstream_headers"} {
		var n int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name=?`, col).Scan(&n)
		if n == 0 {
			if _, err := s.db.Exec(`ALTER TABLE request_logs ADD COLUMN ` + col + ` TEXT NOT NULL DEFAULT ''`); err != nil {
				return fmt.Errorf("migrate request_logs %s column: %w", col, err)
			}
		}
	}
	// 一次性重分类：历史 rate_limited 行按响应文案细分为云端/渠道限流
	// （failure_logs.upstream_body / request_logs.upstream_response_body
	// 含"云端"等云端供应商标记 → rate_limited_cloud，否则 rate_limited_channel）。
	// 幂等：schema_meta 标记 rate_limit_scope_v1。
	var gotScope string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='rate_limit_scope_v1'`).Scan(&gotScope)
	if gotScope != "done" {
		if _, err := s.db.Exec(`UPDATE failure_logs SET kind='rate_limited_cloud'
			WHERE kind='rate_limited' AND upstream_body LIKE '%云端%'`); err != nil {
			return fmt.Errorf("reclassify cloud rate limits: %w", err)
		}
		if _, err := s.db.Exec(`UPDATE failure_logs SET kind='rate_limited_channel'
			WHERE kind='rate_limited'`); err != nil {
			return fmt.Errorf("reclassify channel rate limits: %w", err)
		}
		// 请求日志只存 failure_kind（响应体在 data_units 里，历史行按 kind 粗分：
		// 有上游 429 响应体的记为渠道限流，其余保持原值不动）
		if _, err := s.db.Exec(`UPDATE request_logs SET failure_kind='rate_limited_channel'
			WHERE failure_kind='rate_limited'`); err != nil {
			return fmt.Errorf("reclassify request rate limits: %w", err)
		}
		_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('rate_limit_scope_v1','done')
			ON CONFLICT(key) DO UPDATE SET value='done'`)
	}

	// 数据单元压缩列（存量库增量加列；codec=0 原始、csize 为 data 实际字节数）。
	for _, col := range []struct{ name, ddl string }{
		{"codec", `ALTER TABLE data_units ADD COLUMN codec INTEGER NOT NULL DEFAULT 0`},
		{"csize", `ALTER TABLE data_units ADD COLUMN csize INTEGER NOT NULL DEFAULT 0`},
	} {
		var n int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('data_units') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := s.db.Exec(col.ddl); err != nil {
				return fmt.Errorf("migrate data_units.%s: %w", col.name, err)
			}
		}
	}

	// Incremental migration: request_logs.failure_kind（结果列简短失败描述）。
	var nFK int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name='failure_kind'`).Scan(&nFK)
	if nFK == 0 {
		if _, err := s.db.Exec(`ALTER TABLE request_logs ADD COLUMN failure_kind TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate request_logs failure_kind: %w", err)
		}
	}
	// Incremental migration: tokens route_mode column.
	var nRM int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('tokens') WHERE name='route_mode'`).Scan(&nRM)
	if nRM == 0 {
		if _, err := s.db.Exec(`ALTER TABLE tokens ADD COLUMN route_mode TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate tokens route_mode column: %w", err)
		}
	}
	// Incremental migration: request_logs content columns.
	for _, col := range []string{"request_body", "response_body", "upstream_request_body", "upstream_response_body"} {
		var n int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name=?`, col).Scan(&n)
		if n == 0 {
			if _, err := s.db.Exec(`ALTER TABLE request_logs ADD COLUMN ` + col + ` TEXT NOT NULL DEFAULT ''`); err != nil {
				return fmt.Errorf("migrate %s column: %w", col, err)
			}
		}
	}

	// 渠道按模型登记的容量（上下文窗口 / 最大输出）与渠道级上下文窗口。
	for _, col := range []struct{ name, ddl string }{
		{"model_capacities", `ALTER TABLE channels ADD COLUMN model_capacities TEXT NOT NULL DEFAULT '{}'`},
		{"context_window", `ALTER TABLE channels ADD COLUMN context_window INTEGER NOT NULL DEFAULT 0`},
	} {
		var n int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := s.db.Exec(col.ddl); err != nil {
				return fmt.Errorf("migrate channels.%s: %w", col.name, err)
			}
		}
	}

	// 多模型池：渠道/令牌归属池；历史数据 pool_id=0 → 默认池。
	for _, col := range []struct{ table, name, ddl string }{
		{"channels", "pool_id", `ALTER TABLE channels ADD COLUMN pool_id INTEGER NOT NULL DEFAULT 0`},
		{"tokens", "pool_id", `ALTER TABLE tokens ADD COLUMN pool_id INTEGER NOT NULL DEFAULT 0`},
	} {
		var n int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('`+col.table+`') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := s.db.Exec(col.ddl); err != nil {
				return fmt.Errorf("migrate %s.%s: %w", col.table, col.name, err)
			}
		}
	}
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_channels_pool ON channels(pool_id)`); err != nil {
		return fmt.Errorf("migrate channels pool index: %w", err)
	}
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_tokens_pool ON tokens(pool_id)`); err != nil {
		return fmt.Errorf("migrate tokens pool index: %w", err)
	}

	// 默认池幂等创建 + 历史数据回填（与 server 版迁移语义一致）。
	if err := s.ensureDefaultPoolMigrate(); err != nil {
		return err
	}
	return nil
}

// ensureDefaultPoolMigrate 创建默认池并把历史 pool_id=0 的渠道/令牌归入其中。
// 幂等：默认池唯一，回填只影响 pool_id=0 的行。
func (s *Store) ensureDefaultPoolMigrate() error {
	var id int64
	err := s.db.QueryRow(`SELECT id FROM pools WHERE is_default=1 ORDER BY id ASC LIMIT 1`).Scan(&id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("migrate default pool: %w", err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		res, ierr := s.db.Exec(`INSERT INTO pools(name,description,is_default,created_at,updated_at)
			VALUES(?,?,1,?,?)`, DefaultPoolName, "系统默认池（历史渠道/令牌自动归入）", now(), now())
		if ierr != nil {
			return fmt.Errorf("migrate default pool: %w", ierr)
		}
		id, _ = res.LastInsertId()
	}
	if id <= 0 {
		return nil
	}
	if _, err := s.db.Exec(`UPDATE channels SET pool_id=? WHERE pool_id=0`, id); err != nil {
		return fmt.Errorf("migrate channels.pool_id backfill: %w", err)
	}
	if _, err := s.db.Exec(`UPDATE tokens SET pool_id=? WHERE pool_id=0`, id); err != nil {
		return fmt.Errorf("migrate tokens.pool_id backfill: %w", err)
	}
	return nil
}

// PurgeOldLogs deletes request/failure logs older than the given number of
// days. days <= 0 is a no-op. Returns the number of rows removed.
func (s *Store) PurgeOldLogs(days int) (int64, error) {
	if days <= 0 {
		return 0, nil
	}
	cutoff := time.Now().AddDate(0, 0, -days).UTC().Format(time.RFC3339)
	var total int64
	for _, table := range []string{"request_logs", "failure_logs"} {
		res, err := s.db.Exec(`DELETE FROM `+table+` WHERE ts < ?`, cutoff)
		if err != nil {
			return 0, err
		}
		if n, err := res.RowsAffected(); err == nil {
			total += n
		}
	}
	// 用量统计按天保留（与日志同保留期）
	_ = s.purgeUsageStats(cutoff[:10])

	// 清理过期请求的序列指针（无外键，显式清）→ 回收前缀树孤儿节点 →
	// 回收失去引用的数据单元。GC 数不计入返回值（返回值语义 = 删除的日志行数）。
	if _, err := s.db.Exec(`DELETE FROM request_seqs WHERE request_id NOT IN
		(SELECT id FROM request_logs)`); err != nil {
		return total, err
	}
	if _, err := s.gcSeqNodes(); err != nil {
		return total, err
	}
	// 会话标题保留期：超期未关联的待关联标题直接删除；已关联标题
	// 随请求日志过期（目标会话的行已被清理，标题无展示价值）。
	if days > 0 {
		cutoff2 := time.Now().Add(-time.Duration(days) * 24 * time.Hour).UTC().Format(time.RFC3339)
		_, _ = s.db.Exec(`DELETE FROM session_titles WHERE updated_at < ?`, cutoff2)
	} else {
		_, _ = s.db.Exec(`DELETE FROM session_titles WHERE session_id='' AND
			updated_at < datetime('now', '-2 days')`)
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

// ModelCapacity 是管理台登记的单个模型容量（上下文窗口 / 最大输出）。
type ModelCapacity struct {
	ContextWindow int `json:"context_window"`
	MaxTokens     int `json:"max_tokens"`
}

// ModelCapacities 是模型名 → 容量的 JSON 映射（channels.model_capacities 列）。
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
