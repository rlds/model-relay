package schema

// SQLite schema：单机版 model-relay 使用；建表与增量列迁移保持幂等。
// 由旧 internal/store.migrate() 迁移而来；业务 SQL 与 MySQL 版共用同一套
// store 代码，差异由 store 方言层（dbConn.mysql）处理。

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func MigrateSQLite(db *sql.DB) error {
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
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	// Incremental migration for databases created before the source column.
	var gotSource int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='source'`).Scan(&gotSource)
	if gotSource == 0 {
		if _, err := db.Exec(`ALTER TABLE channels ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'`); err != nil {
			return fmt.Errorf("migrate source column: %w", err)
		}
	}
	// Incremental migration: channels.model_priorities.
	var gotMP int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='model_priorities'`).Scan(&gotMP)
	if gotMP == 0 {
		if _, err := db.Exec(`ALTER TABLE channels ADD COLUMN model_priorities TEXT NOT NULL DEFAULT '{}'`); err != nil {
			return fmt.Errorf("migrate channels.model_priorities: %w", err)
		}
	}

	// Incremental migration: channels.tpm_limit（渠道×模型每分钟请求数上限；
	// 0 = 不限。存量行默认 0，由 config.DefaultTPMLimit 在网关层兜底，
	// 管理台/API 可按渠道覆盖）。
	var gotTPM int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='tpm_limit'`).Scan(&gotTPM)
	if gotTPM == 0 {
		if _, err := db.Exec(`ALTER TABLE channels ADD COLUMN tpm_limit INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("migrate channels.tpm_limit: %w", err)
		}
	}

	// Incremental migration: channels.models.
	var gotModels int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name='models'`).Scan(&gotModels)
	if gotModels == 0 {
		if _, err := db.Exec(`ALTER TABLE channels ADD COLUMN models TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate models column: %w", err)
		}
	}
	// Incremental migration: failure_logs upstream body column.
	var nFB int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('failure_logs') WHERE name='upstream_body'`).Scan(&nFB)
	if nFB == 0 {
		if _, err := db.Exec(`ALTER TABLE failure_logs ADD COLUMN upstream_body TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate failure upstream_body column: %w", err)
		}
	}
	// Incremental migration: request_logs cache token columns.
	for _, col := range []string{"cache_read_tokens", "cache_creation_tokens"} {
		var n int
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name=?`, col).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(`ALTER TABLE request_logs ADD COLUMN ` + col + ` INTEGER NOT NULL DEFAULT 0`); err != nil {
				return fmt.Errorf("migrate %s column: %w", col, err)
			}
		}
	}
	// Incremental migration: request_logs session columns.
	for _, col := range []string{"session_id", "session_name", "client_meta", "request_headers", "upstream_headers"} {
		var n int
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name=?`, col).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(`ALTER TABLE request_logs ADD COLUMN ` + col + ` TEXT NOT NULL DEFAULT ''`); err != nil {
				return fmt.Errorf("migrate request_logs %s column: %w", col, err)
			}
		}
	}
	// 一次性重分类：历史 rate_limited 行按响应文案细分为云端/渠道限流
	// （failure_logs.upstream_body / request_logs.upstream_response_body
	// 含"云端"等云端供应商标记 → rate_limited_cloud，否则 rate_limited_channel）。
	// 幂等：schema_meta 标记 rate_limit_scope_v1。
	var gotScope string
	_ = db.QueryRow(`SELECT value FROM schema_meta WHERE key='rate_limit_scope_v1'`).Scan(&gotScope)
	if gotScope != "done" {
		if _, err := db.Exec(`UPDATE failure_logs SET kind='rate_limited_cloud'
			WHERE kind='rate_limited' AND upstream_body LIKE '%云端%'`); err != nil {
			return fmt.Errorf("reclassify cloud rate limits: %w", err)
		}
		if _, err := db.Exec(`UPDATE failure_logs SET kind='rate_limited_channel'
			WHERE kind='rate_limited'`); err != nil {
			return fmt.Errorf("reclassify channel rate limits: %w", err)
		}
		// 请求日志只存 failure_kind（响应体在 data_units 里，历史行按 kind 粗分：
		// 有上游 429 响应体的记为渠道限流，其余保持原值不动）
		if _, err := db.Exec(`UPDATE request_logs SET failure_kind='rate_limited_channel'
			WHERE failure_kind='rate_limited'`); err != nil {
			return fmt.Errorf("reclassify request rate limits: %w", err)
		}
		_, _ = db.Exec(`INSERT INTO schema_meta(key,value) VALUES('rate_limit_scope_v1','done')
			ON CONFLICT(key) DO UPDATE SET value='done'`)
	}

	// 数据单元压缩列（存量库增量加列；codec=0 原始、csize 为 data 实际字节数）。
	for _, col := range []struct{ name, ddl string }{
		{"codec", `ALTER TABLE data_units ADD COLUMN codec INTEGER NOT NULL DEFAULT 0`},
		{"csize", `ALTER TABLE data_units ADD COLUMN csize INTEGER NOT NULL DEFAULT 0`},
	} {
		var n int
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('data_units') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(col.ddl); err != nil {
				return fmt.Errorf("migrate data_units.%s: %w", col.name, err)
			}
		}
	}

	// Incremental migration: request_logs.failure_kind（结果列简短失败描述）。
	var nFK int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name='failure_kind'`).Scan(&nFK)
	if nFK == 0 {
		if _, err := db.Exec(`ALTER TABLE request_logs ADD COLUMN failure_kind TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate request_logs failure_kind: %w", err)
		}
	}
	// Incremental migration: tokens route_mode column.
	var nRM int
	_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('tokens') WHERE name='route_mode'`).Scan(&nRM)
	if nRM == 0 {
		if _, err := db.Exec(`ALTER TABLE tokens ADD COLUMN route_mode TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate tokens route_mode column: %w", err)
		}
	}
	// Incremental migration: request_logs content columns.
	for _, col := range []string{"request_body", "response_body", "upstream_request_body", "upstream_response_body"} {
		var n int
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('request_logs') WHERE name=?`, col).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(`ALTER TABLE request_logs ADD COLUMN ` + col + ` TEXT NOT NULL DEFAULT ''`); err != nil {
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
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('channels') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(col.ddl); err != nil {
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
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('`+col.table+`') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(col.ddl); err != nil {
				return fmt.Errorf("migrate %s.%s: %w", col.table, col.name, err)
			}
		}
	}
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_channels_pool ON channels(pool_id)`); err != nil {
		return fmt.Errorf("migrate channels pool index: %w", err)
	}
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_tokens_pool ON tokens(pool_id)`); err != nil {
		return fmt.Errorf("migrate tokens pool index: %w", err)
	}

	// 默认池幂等创建 + 历史数据回填（与 server 版迁移语义一致）。
	// ---- 统一代码包新增列/表（只加不删，SQLite 与 MySQL schema 对齐）----
	for _, col := range []struct{ table, name, ddl string }{
		{"request_logs", "agent_nickname", `ALTER TABLE request_logs ADD COLUMN agent_nickname TEXT NOT NULL DEFAULT ''`},
		{"usage_daily_stats", "agent_nickname", `ALTER TABLE usage_daily_stats ADD COLUMN agent_nickname TEXT NOT NULL DEFAULT ''`},
	} {
		var n int
		_ = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('`+col.table+`') WHERE name=?`, col.name).Scan(&n)
		if n == 0 {
			if _, err := db.Exec(col.ddl); err != nil {
				return fmt.Errorf("migrate %s.%s: %w", col.table, col.name, err)
			}
		}
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS agent_relay_tokens (
		id             INTEGER PRIMARY KEY AUTOINCREMENT,
		agent_nickname TEXT NOT NULL UNIQUE,
		relay_token_id INTEGER NOT NULL DEFAULT 0,
		token_prefix   TEXT NOT NULL DEFAULT '',
		secret_cipher  BLOB,
		allowed_models TEXT NOT NULL DEFAULT '',
		base_url       TEXT NOT NULL DEFAULT '',
		status         TEXT NOT NULL DEFAULT 'active',
		created_at     TEXT NOT NULL,
		updated_at     TEXT NOT NULL,
		revoked_at     TEXT
	)`); err != nil {
		return fmt.Errorf("migrate agent_relay_tokens: %w", err)
	}
	if err := ensureDefaultPoolMigrate(db); err != nil {
		return err
	}
	return nil
}

func ensureDefaultPoolMigrate(db *sql.DB) error {
	var id int64
	err := db.QueryRow(`SELECT id FROM pools WHERE is_default=1 ORDER BY id ASC LIMIT 1`).Scan(&id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("migrate default pool: %w", err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		res, ierr := db.Exec(`INSERT INTO pools(name,description,is_default,created_at,updated_at)
			VALUES(?,?,1,?,?)`, DefaultPoolName, "系统默认池（历史渠道/令牌自动归入）", now(), now())
		if ierr != nil {
			return fmt.Errorf("migrate default pool: %w", ierr)
		}
		id, _ = res.LastInsertId()
	}
	if id <= 0 {
		return nil
	}
	if _, err := db.Exec(`UPDATE channels SET pool_id=? WHERE pool_id=0`, id); err != nil {
		return fmt.Errorf("migrate channels.pool_id backfill: %w", err)
	}
	if _, err := db.Exec(`UPDATE tokens SET pool_id=? WHERE pool_id=0`, id); err != nil {
		return fmt.Errorf("migrate tokens.pool_id backfill: %w", err)
	}
	return nil
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }
