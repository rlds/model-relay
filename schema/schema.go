// Package migrations 提供 model-relay 内嵌 server 后的 MySQL schema（DDL /
// 版本检查）。本包只负责建表与版本校验，不导入旧独立 relay 的 SQLite 数据。
//
// 使用方式（R1 交付）：
//   - 部署/CI 由具备 DDL 权限的账号执行 `go run ./cmd/modelrelay-schema -config ...`；
//   - server 实例启动只调用 Check，缺表/版本不符时 fail fast，不执行 DDL。
//
// 表统一前缀 model_relay_，与 server 现有表隔离。
package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultPoolName 与 store 层保持一致（迁移命令独立于 store 包）。
const DefaultPoolName = "默认模型池"

// Version 当前 schema 版本。任何破坏性字段变更都必须递增并写增量迁移。
const Version = "3"

// VersionKey schema_meta 中记录版本的键。
const VersionKey = "schema_version"

// 迁移互斥锁名：多实例同时执行 DDL 时只允许一个成功。
const migrateLockName = "model_relay_schema_migrate"

// Tables 是 relay 运行时依赖的全部表（Check 用）。
var Tables = []string{
	"model_relay_pools",
	"model_relay_channels",
	"model_relay_channel_models",
	"model_relay_tokens",
	"model_relay_request_logs",
	"model_relay_failure_logs",
	"model_relay_data_units",
	"model_relay_seq_nodes",
	"model_relay_request_seqs",
	"model_relay_usage_daily_stats",
	"model_relay_session_titles",
	"model_relay_scheduler_state",
	"model_relay_scheduler_leases",
	"model_relay_breaker_state",
	"model_relay_rate_limit_state",
	"model_relay_instance_heartbeat",
	"model_relay_schema_meta",
	"agent_relay_tokens",
}

// DDL 是完整的 MySQL 建表语句（幂等 CREATE TABLE IF NOT EXISTS）。
//
// 方言约定（见任务书 §4.3）：
//   - 时间统一 VARCHAR(32) 存 RFC3339 UTC，与 relay 原语义一致；
//   - 内容四段不内联 request_logs，统一走 data_units/seq_nodes/request_seqs；
//   - SHA-256 内容地址使用 BINARY(32)，token key hash 使用 CHAR(64)；
//   - 布尔使用 TINYINT(1)，SQLite INTEGER PRIMARY KEY 全部改为 BIGINT
//     UNSIGNED AUTO_INCREMENT；
//   - 不使用 WITHOUT ROWID/rowid/VACUUM/sqlite_master/pragma。
var DDL = []string{
	// 模型池（v4）。默认池必须存在且唯一：迁移命令与 store 均幂等保证。
	// 历史 channels/tokens 的 pool_id=0 视为默认池，回填为默认池 id。
	`CREATE TABLE IF NOT EXISTS model_relay_pools (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		name VARCHAR(255) NOT NULL,
		description VARCHAR(1024) NOT NULL DEFAULT '',
		is_default TINYINT(1) NOT NULL DEFAULT 0,
		created_at VARCHAR(32) NOT NULL,
		updated_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (id),
		UNIQUE KEY uk_pools_name (name),
		KEY idx_pools_default (is_default)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 上游渠道。source=NULL 表示手工渠道（不能用字符串 "manual"，
	// 否则 uk_channels_source 只允许一个手工渠道）；server:<model_id> 表示
	// 由 server 模型导入。MySQL UNIQUE 允许多个 NULL。
	`CREATE TABLE IF NOT EXISTS model_relay_channels (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		name VARCHAR(255) NOT NULL,
		provider VARCHAR(32) NOT NULL,
		model_name VARCHAR(255) NOT NULL,
		models LONGTEXT NOT NULL,
		aliases LONGTEXT NOT NULL,
		model_priorities LONGTEXT NOT NULL,
		model_capacities LONGTEXT NOT NULL,
		endpoint VARCHAR(1024) NOT NULL DEFAULT '',
		api_key TEXT NOT NULL,
		priority INT NOT NULL DEFAULT 0,
		weight INT NOT NULL DEFAULT 1,
		max_tokens INT NOT NULL DEFAULT 4096,
		context_window INT NOT NULL DEFAULT 0,
		timeout_sec INT NOT NULL DEFAULT 0,
		tpm_limit INT NOT NULL DEFAULT 0,
		enabled TINYINT(1) NOT NULL DEFAULT 1,
		source VARCHAR(255) NULL,
		created_at VARCHAR(32) NOT NULL,
		updated_at VARCHAR(32) NOT NULL,
		pool_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		PRIMARY KEY (id),
		UNIQUE KEY uk_channels_source (source),
		KEY idx_channels_model (model_name),
		KEY idx_channels_pool (pool_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 渠道多模型明细（模型列表为唯一事实来源）。
	`CREATE TABLE IF NOT EXISTS model_relay_channel_models (
		channel_id BIGINT UNSIGNED NOT NULL,
		model VARCHAR(255) NOT NULL,
		priority INT NOT NULL DEFAULT 0,
		created_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (channel_id, model),
		KEY idx_channel (channel_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 下游 API 令牌：只存 SHA-256 hex 哈希。
	`CREATE TABLE IF NOT EXISTS model_relay_tokens (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		name VARCHAR(255) NOT NULL,
		key_hash CHAR(64) NOT NULL,
		key_prefix VARCHAR(64) NOT NULL,
		allowed_models LONGTEXT NOT NULL,
		route_mode VARCHAR(32) NOT NULL DEFAULT '',
		expires_at VARCHAR(32) NOT NULL DEFAULT '',
		enabled TINYINT(1) NOT NULL DEFAULT 1,
		created_at VARCHAR(32) NOT NULL,
		last_used_at VARCHAR(32) NOT NULL DEFAULT '',
		pool_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		PRIMARY KEY (id),
		UNIQUE KEY uk_tokens_hash (key_hash),
		KEY idx_tokens_pool (pool_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 请求日志（内容四段不内联，见 data_units/request_seqs）。
	// request_id 允许 NULL：UNIQUE 允许多个 NULL，避免空 request_id 相互冲突；
	// 应用层写入时用 NULLIF(?, '') 保持空值语义。
	`CREATE TABLE IF NOT EXISTS model_relay_request_logs (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		ts VARCHAR(32) NOT NULL,
		request_id VARCHAR(64) NULL,
		token_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		token_name VARCHAR(255) NOT NULL DEFAULT '',
		agent_nickname VARCHAR(255) NOT NULL DEFAULT '',
		entry VARCHAR(16) NOT NULL,
		requested_model VARCHAR(255) NOT NULL,
		channel_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		channel_name VARCHAR(255) NOT NULL DEFAULT '',
		provider VARCHAR(32) NOT NULL DEFAULT '',
		upstream_model VARCHAR(255) NOT NULL DEFAULT '',
		status VARCHAR(16) NOT NULL,
		http_status INT NOT NULL DEFAULT 0,
		attempts INT NOT NULL DEFAULT 1,
		prompt_tokens INT NOT NULL DEFAULT 0,
		completion_tokens INT NOT NULL DEFAULT 0,
		total_tokens INT NOT NULL DEFAULT 0,
		cache_read_tokens INT NOT NULL DEFAULT 0,
		cache_creation_tokens INT NOT NULL DEFAULT 0,
		duration_ms BIGINT NOT NULL DEFAULT 0,
		stream TINYINT(1) NOT NULL DEFAULT 0,
		error LONGTEXT NOT NULL,
		failure_kind VARCHAR(64) NOT NULL DEFAULT '',
		session_id VARCHAR(255) NOT NULL DEFAULT '',
		session_name VARCHAR(512) NOT NULL DEFAULT '',
		client_meta LONGTEXT NOT NULL,
		request_headers LONGTEXT NOT NULL,
		upstream_headers LONGTEXT NOT NULL,
		PRIMARY KEY (id),
		UNIQUE KEY uk_request_id (request_id),
		KEY idx_ts (ts),
		KEY idx_model (requested_model),
		KEY idx_token (token_id),
		KEY idx_agent (agent_nickname),
		KEY idx_session (session_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 失败/熔断日志。
	`CREATE TABLE IF NOT EXISTS model_relay_failure_logs (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		ts VARCHAR(32) NOT NULL,
		request_id VARCHAR(64) NOT NULL DEFAULT '',
		channel_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		channel_name VARCHAR(255) NOT NULL DEFAULT '',
		provider VARCHAR(32) NOT NULL DEFAULT '',
		upstream_model VARCHAR(255) NOT NULL DEFAULT '',
		kind VARCHAR(32) NOT NULL,
		http_status INT NOT NULL DEFAULT 0,
		detail LONGTEXT NOT NULL,
		upstream_body LONGTEXT NOT NULL,
		PRIMARY KEY (id),
		KEY idx_ts (ts),
		KEY idx_channel (channel_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 内容寻址数据单元：SHA-256(块内容) 主键，LONGBLOB 存 zstd 压缩结果。
	`CREATE TABLE IF NOT EXISTS model_relay_data_units (
		hash BINARY(32) NOT NULL,
		size INT NOT NULL,
		codec TINYINT NOT NULL DEFAULT 0,
		csize INT NOT NULL DEFAULT 0,
		data LONGBLOB NOT NULL,
		created_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (hash)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 单元序列前缀树：节点身份 = (parent_id, unit_hash)。
	`CREATE TABLE IF NOT EXISTS model_relay_seq_nodes (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		parent_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		unit_hash BINARY(32) NOT NULL,
		bytes BIGINT NOT NULL DEFAULT 0,
		PRIMARY KEY (id),
		UNIQUE KEY uk_seq_nodes_parent_unit (parent_id, unit_hash),
		KEY idx_hash (unit_hash)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 每请求每段：前缀树头节点指针。segment 1..4 = 四段内容。
	`CREATE TABLE IF NOT EXISTS model_relay_request_seqs (
		request_id BIGINT UNSIGNED NOT NULL,
		segment TINYINT NOT NULL,
		head_id BIGINT UNSIGNED NOT NULL,
		nchunks INT NOT NULL,
		PRIMARY KEY (request_id, segment),
		KEY idx_head (head_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 用量明细：天 × 令牌 × 渠道 × 实际上游模型。
	// agent_nickname 是请求时令牌绑定 Agent 的快照；主键保持任务书 §4.2 口径。
	`CREATE TABLE IF NOT EXISTS model_relay_usage_daily_stats (
		day VARCHAR(10) NOT NULL,
		token_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		token_name VARCHAR(255) NOT NULL DEFAULT '',
		agent_nickname VARCHAR(255) NOT NULL DEFAULT '',
		channel_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		channel_name VARCHAR(255) NOT NULL DEFAULT '',
		model VARCHAR(255) NOT NULL,
		requests BIGINT NOT NULL DEFAULT 0,
		successes BIGINT NOT NULL DEFAULT 0,
		failures BIGINT NOT NULL DEFAULT 0,
		input_tokens BIGINT NOT NULL DEFAULT 0,
		output_tokens BIGINT NOT NULL DEFAULT 0,
		total_tokens BIGINT NOT NULL DEFAULT 0,
		cache_read_tokens BIGINT NOT NULL DEFAULT 0,
		cache_creation_tokens BIGINT NOT NULL DEFAULT 0,
		updated_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (day, token_id, channel_id, model),
		KEY idx_agent_day (agent_nickname, day),
		KEY idx_token_day (token_id, day),
		KEY idx_day (day),
		KEY idx_channel_day (channel_id, day),
		KEY idx_model_day (model, day)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// 会话标题：session_id='' = 待关联。
	`CREATE TABLE IF NOT EXISTS model_relay_session_titles (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		token_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
		session_id VARCHAR(255) NOT NULL DEFAULT '',
		title LONGTEXT NOT NULL,
		texts LONGTEXT NOT NULL,
		source_log BIGINT UNSIGNED NOT NULL DEFAULT 0,
		created_at VARCHAR(32) NOT NULL,
		updated_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (id),
		UNIQUE KEY uk_token_source (token_id, source_log),
		KEY idx_session (token_id, session_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// ---- §4.2.1 多实例共享状态（active-active），最小 CRUD 由 store 提供，
	// 原子抢占/AIMD/崩溃恢复由 R11 实现。 ----

	`CREATE TABLE IF NOT EXISTS model_relay_scheduler_state (
		channel_id BIGINT UNSIGNED NOT NULL,
		model VARCHAR(255) NOT NULL,
		inflight INT NOT NULL DEFAULT 0,
		limit_ INT NOT NULL DEFAULT 2,
		successes BIGINT NOT NULL DEFAULT 0,
		failures BIGINT NOT NULL DEFAULT 0,
		rate_limited_until VARCHAR(32) NULL,
		last_increase_at VARCHAR(32) NULL,
		updated_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (channel_id, model),
		KEY idx_updated (updated_at)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	`CREATE TABLE IF NOT EXISTS model_relay_scheduler_leases (
		lease_id CHAR(36) NOT NULL,
		channel_id BIGINT UNSIGNED NOT NULL,
		model VARCHAR(255) NOT NULL,
		instance_id VARCHAR(128) NOT NULL,
		acquired_at VARCHAR(32) NOT NULL,
		expires_at VARCHAR(32) NOT NULL,
		released_at VARCHAR(32) NULL,
		PRIMARY KEY (lease_id),
		KEY idx_active (channel_id, model, released_at, expires_at),
		KEY idx_instance (instance_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	`CREATE TABLE IF NOT EXISTS model_relay_breaker_state (
		channel_id BIGINT UNSIGNED NOT NULL,
		model VARCHAR(255) NOT NULL,
		state VARCHAR(16) NOT NULL DEFAULT 'closed',
		consecutive_failures INT NOT NULL DEFAULT 0,
		open_until VARCHAR(32) NULL,
		probe_lease_until VARCHAR(32) NULL,
		updated_at VARCHAR(32) NOT NULL,
		PRIMARY KEY (channel_id, model)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	`CREATE TABLE IF NOT EXISTS model_relay_rate_limit_state (
		channel_id BIGINT UNSIGNED NOT NULL,
		model VARCHAR(255) NOT NULL,
		window_start VARCHAR(32) NOT NULL,
		request_count INT NOT NULL DEFAULT 0,
		limit_ INT NOT NULL DEFAULT 0,
		PRIMARY KEY (channel_id, model, window_start)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	`CREATE TABLE IF NOT EXISTS model_relay_instance_heartbeat (
		instance_id VARCHAR(128) NOT NULL,
		started_at VARCHAR(32) NOT NULL,
		last_seen_at VARCHAR(32) NOT NULL,
		version VARCHAR(64) NOT NULL,
		ready TINYINT(1) NOT NULL DEFAULT 0,
		PRIMARY KEY (instance_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// schema 标记/版本。
	`CREATE TABLE IF NOT EXISTS model_relay_schema_meta (
		` + "`key`" + ` VARCHAR(128) NOT NULL,
		value TEXT NOT NULL,
		PRIMARY KEY (` + "`key`" + `)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,

	// server 模型 → relay 渠道映射（R6 使用；R1 先建表）。

	// Agent → relay token 绑定（R5 使用；R1 先建表）。
	`CREATE TABLE IF NOT EXISTS agent_relay_tokens (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		agent_nickname VARCHAR(255) NOT NULL,
		relay_token_id BIGINT UNSIGNED NOT NULL,
		token_prefix VARCHAR(64) NOT NULL,
		secret_cipher LONGBLOB NOT NULL,
		token_key_id VARCHAR(64) NOT NULL DEFAULT '',
		allowed_models LONGTEXT NULL,
		base_url VARCHAR(512) NOT NULL DEFAULT '',
		status VARCHAR(16) NOT NULL DEFAULT 'active',
		created_at VARCHAR(32) NOT NULL,
		updated_at VARCHAR(32) NOT NULL,
		revoked_at VARCHAR(32) NULL,
		PRIMARY KEY (id),
		UNIQUE KEY uk_agent_relay_token_agent (agent_nickname),
		KEY idx_agent_relay_token_status (status)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
}

// Migrate 执行完整 DDL（幂等）并写入 schema 版本。多实例通过 GET_LOCK 串行。
// 不执行任何 SQLite 迁移、不导入旧数据、不自动 DROP 表。
func Migrate(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("modelrelay migrate: acquire connection: %w", err)
	}
	defer conn.Close()

	locked, err := acquireLock(ctx, conn, migrateLockName, 30)
	if err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("modelrelay migrate: 未获取到 DDL 互斥锁 %q（其他实例正在迁移）", migrateLockName)
	}
	defer releaseLock(context.Background(), conn, migrateLockName)

	for i, stmt := range DDL {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("modelrelay migrate: DDL #%d: %w", i+1, err)
		}
	}
	if err := ensureChannelContextWindow(ctx, conn); err != nil {
		return err
	}
	if err := ensureChannelModelCapacities(ctx, conn); err != nil {
		return err
	}
	// v4 多模型池：为既有库补列、建默认池、回填旧数据（全部幂等）。
	if err := ensureColumn(ctx, conn, "model_relay_channels", "pool_id",
		"ALTER TABLE model_relay_channels ADD COLUMN pool_id BIGINT UNSIGNED NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if err := ensureIndex(ctx, conn, "model_relay_channels", "idx_channels_pool",
		"ALTER TABLE model_relay_channels ADD KEY idx_channels_pool (pool_id)"); err != nil {
		return err
	}
	if err := ensureColumn(ctx, conn, "model_relay_tokens", "pool_id",
		"ALTER TABLE model_relay_tokens ADD COLUMN pool_id BIGINT UNSIGNED NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if err := ensureIndex(ctx, conn, "model_relay_tokens", "idx_tokens_pool",
		"ALTER TABLE model_relay_tokens ADD KEY idx_tokens_pool (pool_id)"); err != nil {
		return err
	}
	defaultPoolID, err := ensureDefaultPool(ctx, conn)
	if err != nil {
		return err
	}
	if err := backfillPoolIDs(ctx, conn, defaultPoolID); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx,
		"INSERT INTO model_relay_schema_meta(`key`,value) VALUES(?,?) "+
			"ON DUPLICATE KEY UPDATE value=VALUES(value)", VersionKey, Version); err != nil {
		return fmt.Errorf("modelrelay migrate: write schema version: %w", err)
	}
	return nil
}

// Check 校验表齐全且 schema 版本匹配；server 启动时调用，失败即 fail fast。
func Check(ctx context.Context, db *sql.DB) error {
	missing, err := MissingTables(ctx, db)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return fmt.Errorf("modelrelay schema 未初始化：缺少表 %s；请先执行 `go run ./cmd/modelrelay-schema -config <config>`",
			strings.Join(missing, ", "))
	}
	v, err := CurrentVersion(ctx, db)
	if err != nil {
		return err
	}
	if v != Version {
		return fmt.Errorf("modelrelay schema 版本不匹配：当前 %q，期望 %q；请执行 schema 迁移命令", v, Version)
	}
	return nil
}

// MissingTables 返回当前 DATABASE() 中缺失的 relay 表。
func MissingTables(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()`)
	if err != nil {
		return nil, fmt.Errorf("modelrelay schema check: %w", err)
	}
	defer rows.Close()
	got := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		got[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var missing []string
	for _, t := range Tables {
		if !got[strings.ToLower(t)] {
			missing = append(missing, t)
		}
	}
	return missing, nil
}

// CurrentVersion 读取 schema_meta 版本；表/键不存在时返回空串与 nil。
func CurrentVersion(ctx context.Context, db *sql.DB) (string, error) {
	var v string
	err := db.QueryRowContext(ctx,
		"SELECT value FROM model_relay_schema_meta WHERE `key`=?", VersionKey).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("modelrelay schema version: %w", err)
	}
	return v, nil
}

func acquireLock(ctx context.Context, conn *sql.Conn, name string, timeoutSec int) (bool, error) {
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", name, timeoutSec).Scan(&got); err != nil {
		return false, fmt.Errorf("modelrelay migrate: GET_LOCK: %w", err)
	}
	return got.Valid && got.Int64 == 1, nil
}

func releaseLock(ctx context.Context, conn *sql.Conn, name string) {
	_, _ = conn.ExecContext(ctx, "SELECT RELEASE_LOCK(?)", name)
}

// ensureChannelContextWindow 为既有 model_relay_channels 补 context_window 列。
// CREATE TABLE IF NOT EXISTS 不会修改已存在表，因此既有库必须显式 ALTER。
func ensureChannelContextWindow(ctx context.Context, conn *sql.Conn) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'model_relay_channels' AND column_name = 'context_window'`).Scan(&count); err != nil {
		return fmt.Errorf("modelrelay migrate: check context_window column: %w", err)
	}
	if count > 0 {
		return nil
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE model_relay_channels ADD COLUMN context_window INT NOT NULL DEFAULT 0 AFTER max_tokens`); err != nil {
		return fmt.Errorf("modelrelay migrate: add context_window column: %w", err)
	}
	return nil
}

// ensureChannelModelCapacities 为既有 model_relay_channels 补 model_capacities 列。
func ensureChannelModelCapacities(ctx context.Context, conn *sql.Conn) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'model_relay_channels' AND column_name = 'model_capacities'`).Scan(&count); err != nil {
		return fmt.Errorf("modelrelay migrate: check model_capacities column: %w", err)
	}
	if count > 0 {
		return nil
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE model_relay_channels ADD COLUMN model_capacities LONGTEXT NOT NULL AFTER model_priorities`); err != nil {
		return fmt.Errorf("modelrelay migrate: add model_capacities column: %w", err)
	}
	return nil
}

// ensureColumn 幂等补列：information_schema 存在则跳过，不 DROP/重建表。
func ensureColumn(ctx context.Context, conn *sql.Conn, table, column, alter string) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns
		WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, table, column).Scan(&count); err != nil {
		return fmt.Errorf("modelrelay migrate: check %s.%s column: %w", table, column, err)
	}
	if count > 0 {
		return nil
	}
	if _, err := conn.ExecContext(ctx, alter); err != nil {
		return fmt.Errorf("modelrelay migrate: add %s.%s column: %w", table, column, err)
	}
	return nil
}

// ensureIndex 幂等建索引。
func ensureIndex(ctx context.Context, conn *sql.Conn, table, index, alter string) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.statistics
		WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?`, table, index).Scan(&count); err != nil {
		return fmt.Errorf("modelrelay migrate: check %s.%s index: %w", table, index, err)
	}
	if count > 0 {
		return nil
	}
	if _, err := conn.ExecContext(ctx, alter); err != nil {
		return fmt.Errorf("modelrelay migrate: add %s.%s index: %w", table, index, err)
	}
	return nil
}

// ensureDefaultPool 幂等创建默认池并返回其 id。
func ensureDefaultPool(ctx context.Context, conn *sql.Conn) (int64, error) {
	tnow := time.Now().UTC().Format(time.RFC3339)
	if _, err := conn.ExecContext(ctx, `INSERT INTO model_relay_pools(name,description,is_default,created_at,updated_at)
		SELECT ?,?,1,?,? FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM model_relay_pools WHERE is_default=1)`,
		DefaultPoolName, "系统默认池（历史渠道/令牌自动归入）", tnow, tnow); err != nil {
		return 0, fmt.Errorf("modelrelay migrate: ensure default pool: %w", err)
	}
	var id int64
	if err := conn.QueryRowContext(ctx, `SELECT id FROM model_relay_pools WHERE is_default=1 ORDER BY id ASC LIMIT 1`).Scan(&id); err != nil {
		return 0, fmt.Errorf("modelrelay migrate: read default pool: %w", err)
	}
	return id, nil
}

// backfillPoolIDs 把历史 pool_id=0 的渠道/令牌归入默认池（幂等）。
func backfillPoolIDs(ctx context.Context, conn *sql.Conn, defaultPoolID int64) error {
	if defaultPoolID <= 0 {
		return nil
	}
	if _, err := conn.ExecContext(ctx,
		`UPDATE model_relay_channels SET pool_id=? WHERE pool_id=0`, defaultPoolID); err != nil {
		return fmt.Errorf("modelrelay migrate: backfill channels.pool_id: %w", err)
	}
	if _, err := conn.ExecContext(ctx,
		`UPDATE model_relay_tokens SET pool_id=? WHERE pool_id=0`, defaultPoolID); err != nil {
		return fmt.Errorf("modelrelay migrate: backfill tokens.pool_id: %w", err)
	}
	return nil
}
