package store

import (
	"database/sql"
	"errors"
	"strings"
	"time"
)

// Channel is an upstream model configuration ("渠道", borrowed from one-api).
//
// Provider follows the chess project's llm.Provider semantics:
//   - openai / custom / local  → OpenAI-compatible wire protocol
//     (custom/local must supply endpoint; openai defaults to api.openai.com)
//   - anthropic                → Anthropic wire protocol
type Channel struct {
	ID        int64      `json:"id"`
	Name      string     `json:"name"`
	Provider  string     `json:"provider"` // openai|anthropic|local|custom
	ModelName string     `json:"model_name"`
	Models    StringList `json:"models"`  // extra upstream models served by the same endpoint/key
	Aliases   StringList `json:"aliases"` // extra external model names served by this channel
	// ModelPriorities 模型→优先级（越大越优先）：请求模型未严格命中本渠道
	// 声明（model_name/models/aliases）时的次选依据；同渠道内多模型按此
	// 排序选最优。空 = 全部 0。
	ModelPriorities ModelPriorities `json:"model_priorities,omitempty"`
	// ModelCapacities 按模型登记上下文窗口和最大输出，供管理台与后续同步。
	ModelCapacities ModelCapacities `json:"model_capacities,omitempty"`
	Endpoint        string          `json:"endpoint"`
	APIKey          string          `json:"api_key,omitempty"`
	Priority        int             `json:"priority"` // higher is preferred
	Weight          int             `json:"weight"`   // within same priority layer
	MaxTokens       int             `json:"max_tokens"`
	ContextWindow   int             `json:"context_window"`
	TimeoutSec      int             `json:"timeout_sec"` // 0 = server default
	// TPMLimit 渠道×模型的每分钟最大请求数（TPM 请求配额兜底）：
	// >0 = 生效（默认建议 1：上游按分钟级限流时每模型每分钟一次）；
	// 0 = 不限（由并发槽与 AIMD 自适应单独控制）。
	// 渠道参数，超过默认值的渠道在管理台/API 单独修改。
	TPMLimit int    `json:"tpm_limit"`
	Enabled  bool   `json:"enabled"`
	Source   string `json:"source"` // manual | claude:<file>
	// PoolID 渠道所属模型池；0 = 历史数据，等价于默认池。
	PoolID    int64  `json:"pool_id"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`

	// APIKeySet is derived for admin listings so keys never round-trip.
	APIKeySet bool `json:"api_key_set"`
}

// ErrNotFound is returned when a row does not exist.
var ErrNotFound = errors.New("not found")

const channelCols = `id,name,provider,model_name,models,aliases,model_priorities,model_capacities,endpoint,api_key,priority,weight,max_tokens,context_window,timeout_sec,tpm_limit,enabled,source,created_at,updated_at,pool_id`

func now() string { return time.Now().UTC().Format(time.RFC3339) }

// sourceValue 把 Go 层 Source 映射为 DB 语义：
//   - MySQL："" / "manual" → NULL（source=NULL 表示手工渠道；不能写
//     字符串 "manual"，否则 uk_channels_source 只允许一个手工渠道）；
//   - SQLite：source 列为 NOT NULL DEFAULT 'manual'，手工渠道写 "manual"。
func (s *Store) sourceValue(source string) any {
	if s.db.mysql {
		switch strings.TrimSpace(source) {
		case "", "manual":
			return nil
		default:
			return source
		}
	}
	v := strings.TrimSpace(source)
	if v == "" {
		return "manual"
	}
	return v
}

func scanChannel(row interface{ Scan(...any) error }, redact bool) (*Channel, error) {
	var c Channel
	var enabled int
	var source sql.NullString
	err := row.Scan(&c.ID, &c.Name, &c.Provider, &c.ModelName, &c.Models, &c.Aliases, &c.ModelPriorities, &c.ModelCapacities, &c.Endpoint,
		&c.APIKey, &c.Priority, &c.Weight, &c.MaxTokens, &c.ContextWindow, &c.TimeoutSec, &c.TPMLimit, &enabled, &source,
		&c.CreatedAt, &c.UpdatedAt, &c.PoolID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	c.Enabled = enabled != 0
	// NULL = 手工渠道；对外仍返回 "manual" 保持原 API 语义。
	c.Source = "manual"
	if source.Valid && source.String != "" {
		c.Source = source.String
	}
	c.APIKeySet = c.APIKey != ""
	// 迁移自旧库的行可能存空串，Scan 得到 nil；JSON 序列化会变成 null，
	// 前端对 [] 的假设会炸。统一输出空切片。
	if c.Aliases == nil {
		c.Aliases = StringList{}
	}
	if c.Models == nil {
		c.Models = StringList{}
	}
	if redact {
		c.APIKey = "" // never expose full keys on admin reads
	}
	return &c, nil
}

// normalizePeerModels 让模型列表成为唯一事实来源：
//   - head = 第一个模型（作为兼容字段 model_name，用于旧路由路径）；
//   - Models 去重并保证包含 head；
//   - 所有模型彼此等价（不存在"主模型/上游模型"之分）。
//
// 返回 (head, 去重后的模型列表)。
func normalizePeerModels(models StringList, fallback string) (string, StringList) {
	out := make(StringList, 0, len(models)+1)
	seen := map[string]bool{}
	for _, m := range models {
		m = strings.TrimSpace(m)
		if m == "" || seen[m] {
			continue
		}
		seen[m] = true
		out = append(out, m)
	}
	fb := strings.TrimSpace(fallback)
	if fb != "" && !seen[fb] {
		out = append([]string{fb}, out...)
	}
	head := ""
	if len(out) > 0 {
		head = out[0]
	}
	return head, out
}

// CreateChannel inserts a new channel and returns it with ID set.
func (s *Store) CreateChannel(c *Channel) (*Channel, error) {
	// 模型列表为唯一来源：model_name 取首个模型（兼容字段）
	c.ModelName, c.Models = normalizePeerModels(c.Models, c.ModelName)
	if c.Weight <= 0 {
		c.Weight = 1
	}
	if c.MaxTokens <= 0 {
		c.MaxTokens = 32768 // 输出上限默认：现代模型普遍支持 32K+ 输出
	}
	if c.ContextWindow < 0 {
		c.ContextWindow = 0
	}
	c.CreatedAt, c.UpdatedAt = now(), now()
	if c.Source == "" {
		c.Source = "manual"
	}
	c.PoolID = s.resolvePoolID(c.PoolID)
	res, err := s.db.Exec(
		`INSERT INTO channels(name,provider,model_name,models,aliases,model_priorities,model_capacities,endpoint,api_key,priority,weight,max_tokens,context_window,timeout_sec,tpm_limit,enabled,source,created_at,updated_at,pool_id)
		 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		c.Name, c.Provider, c.ModelName, c.Models, c.Aliases, c.ModelPriorities, c.ModelCapacities, c.Endpoint, c.APIKey,
		c.Priority, c.Weight, c.MaxTokens, c.ContextWindow, c.TimeoutSec, c.TPMLimit, boolInt(c.Enabled), s.sourceValue(c.Source), c.CreatedAt, c.UpdatedAt, c.PoolID)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	// 模型列表 → 同步 channel_models（全部模型等价记录）
	if len(c.Models) > 0 {
		ms := make([]ChannelModel, 0, len(c.Models))
		for _, m := range c.Models {
			ms = append(ms, ChannelModel{Model: m, Priority: c.ModelPriorities[m]})
		}
		_ = s.ReplaceChannelModels(id, ms)
	}
	return s.GetChannel(id)
}

// GetChannel fetches one channel by id (API key redacted).
func (s *Store) GetChannel(id int64) (*Channel, error) {
	c, err := scanChannel(s.db.QueryRow(`SELECT `+channelCols+` FROM channels WHERE id=?`, id), true)
	if err != nil {
		return nil, err
	}
	s.fillChannelModels(c)
	return c, nil
}

// fillChannelModels 把 channel_models 表记录聚合进 Channel.Models（模型名
// 列表）与 ModelPriorities（模型→优先级），作为多模型/模型优先级的
// 唯一数据源；channels.models JSON 列仅作历史兼容、不再读取。
func (s *Store) fillChannelModels(c *Channel) {
	ms, err := s.ListChannelModels(c.ID)
	if err != nil || len(ms) == 0 {
		return
	}
	models := make(StringList, 0, len(ms))
	prios := ModelPriorities{}
	for _, m := range ms {
		models = append(models, m.Model)
		if m.Priority != 0 {
			prios[m.Model] = m.Priority
		}
	}
	c.Models = models
	c.ModelPriorities = prios
}

// ListChannels returns all channels (API keys redacted) for admin listings.
func (s *Store) ListChannels() ([]*Channel, error) {
	return s.listChannels(true)
}

// ListChannelsByPool 返回指定池的渠道（管理台按池筛选）。
func (s *Store) ListChannelsByPool(poolID int64) ([]*Channel, error) {
	return s.listChannelsFiltered(true, poolID)
}

// ListChannelsRaw returns all channels including API keys (relay path).
func (s *Store) ListChannelsRaw() ([]*Channel, error) {
	return s.listChannels(false)
}

// ListChannelsRawByPool 返回指定池的渠道（含密钥，公共请求路由使用）。
// poolID<=0 视为默认池；默认池包含历史 pool_id=0 的数据。
func (s *Store) ListChannelsRawByPool(poolID int64) ([]*Channel, error) {
	return s.listChannelsFiltered(false, poolID)
}

func (s *Store) listChannels(redact bool) ([]*Channel, error) {
	return s.listChannelsFiltered(redact, 0)
}

func (s *Store) listChannelsFiltered(redact bool, poolID int64) ([]*Channel, error) {
	where, args := s.poolFilter(poolID)
	rows, err := s.db.Query(`SELECT `+channelCols+` FROM channels`+where+` ORDER BY priority DESC, id ASC`, args...)
	if err != nil {
		return nil, err
	}
	var out []*Channel
	for rows.Next() {
		c, err := scanChannel(rows, redact)
		if err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, c)
	}
	// 先读完 rows 并释放连接，再做每渠道的模型查询：迭代器持连接期间
	// 嵌套查询会在 MaxOpenConns 并发下形成"持有并等待"的连接池死锁
	// （多用户并发 ≥ 池大小时必现：4 个 goroutine 各持 1 连接且都在
	// fillChannelModels 里等新连接）。
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for _, c := range out {
		s.fillChannelModels(c)
	}
	return out, nil
}

// GetChannelRaw fetches one channel including its API key (internal use,
// e.g. building upstream requests and updates).
func (s *Store) GetChannelRaw(id int64) (*Channel, error) {
	c, err := scanChannel(s.db.QueryRow(`SELECT `+channelCols+` FROM channels WHERE id=?`, id), false)
	if err != nil {
		return nil, err
	}
	s.fillChannelModels(c)
	return c, nil
}

// UpdateChannel saves mutable fields of the channel.
func (s *Store) UpdateChannel(c *Channel) (*Channel, error) {
	if c.Models != nil {
		// 模型列表为唯一来源：model_name 跟随首个模型
		c.ModelName, c.Models = normalizePeerModels(c.Models, c.ModelName)
	}
	if c.Weight <= 0 {
		c.Weight = 1
	}
	if c.MaxTokens <= 0 {
		c.MaxTokens = 32768 // 输出上限默认：现代模型普遍支持 32K+ 输出
	}
	c.UpdatedAt = now()
	c.PoolID = s.resolvePoolID(c.PoolID)
	_, err := s.db.Exec(
		`UPDATE channels SET name=?,provider=?,model_name=?,models=?,aliases=?,model_priorities=?,model_capacities=?,endpoint=?,api_key=?,
		 priority=?,weight=?,max_tokens=?,context_window=?,timeout_sec=?,tpm_limit=?,enabled=?,source=?,updated_at=?,pool_id=? WHERE id=?`,
		c.Name, c.Provider, c.ModelName, c.Models, c.Aliases, c.ModelPriorities, c.ModelCapacities, c.Endpoint, c.APIKey,
		c.Priority, c.Weight, c.MaxTokens, c.ContextWindow, c.TimeoutSec, c.TPMLimit, boolInt(c.Enabled), s.sourceValue(c.Source), c.UpdatedAt, c.PoolID, c.ID)
	if err != nil {
		return nil, err
	}
	// Models 传值（含空切片）= 调用方给整表语义 → 同步多模型记录表；
	// nil = 调用方未触碰模型列表（编辑密钥/开关等）→ 保留现状。
	if c.Models != nil {
		ms := make([]ChannelModel, 0, len(c.Models))
		for _, m := range c.Models {
			ms = append(ms, ChannelModel{Model: m, Priority: c.ModelPriorities[m]})
		}
		if err := s.ReplaceChannelModels(c.ID, ms); err != nil {
			return nil, err
		}
	}
	return s.GetChannel(c.ID)
}

// DeleteChannel removes a channel and its channel_models rows.
// MySQL schema 不建外键（§4.2 只要求索引），因此显式清理明细，保持原
// SQLite ON DELETE CASCADE 语义。
func (s *Store) DeleteChannel(id int64) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	res, err := tx.Exec(`DELETE FROM channels WHERE id=?`, id)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		_ = tx.Rollback()
		return ErrNotFound
	}
	if _, err := tx.Exec(`DELETE FROM channel_models WHERE channel_id=?`, id); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// FindChannelByName resolves a channel by its unique name.
func (s *Store) FindChannelByName(name string) (*Channel, error) {
	return scanChannel(s.db.QueryRow(`SELECT `+channelCols+` FROM channels WHERE name=?`, name), false)
}

// FindChannelByAPIKey 返回使用同一 api_key 的其他渠道（排除 excludeID）。
// 同一密钥即同一上游账号，同一时刻只应保留一份配置（去重约束）。
// 密钥为空（手工未填/已清除）不参与约束。
func (s *Store) FindChannelByAPIKey(apiKey string, excludeID int64) (*Channel, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, ErrNotFound
	}
	return scanChannel(s.db.QueryRow(
		`SELECT `+channelCols+` FROM channels WHERE api_key=? AND id<>? ORDER BY id LIMIT 1`, apiKey, excludeID), true)
}

// FindChannelBySource 按 source 解析渠道（server 模型导入幂等用）。
// source="" / "manual" 对应 DB 的 NULL（手工渠道）。
func (s *Store) FindChannelBySource(source string) (*Channel, error) {
	if s.sourceValue(source) == nil {
		return scanChannel(s.db.QueryRow(`SELECT `+channelCols+` FROM channels WHERE source IS NULL`), false)
	}
	return scanChannel(s.db.QueryRow(`SELECT `+channelCols+` FROM channels WHERE source=?`, source), false)
}

// UpsertChannelByName imports/refreshes a channel identified by name:
// an existing record (any source) is updated in place; otherwise it is
// created. Used by the ~/.claude auto-import to stay idempotent.
// ChannelModel 渠道多模型记录（channel_models 表一行）：渠道支持的一个
// 上游模型及其优先级（越大越优先；仅作为"请求未被严格命中时的次选"依据）。
type ChannelModel struct {
	ChannelID int64  `json:"channel_id"`
	Model     string `json:"model"`
	Priority  int    `json:"priority"`
	CreatedAt string `json:"created_at"`
}

// ListChannelModels 返回渠道的全部多模型记录（priority desc, model asc）。
func (s *Store) ListChannelModels(channelID int64) ([]ChannelModel, error) {
	rows, err := s.db.Query(`SELECT channel_id, model, priority, created_at
		FROM channel_models WHERE channel_id=? ORDER BY priority DESC, model ASC`, channelID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ChannelModel
	for rows.Next() {
		var m ChannelModel
		if err := rows.Scan(&m.ChannelID, &m.Model, &m.Priority, &m.CreatedAt); err == nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

// AddChannelModel 新增一条渠道模型记录；已存在则更新优先级。
func (s *Store) AddChannelModel(m *ChannelModel) error {
	if m.Model == "" {
		return errors.New("model is required")
	}
	if m.CreatedAt == "" {
		m.CreatedAt = now()
	}
	_, err := s.db.Exec(`INSERT INTO channel_models(channel_id, model, priority, created_at)
		VALUES(?,?,?,?)
		ON CONFLICT(channel_id, model) DO UPDATE SET priority=excluded.priority`,
		m.ChannelID, m.Model, m.Priority, m.CreatedAt)
	return err
}

// DeleteChannelModel 删除渠道的一条模型记录。
func (s *Store) DeleteChannelModel(channelID int64, model string) error {
	if _, err := s.db.Exec(`DELETE FROM channel_models WHERE channel_id=? AND model=?`, channelID, model); err != nil {
		return err
	}
	// 删除的是当前 head（兼容字段 model_name）时，顺延到剩余首个模型
	var head string
	_ = s.db.QueryRow(`SELECT model_name FROM channels WHERE id=?`, channelID).Scan(&head)
	if head == model {
		var next string
		// MySQL 表没有隐式 rowid；按优先级/模型名取确定性的下一个 head。
		_ = s.db.QueryRow(`SELECT model FROM channel_models WHERE channel_id=? ORDER BY priority DESC, model ASC LIMIT 1`, channelID).Scan(&next)
		_, _ = s.db.Exec(`UPDATE channels SET model_name=?, updated_at=? WHERE id=?`, next, now(), channelID)
	}
	return nil
}

// ReplaceChannelModels 整体替换渠道的多模型记录（导入/整表保存用）。
func (s *Store) ReplaceChannelModels(channelID int64, models []ChannelModel) error {
	if _, err := s.db.Exec(`DELETE FROM channel_models WHERE channel_id=?`, channelID); err != nil {
		return err
	}
	for i := range models {
		models[i].ChannelID = channelID
		if err := s.AddChannelModel(&models[i]); err != nil {
			return err
		}
	}
	return nil
}

// unionLists 有序并集：a 在前（配置声明优先），b 中 a 没有的追加。
func unionLists(a, b StringList) StringList {
	out := make(StringList, 0, len(a)+len(b))
	seen := map[string]bool{}
	for _, s := range append(append(StringList{}, a...), b...) {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *Store) UpsertChannelByName(c *Channel) (created bool, err error) {
	existing, err := s.FindChannelByName(c.Name)
	if errors.Is(err, ErrNotFound) {
		_, cerr := s.CreateChannel(c)
		return cerr == nil, cerr
	}
	if err != nil {
		return false, err
	}
	existing.Provider = c.Provider
	existing.ModelName = c.ModelName
	// models / aliases / model_priorities 取并集：导入源声明的模型始终保留，
	// 同时不抹掉运行期手工补充的模型（如 claude-opus-5 等 Claude Code 动态
	// 模型 id），否则每次重启自动导入都会让渠道"忘记"它们。
	existing.Models = unionLists(c.Models, existing.Models)
	existing.Aliases = unionLists(c.Aliases, existing.Aliases)
	if len(c.ModelPriorities) > 0 || len(existing.ModelPriorities) == 0 {
		// 配置声明了优先级 → 覆盖合并；配置没声明 → 保留现状
		merged := ModelPriorities{}
		for k, v := range existing.ModelPriorities {
			merged[k] = v
		}
		for k, v := range c.ModelPriorities {
			merged[k] = v
		}
		existing.ModelPriorities = merged
	}
	existing.Endpoint = c.Endpoint
	existing.APIKey = c.APIKey
	existing.Priority = c.Priority
	existing.Weight = c.Weight
	if c.Source != "" {
		existing.Source = c.Source
	}
	if _, err := s.UpdateChannel(existing); err != nil {
		return false, err
	}
	return false, nil
}

// BackfillPeerModels 一次性迁移：把 channels.model_name 补进 channel_models
// （多模型记录表），使"模型列表"成为唯一事实来源、所有模型彼此等价；
// 幂等（schema_meta peer_models_v1）。
func (s *Store) BackfillPeerModels() {
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='peer_models_v1'`).Scan(&done)
	if done == "done" {
		return
	}
	rows, err := s.db.Query(`SELECT id, model_name FROM channels WHERE model_name != ''`)
	if err != nil {
		return
	}
	type pair struct {
		id    int64
		model string
	}
	var items []pair
	for rows.Next() {
		var p pair
		if rows.Scan(&p.id, &p.model) == nil {
			items = append(items, p)
		}
	}
	rows.Close()
	for _, it := range items {
		_, _ = s.db.Exec(`INSERT INTO channel_models(channel_id, model, priority, created_at)
			VALUES(?,?,0,?) ON CONFLICT(channel_id, model) DO NOTHING`, it.id, it.model, now())
	}
	_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('peer_models_v1','done')
		ON CONFLICT(key) DO UPDATE SET value='done'`)
}
