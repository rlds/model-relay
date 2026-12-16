package store

import (
	"database/sql"
	"fmt"
	"time"
)

// UsageStat 是「天 × API 令牌 × 渠道 × 实际上游模型」的用量明细聚合行。
//
// 口径：
//   - Model 为**渠道实际发送/返回的模型 id**（request_logs.upstream_model，
//     优先上游响应体自带的真实模型名），不是调用方请求时写的名字；
//   - InputTokens = 未缓存输入 + 缓存读取 + 缓存写入（计费口径）；
//   - CacheReadTokens = 缓存命中（读取）量；CacheCreationTokens = 缓存写入量；
//   - Requests 含成功与失败（失败通常 0 token）；
//   - Day 为 UTC 日期（与请求日志的日期筛选口径一致）。
//
// 令牌 / 渠道 / 模型 三个维度的汇总都在查询时对本明细表 GROUP BY 得到
// （明细每请求只写一行：避免多份聚合行互相不一致，也便于任意组合下钻）。
type UsageStat struct {
	Day                 string `json:"day"` // YYYY-MM-DD (UTC)
	TokenID             int64  `json:"token_id"`
	TokenName           string `json:"token_name"`
	AgentNickname       string `json:"agent_nickname,omitempty"` // 请求时令牌绑定 Agent 快照；空=通用/独立令牌
	ChannelID           int64  `json:"channel_id"`
	ChannelName         string `json:"channel_name"`
	PoolID              int64  `json:"pool_id"`
	PoolName            string `json:"pool_name,omitempty"`
	Model               string `json:"model"` // 实际上游模型
	Requests            int64  `json:"requests"`
	Successes           int64  `json:"successes"`
	Failures            int64  `json:"failures"`
	InputTokens         int64  `json:"input_tokens"`
	OutputTokens        int64  `json:"output_tokens"`
	TotalTokens         int64  `json:"total_tokens"`
	CacheReadTokens     int64  `json:"cache_read_tokens"`
	CacheCreationTokens int64  `json:"cache_creation_tokens"`
	UpdatedAt           string `json:"updated_at"`
}

// UsageTotals 是一组统计行的合计（区间合计 / 每日合计 / 历史总量共用）。
type UsageTotals struct {
	Requests            int64 `json:"requests"`
	Successes           int64 `json:"successes"`
	Failures            int64 `json:"failures"`
	InputTokens         int64 `json:"input_tokens"`
	OutputTokens        int64 `json:"output_tokens"`
	TotalTokens         int64 `json:"total_tokens"`
	CacheReadTokens     int64 `json:"cache_read_tokens"`
	CacheCreationTokens int64 `json:"cache_creation_tokens"`
	Tokens              int64 `json:"tokens"`   // 涉及的不同令牌数
	Channels            int64 `json:"channels"` // 涉及的不同渠道数
	Models              int64 `json:"models"`   // 涉及的不同模型数
}

// usageDay 把请求时间（RFC3339 UTC）转为统计用的本地日期。
// 页面与系统概况都按浏览器/服务器本地日展示，避免 UTC 日界造成“今日”错位。
func usageDay(ts string) string {
	if t, err := time.Parse(time.RFC3339, ts); err == nil {
		return t.Local().Format("2006-01-02")
	}
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		if t, err := time.ParseInLocation(layout, ts, time.Local); err == nil {
			return t.Local().Format("2006-01-02")
		}
	}
	if len(ts) >= 10 {
		return ts[:10]
	}
	return time.Now().Format("2006-01-02")
}

// upsertUsageStatTx 在请求日志写入的同一事务内实时累加用量明细
// （实时记录：每笔请求落库即更新，无批处理延迟）。
func upsertUsageStatTx(tx *dbTx, l *RequestLog) error {
	model := l.UpstreamModel
	if model == "" {
		model = l.RequestedModel
	}
	if model == "" {
		model = "(unknown)"
	}
	ok, failed := 0, 0
	if l.Status == "success" {
		ok = 1
	} else {
		failed = 1
	}
	_, err := tx.Exec(`INSERT INTO usage_daily_stats
		(day,token_id,token_name,agent_nickname,channel_id,channel_name,model,
		 requests,successes,failures,input_tokens,output_tokens,total_tokens,
		 cache_read_tokens,cache_creation_tokens,updated_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(day,token_id,channel_id,model) DO UPDATE SET
		 token_name=CASE WHEN excluded.token_name!='' THEN excluded.token_name ELSE token_name END,
		 agent_nickname=CASE WHEN excluded.agent_nickname!='' THEN excluded.agent_nickname ELSE agent_nickname END,
		 channel_name=CASE WHEN excluded.channel_name!='' THEN excluded.channel_name ELSE channel_name END,
		 requests=requests+excluded.requests,
		 successes=successes+excluded.successes,
		 failures=failures+excluded.failures,
		 input_tokens=input_tokens+excluded.input_tokens,
		 output_tokens=output_tokens+excluded.output_tokens,
		 total_tokens=total_tokens+excluded.total_tokens,
		 cache_read_tokens=cache_read_tokens+excluded.cache_read_tokens,
		 cache_creation_tokens=cache_creation_tokens+excluded.cache_creation_tokens,
		 updated_at=excluded.updated_at`,
		usageDay(l.TS), l.TokenID, l.TokenName, l.AgentNickname, l.ChannelID, l.ChannelName, model,
		1, ok, failed, l.PromptTokens, l.CompletionTokens, l.TotalTokens,
		l.CacheReadTokens, l.CacheCreationTokens, time.Now().UTC().Format(time.RFC3339))
	return err
}

// usageWhere 组装日期/令牌/渠道/模型过滤条件。
func usageWhere(date, from, to string, tokenID, channelID int64, model string) (string, []any, error) {
	var q string
	var args []any
	for _, d := range []string{date, from, to} {
		if d == "" {
			continue
		}
		if _, err := time.Parse("2006-01-02", d); err != nil {
			return "", nil, fmt.Errorf("invalid date %q (want YYYY-MM-DD)", d)
		}
	}
	if date != "" {
		q += ` AND day=?`
		args = append(args, date)
	} else {
		if from != "" {
			q += ` AND day>=?`
			args = append(args, from)
		}
		if to != "" {
			q += ` AND day<=?`
			args = append(args, to)
		}
	}
	if tokenID > 0 {
		q += ` AND token_id=?`
		args = append(args, tokenID)
	}
	if channelID > 0 {
		q += ` AND channel_id=?`
		args = append(args, channelID)
	}
	if model != "" {
		q += ` AND model=?`
		args = append(args, model)
	}
	return q, args, nil
}

// usagePoolClause 按池过滤用量行。用量明细按渠道存储，池维度通过
// channels.pool_id join（子查询）得到；历史 pool_id=0 归入默认池。
func (s *Store) usagePoolClause(poolID []int64) (string, []any) {
	if len(poolID) == 0 || poolID[0] <= 0 {
		return "", nil
	}
	id := poolID[0]
	if def := s.DefaultPoolID(); def > 0 && id == def {
		return ` AND channel_id IN (SELECT id FROM channels WHERE pool_id=? OR pool_id=0)`, []any{id}
	}
	return ` AND channel_id IN (SELECT id FROM channels WHERE pool_id=?)`, []any{id}
}

// usageAggCols 聚合列统一 COALESCE：无匹配行（新库/筛选无数据）时
// SUM/MAX 返回 NULL，直接扫描到 int64/string 会报
// “converting NULL to int64 is unsupported”（用量统计页在空库上必现）。
const usageAggCols = `COALESCE(SUM(requests),0) AS requests,
	COALESCE(SUM(successes),0) AS successes, COALESCE(SUM(failures),0) AS failures,
	COALESCE(SUM(input_tokens),0) AS input_tokens, COALESCE(SUM(output_tokens),0) AS output_tokens,
	COALESCE(SUM(total_tokens),0) AS total_tokens, COALESCE(SUM(cache_read_tokens),0) AS cache_read_tokens,
	COALESCE(SUM(cache_creation_tokens),0) AS cache_creation_tokens,
	COALESCE(MAX(updated_at),'') AS updated_at`

// scanUsageRows 扫描聚合结果：dim 负责把各维度的分组列绑定到结构体
// （返回这些列的 Scan 目标），其余 9 列固定为聚合指标。
func scanUsageRows(rows *sql.Rows, dim func(*UsageStat) []any) ([]*UsageStat, error) {
	defer rows.Close()
	var out []*UsageStat
	for rows.Next() {
		var r UsageStat
		dest := append(dim(&r), &r.Requests, &r.Successes, &r.Failures,
			&r.InputTokens, &r.OutputTokens, &r.TotalTokens,
			&r.CacheReadTokens, &r.CacheCreationTokens, &r.UpdatedAt)
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, &r)
	}
	return out, rows.Err()
}

// UsageByModel 按模型汇总（跨令牌、跨渠道）——「总模型量」。
func (s *Store) UsageByModel(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	rows, err := s.db.Query(`SELECT model, `+usageAggCols+`
		FROM usage_daily_stats WHERE 1=1`+where+`
		GROUP BY model ORDER BY SUM(total_tokens) DESC, model ASC`, args...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any { return []any{&r.Model} })
}

// UsageByTokenModel 按令牌 × 模型汇总（令牌维度；渠道合并）。
func (s *Store) UsageByTokenModel(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	rows, err := s.db.Query(`SELECT token_id, MAX(token_name) AS token_name, model, `+usageAggCols+`
		FROM usage_daily_stats WHERE 1=1`+where+`
		GROUP BY token_id, model ORDER BY SUM(total_tokens) DESC, model ASC`, args...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any {
		return []any{&r.TokenID, &r.TokenName, &r.Model}
	})
}

// UsageByChannelModel 按渠道 × 模型汇总（渠道维度；令牌合并）。
func (s *Store) UsageByChannelModel(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	rows, err := s.db.Query(`SELECT channel_id, MAX(channel_name) AS channel_name, model, `+usageAggCols+`
		FROM usage_daily_stats WHERE 1=1`+where+`
		GROUP BY channel_id, model ORDER BY SUM(total_tokens) DESC, model ASC`, args...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any {
		return []any{&r.ChannelID, &r.ChannelName, &r.Model}
	})
}

// UsageByTokenModelChannel 按令牌 × 渠道 × 模型汇总（最细粒度，下钻用）。
func (s *Store) UsageByTokenModelChannel(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	rows, err := s.db.Query(`SELECT token_id, MAX(token_name) AS token_name,
		channel_id, MAX(channel_name) AS channel_name, model, `+usageAggCols+`
		FROM usage_daily_stats WHERE 1=1`+where+`
		GROUP BY token_id, channel_id, model
		ORDER BY SUM(total_tokens) DESC, token_id ASC, channel_id ASC`, args...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any {
		return []any{&r.TokenID, &r.TokenName, &r.ChannelID, &r.ChannelName, &r.Model}
	})
}

// UsageByDayModel 按 天 × 模型 汇总（按日视图的目标内拆分）。
func (s *Store) UsageByDayModel(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	rows, err := s.db.Query(`SELECT day, model, `+usageAggCols+`
		FROM usage_daily_stats WHERE 1=1`+where+`
		GROUP BY day, model ORDER BY day DESC, SUM(total_tokens) DESC`, args...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any { return []any{&r.Day, &r.Model} })
}

// UsageDailyTotals 每天合计（按日统计：所有令牌 × 渠道 × 模型的当天总量）。
func (s *Store) UsageDailyTotals(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	rows, err := s.db.Query(`SELECT day, `+usageAggCols+`
		FROM usage_daily_stats WHERE 1=1`+where+`
		GROUP BY day ORDER BY day DESC`, args...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any { return []any{&r.Day} })
}

// UsageTotals 区间合计（当前查询条件）。
func (s *Store) UsageTotals(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) (*UsageTotals, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	var t UsageTotals
	var updated string
	err = s.db.QueryRow(`SELECT `+usageAggCols+`,
		COUNT(DISTINCT token_id), COUNT(DISTINCT channel_id), COUNT(DISTINCT model)
		FROM usage_daily_stats WHERE 1=1`+where, args...).Scan(
		&t.Requests, &t.Successes, &t.Failures, &t.InputTokens, &t.OutputTokens,
		&t.TotalTokens, &t.CacheReadTokens, &t.CacheCreationTokens, &updated,
		&t.Tokens, &t.Channels, &t.Models)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// UsageByPool 按模型池汇总用量（v4 多模型池）。
// 用量明细按渠道存储，池维度通过 channels.pool_id join；旧 pool_id=0
// 或渠道缺失时归入默认池。可选 poolID 过滤（同样通过渠道归属）。
func (s *Store) UsageByPool(date, from, to string, tokenID, channelID int64, model string, poolID ...int64) ([]*UsageStat, error) {
	where, args, err := usageWhere(date, from, to, tokenID, channelID, model)
	if err != nil {
		return nil, err
	}
	pf, pargs := s.usagePoolClause(poolID)
	where += pf
	args = append(args, pargs...)
	def := s.DefaultPoolID()
	q := `SELECT COALESCE(NULLIF(c.pool_id,0), ?) AS pool_id,
		COALESCE(p.name, '') AS pool_name,
		SUM(u.requests) AS requests, SUM(u.successes) AS successes, SUM(u.failures) AS failures,
		SUM(u.input_tokens) AS input_tokens, SUM(u.output_tokens) AS output_tokens,
		SUM(u.total_tokens) AS total_tokens, SUM(u.cache_read_tokens) AS cache_read_tokens,
		SUM(u.cache_creation_tokens) AS cache_creation_tokens,
		MAX(u.updated_at) AS updated_at
		FROM usage_daily_stats u
		LEFT JOIN channels c ON c.id = u.channel_id
		LEFT JOIN pools p ON p.id = COALESCE(NULLIF(c.pool_id,0), ?)
		WHERE 1=1` + where + `
		GROUP BY pool_id, p.name
		ORDER BY SUM(u.total_tokens) DESC, pool_id ASC`
	rows, err := s.db.Query(q, append([]any{def, def}, args...)...)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any {
		return []any{&r.PoolID, &r.PoolName}
	})
}

// UsageGrandTotals 历史总量（有史以来全部请求，忽略日期条件）。
func (s *Store) UsageGrandTotals() (*UsageTotals, error) {
	var t UsageTotals
	var updated string
	err := s.db.QueryRow(`SELECT `+usageAggCols+`,
		COUNT(DISTINCT token_id), COUNT(DISTINCT channel_id), COUNT(DISTINCT model)
		FROM usage_daily_stats`).Scan(
		&t.Requests, &t.Successes, &t.Failures, &t.InputTokens, &t.OutputTokens,
		&t.TotalTokens, &t.CacheReadTokens, &t.CacheCreationTokens, &updated,
		&t.Tokens, &t.Channels, &t.Models)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// BackfillUsageStats 从存量 request_logs 重建用量明细（幂等，一次性）。
func (s *Store) BackfillUsageStats() {
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='usage_stats_v1'`).Scan(&done)
	if done == "done" {
		return
	}
	// 仅当明细表为空时回填，避免与实时累加重复
	var n int64
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM usage_daily_stats`).Scan(&n)
	if n == 0 {
		_, err := s.db.Exec(`INSERT INTO usage_daily_stats
			(day,token_id,token_name,agent_nickname,channel_id,channel_name,model,
			 requests,successes,failures,input_tokens,output_tokens,total_tokens,
			 cache_read_tokens,cache_creation_tokens,updated_at)
			SELECT substr(ts,1,10) AS day,
			       token_id, MAX(token_name), MAX(agent_nickname),
			       channel_id, MAX(channel_name),
			       CASE WHEN upstream_model='' THEN requested_model ELSE upstream_model END AS model,
			       COUNT(*),
			       SUM(CASE WHEN status='success' THEN 1 ELSE 0 END),
			       SUM(CASE WHEN status='error'   THEN 1 ELSE 0 END),
			       SUM(prompt_tokens), SUM(completion_tokens), SUM(total_tokens),
			       SUM(cache_read_tokens), SUM(cache_creation_tokens),
			       ?
			FROM request_logs
			WHERE ts != ''
			GROUP BY day, token_id, channel_id, model
			ON CONFLICT(day,token_id,channel_id,model) DO NOTHING`,
			time.Now().UTC().Format(time.RFC3339))
		if err != nil {
			return // 回填失败不阻塞启动，下次启动重试
		}
	}
	_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('usage_stats_v1','done')
		ON CONFLICT(key) DO UPDATE SET value='done'`)
}

// ClearUsageStats 清空用量统计（"清空记录"时与请求日志一并用）。
func (s *Store) ClearUsageStats() error {
	_, err := s.db.Exec(`DELETE FROM usage_daily_stats`)
	return err
}

// purgeUsageStats 删除早于 cutoff 日期（YYYY-MM-DD）的统计行。
func (s *Store) purgeUsageStats(cutoffDay string) error {
	_, err := s.db.Exec(`DELETE FROM usage_daily_stats WHERE day < ?`, cutoffDay)
	return err
}

// UsageByAgent 按 Agent 汇总最近 N 天（基于请求时 agent_nickname 快照）。
func (s *Store) UsageByAgent(agent string, days int) ([]*UsageStat, error) {
	if days <= 0 {
		days = 7
	}
	cutoff := time.Now().UTC().AddDate(0, 0, -days+1).Format("2006-01-02")
	rows, err := s.db.Query(`SELECT day, model, `+usageAggCols+`
		FROM usage_daily_stats WHERE agent_nickname=? AND day>=?
		GROUP BY day, model ORDER BY day DESC, SUM(total_tokens) DESC`, agent, cutoff)
	if err != nil {
		return nil, err
	}
	return scanUsageRows(rows, func(r *UsageStat) []any {
		r.AgentNickname = agent
		return []any{&r.Day, &r.Model}
	})
}

// RebuildUsageStatsLocal 一次性把 usage_daily_stats 从 UTC 日期重建为本地日期。
// 历史行由 request_logs 重新聚合；request_logs 与 usage_daily_stats 覆盖范围一致时才执行。
func (s *Store) RebuildUsageStatsLocal() error {
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='usage_stats_local_v1'`).Scan(&done)
	if done == "done" {
		return nil
	}
	var logCount, statCount int64
	var logMin, logMax, statMin, statMax string
	if err := s.db.QueryRow(`SELECT COUNT(*), COALESCE(MIN(substr(ts,1,10)),''), COALESCE(MAX(substr(ts,1,10)),'') FROM request_logs`).
		Scan(&logCount, &logMin, &logMax); err != nil {
		return err
	}
	if err := s.db.QueryRow(`SELECT COUNT(*), COALESCE(MIN(day),''), COALESCE(MAX(day),'') FROM usage_daily_stats`).
		Scan(&statCount, &statMin, &statMax); err != nil {
		return err
	}
	// 日志不覆盖统计范围时不做破坏性重建，避免丢失更早的聚合数据。
	if logCount == 0 || statCount == 0 || logMin > statMin || logMax < statMax {
		return nil
	}

	type usageAgg struct {
		TokenID          int64
		TokenName        string
		AgentNickname    string
		ChannelID        int64
		ChannelName      string
		Model            string
		Requests         int64
		Successes        int64
		Failures         int64
		InputTokens      int64
		OutputTokens     int64
		TotalTokens      int64
		CacheReadTokens  int64
		CacheCreateToken int64
	}
	type usageKey struct {
		Day       string
		TokenID   int64
		ChannelID int64
		Model     string
	}
	rows, err := s.db.Query(`SELECT ts, token_id, token_name, agent_nickname, channel_id, channel_name,
		requested_model, upstream_model, status, prompt_tokens, completion_tokens, total_tokens,
		cache_read_tokens, cache_creation_tokens FROM request_logs`)
	if err != nil {
		return err
	}
	aggs := make(map[usageKey]*usageAgg)
	for rows.Next() {
		var ts, tokenName, agentNickname, channelName, requestedModel, upstreamModel, status string
		var tokenID, channelID, prompt, completion, total, cacheRead, cacheCreate int64
		if err := rows.Scan(&ts, &tokenID, &tokenName, &agentNickname, &channelID, &channelName,
			&requestedModel, &upstreamModel, &status, &prompt, &completion, &total, &cacheRead, &cacheCreate); err != nil {
			rows.Close()
			return err
		}
		model := upstreamModel
		if model == "" {
			model = requestedModel
		}
		if model == "" {
			model = "(unknown)"
		}
		key := usageKey{Day: usageDay(ts), TokenID: tokenID, ChannelID: channelID, Model: model}
		agg := aggs[key]
		if agg == nil {
			agg = &usageAgg{TokenID: tokenID, ChannelID: channelID, Model: model}
			aggs[key] = agg
		}
		if tokenName != "" {
			agg.TokenName = tokenName
		}
		if agentNickname != "" {
			agg.AgentNickname = agentNickname
		}
		if channelName != "" {
			agg.ChannelName = channelName
		}
		agg.Requests++
		if status == "success" {
			agg.Successes++
		} else {
			agg.Failures++
		}
		agg.InputTokens += prompt
		agg.OutputTokens += completion
		agg.TotalTokens += total
		agg.CacheReadTokens += cacheRead
		agg.CacheCreateToken += cacheCreate
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM usage_daily_stats`); err != nil {
		return err
	}
	for key, agg := range aggs {
		if _, err := tx.Exec(`INSERT INTO usage_daily_stats
			(day,token_id,token_name,agent_nickname,channel_id,channel_name,model,
			 requests,successes,failures,input_tokens,output_tokens,total_tokens,
			 cache_read_tokens,cache_creation_tokens,updated_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			key.Day, agg.TokenID, agg.TokenName, agg.AgentNickname, agg.ChannelID, agg.ChannelName, key.Model,
			agg.Requests, agg.Successes, agg.Failures, agg.InputTokens, agg.OutputTokens, agg.TotalTokens,
			agg.CacheReadTokens, agg.CacheCreateToken, time.Now().UTC().Format(time.RFC3339)); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`INSERT INTO schema_meta(key,value) VALUES('usage_stats_local_v1','done')
		ON CONFLICT(key) DO UPDATE SET value='done'`); err != nil {
		return err
	}
	return tx.Commit()
}
