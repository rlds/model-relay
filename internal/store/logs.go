package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// RequestLog is one row per client request handled by the relay.
type RequestLog struct {
	ID                  int64  `json:"id"`
	TS                  string `json:"ts"`
	RequestID           string `json:"request_id"`
	TokenID             int64  `json:"token_id"`
	TokenName           string `json:"token_name"`
	Entry               string `json:"entry"` // openai | anthropic | responses
	RequestedModel      string `json:"requested_model"`
	ChannelID           int64  `json:"channel_id"`
	ChannelName         string `json:"channel_name"`
	Provider            string `json:"provider"`
	UpstreamModel       string `json:"upstream_model"`
	Status              string `json:"status"` // success | error
	HTTPStatus          int    `json:"http_status"`
	Attempts            int    `json:"attempts"`
	PromptTokens        int    `json:"prompt_tokens"`
	CompletionTokens    int    `json:"completion_tokens"`
	TotalTokens         int    `json:"total_tokens"`
	CacheReadTokens     int    `json:"cache_read_tokens"`
	CacheCreationTokens int    `json:"cache_creation_tokens"`
	DurationMS          int64  `json:"duration_ms"`
	Stream              bool   `json:"stream"`
	Error               string `json:"error"`
	// FailureKind 失败类型（timeout/rate_limited/spend_limit/…，
	// 成功为空）：管理台「结果」列据此显示简短中文描述（限流/限费…）。
	FailureKind string `json:"failure_kind,omitempty"`
	// SessionID 会话关联 id：来自调用方显式头 X-Session-Id 或 anthropic
	// metadata.user_id 中的 session 段；空 = 无法关联。
	SessionID string `json:"session_id,omitempty"`
	// SessionName 同一会话（token+session）首条请求的首条用户消息摘要，
	// 组内共享，便于人眼识别会话/任务。
	SessionName string `json:"session_name,omitempty"`
	// ClientMeta 客户端元信息 JSON：user_agent / x_request_id / body_user 等。
	ClientMeta string `json:"client_meta,omitempty"`
	// RequestHeaders 客户端完整请求头 JSON；Authorization/x-api-key 等脱敏。
	RequestHeaders string `json:"request_headers,omitempty"`
	// UpstreamHeaders 实际发往上游的请求头 JSON；API key 脱敏。
	UpstreamHeaders string `json:"upstream_headers,omitempty"`
	// RequestBody is the complete client request JSON.
	RequestBody string `json:"request_body,omitempty"`
	// ResponseBody is the complete response seen by the client: the full
	// response body for non-stream calls, the raw SSE stream for streams.
	// Never truncated. Not returned by list queries (use GetRequestLog).
	ResponseBody string `json:"response_body,omitempty"`
	// UpstreamRequestBody is the complete request actually sent to the
	// upstream (resolved model id, possibly protocol-converted).
	UpstreamRequestBody string `json:"upstream_request_body,omitempty"`
	// UpstreamResponseBody is the complete raw upstream response (body or
	// raw SSE stream), before any conversion to the client dialect.
	UpstreamResponseBody string `json:"upstream_response_body,omitempty"`
}

// FailureLog is one row per failed upstream attempt or breaker transition.
type FailureLog struct {
	ID            int64  `json:"id"`
	TS            string `json:"ts"`
	RequestID     string `json:"request_id"`
	ChannelID     int64  `json:"channel_id"`
	ChannelName   string `json:"channel_name"`
	Provider      string `json:"provider"`
	UpstreamModel string `json:"upstream_model"`
	Kind          string `json:"kind"`
	HTTPStatus    int    `json:"http_status"`
	Detail        string `json:"detail"`
	UpstreamBody  string `json:"upstream_body,omitempty"`
}

// InsertRequestLog stores a request log row. The 4 content segments
// (RequestBody/ResponseBody/UpstreamRequestBody/UpstreamResponseBody) are
// NOT stored inline: they are chunked into content-addressed data_units and
// referenced by an ordered manifest in request_units (dedup across requests;
// GetRequestLog reassembles them byte-exact). Same transaction guarantees
// row+units atomicity.
func (s *Store) InsertRequestLog(l *RequestLog) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	res, err := tx.Exec(`INSERT INTO request_logs
		(ts,request_id,token_id,token_name,entry,requested_model,channel_id,channel_name,provider,upstream_model,
		 status,http_status,attempts,prompt_tokens,completion_tokens,total_tokens,cache_read_tokens,cache_creation_tokens,duration_ms,stream,error,failure_kind,
		 session_id,session_name,client_meta,request_headers,upstream_headers)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		l.TS, l.RequestID, l.TokenID, l.TokenName, l.Entry, l.RequestedModel,
		l.ChannelID, l.ChannelName, l.Provider, l.UpstreamModel,
		l.Status, l.HTTPStatus, l.Attempts, l.PromptTokens, l.CompletionTokens,
		l.TotalTokens, l.CacheReadTokens, l.CacheCreationTokens, l.DurationMS, boolInt(l.Stream), l.Error, l.FailureKind,
		l.SessionID, l.SessionName, l.ClientMeta, l.RequestHeaders, l.UpstreamHeaders)
	if err == nil {
		var id int64
		if id, err = res.LastInsertId(); err == nil {
			l.ID = id
			err = storeRequestUnits(tx, id, [4][]byte{
				[]byte(l.RequestBody), []byte(l.ResponseBody),
				[]byte(l.UpstreamRequestBody), []byte(l.UpstreamResponseBody),
			})
			if err == nil {
				// 实时累加「令牌×渠道×实际模型×天」用量明细（同事务，原子）
				err = upsertUsageStatTx(tx, l)
			}
		}
	}
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// logListCols is the light column set for list queries (no bodies).
const logListCols = `id,ts,request_id,token_id,token_name,entry,requested_model,channel_id,channel_name,provider,upstream_model,
	status,http_status,attempts,prompt_tokens,completion_tokens,total_tokens,cache_read_tokens,cache_creation_tokens,duration_ms,stream,error,failure_kind,
	session_id,session_name,client_meta,request_headers,upstream_headers`

// GetRequestLog returns one log row including the complete request/response
// content. Content segments come from data_units (reassembled byte-exact)
// when a manifest exists; rows stored before the unit refactor fall back to
// the legacy inline columns.
func (s *Store) GetRequestLog(id int64) (*RequestLog, error) {
	row := s.db.QueryRow(`SELECT `+logListCols+`,request_body,response_body,upstream_request_body,upstream_response_body FROM request_logs WHERE id=?`, id)
	var l RequestLog
	var stream int
	err := row.Scan(&l.ID, &l.TS, &l.RequestID, &l.TokenID, &l.TokenName, &l.Entry,
		&l.RequestedModel, &l.ChannelID, &l.ChannelName, &l.Provider, &l.UpstreamModel,
		&l.Status, &l.HTTPStatus, &l.Attempts, &l.PromptTokens, &l.CompletionTokens,
		&l.TotalTokens, &l.CacheReadTokens, &l.CacheCreationTokens, &l.DurationMS, &stream, &l.Error, &l.FailureKind,
		&l.SessionID, &l.SessionName, &l.ClientMeta, &l.RequestHeaders, &l.UpstreamHeaders, &l.RequestBody, &l.ResponseBody,
		&l.UpstreamRequestBody, &l.UpstreamResponseBody)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	l.Stream = stream != 0
	if segs, ok := s.loadRequestContent(id); ok {
		l.RequestBody, l.ResponseBody = segs[0], segs[1]
		l.UpstreamRequestBody, l.UpstreamResponseBody = segs[2], segs[3]
	}
	return &l, nil
}

// RequestLogFilter 是请求日志列表/计数的筛选条件；零值字段表示不筛选。
type RequestLogFilter struct {
	Model     string
	Status    string
	TokenID   int64
	SessionID string
	Date      string // YYYY-MM-DD（UTC 日界，空 = 不限）
}

// requestLogFilter list/count 共用的筛选条件。
func requestLogFilter(f RequestLogFilter) (string, []any) {
	q := ` WHERE 1=1`
	var args []any
	if f.Model != "" {
		q += ` AND requested_model=?`
		args = append(args, f.Model)
	}
	if f.Status != "" {
		q += ` AND status=?`
		args = append(args, f.Status)
	}
	if f.TokenID > 0 {
		q += ` AND token_id=?`
		args = append(args, f.TokenID)
	}
	if f.SessionID != "" {
		q += ` AND session_id=?`
		args = append(args, f.SessionID)
	}
	if f.Date != "" {
		day, err := time.Parse("2006-01-02", f.Date)
		if err != nil {
			return "", nil
		}
		// ts 为 RFC3339 UTC 定长串，字符串比较即时间比较
		from := day.UTC().Format("2006-01-02") + "T00:00:00Z"
		to := day.UTC().AddDate(0, 0, 1).Format("2006-01-02") + "T00:00:00Z"
		q += ` AND ts >= ? AND ts < ?`
		args = append(args, from, to)
	}
	return q, args
}

// CountRequestLogs 按筛选条件统计总条数（分页展示"共 N 条"）。
// date 非法时按无该条件计（与 List 的宽松语义一致）。
func (s *Store) CountRequestLogs(f RequestLogFilter) (int64, error) {
	where, args := requestLogFilter(f)
	var n int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM request_logs`+where, args...).Scan(&n)
	return n, err
}

// ListRequestLogs returns recent logs, newest first, filtered by f.
// date ("YYYY-MM-DD") 只看当天记录；空 = 不限。offset 用于分页。
// Content columns are excluded to keep the list light.
func (s *Store) ListRequestLogs(limit int, f RequestLogFilter, offset int64) ([]*RequestLog, error) {
	where, args := requestLogFilter(f)
	q := `SELECT ` + logListCols + ` FROM request_logs` + where
	if f.Date != "" {
		if _, err := time.Parse("2006-01-02", f.Date); err != nil {
			return nil, fmt.Errorf("invalid date %q (want YYYY-MM-DD)", f.Date)
		}
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	args = append(args, limit, offset)
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*RequestLog
	for rows.Next() {
		var l RequestLog
		var stream int
		if err := rows.Scan(&l.ID, &l.TS, &l.RequestID, &l.TokenID, &l.TokenName, &l.Entry,
			&l.RequestedModel, &l.ChannelID, &l.ChannelName, &l.Provider, &l.UpstreamModel,
			&l.Status, &l.HTTPStatus, &l.Attempts, &l.PromptTokens, &l.CompletionTokens,
			&l.TotalTokens, &l.CacheReadTokens, &l.CacheCreationTokens, &l.DurationMS, &stream, &l.Error, &l.FailureKind,
			&l.SessionID, &l.SessionName, &l.ClientMeta, &l.RequestHeaders, &l.UpstreamHeaders); err != nil {
			return nil, err
		}
		l.Stream = stream != 0
		out = append(out, &l)
	}
	return out, rows.Err()
}

// SessionNameFor 返回该会话（token+session）的共享名称：已关联的会话
// 标题（调用方标题生成请求产物，见 titles.go）优先；否则首条请求由
// firstUserSnippet 生成并回填到既有行，使整组共享同名。
func (s *Store) SessionNameFor(tokenID int64, sessionID, entry, reqBody string) string {
	if sessionID == "" {
		return ""
	}
	// 标题优先：关联后回填覆盖全组，此处主要覆盖"标题关联晚于本组
	// 新行写入"的窗口期。
	if t, ok := s.SessionTitle(tokenID, sessionID); ok {
		return t
	}
	var existing string
	_ = s.db.QueryRow(`SELECT session_name FROM request_logs
		WHERE token_id=? AND session_id=? AND session_name!='' ORDER BY id LIMIT 1`,
		tokenID, sessionID).Scan(&existing)
	name := FirstUserSnippet(entry, []byte(reqBody), 40)
	if existing != "" {
		// 自愈：旧名来自机器注入消息（如策略通知）而本次推导出真实
		// 用户消息 → 整组升级命名。升级完成后 existing 即真实名，
		// 不会再触发 UPDATE。
		if IsInjectedUserText(existing) || hasNamePreamble(existing) {
			if name != "" && !IsInjectedUserText(name) && !hasNamePreamble(name) {
				_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE token_id=? AND session_id=?`,
					name, tokenID, sessionID)
				return name
			}
			if name == "" {
				// 旧名是注入标签且暂无可解析素材：先清空，等标题/后续消息自愈。
				_, _ = s.db.Exec(`UPDATE request_logs SET session_name='' WHERE token_id=? AND session_id=?`,
					tokenID, sessionID)
				return ""
			}
		}
		return existing
	}
	if name == "" {
		return ""
	}
	// 回填同组历史（并发下重复回填无害：同名优先级一致）
	_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE token_id=? AND session_id=? AND session_name=''`,
		name, tokenID, sessionID)
	return name
}

// BackfillDerivedSessions 一次性迁移（启动时异步执行）：把 v1 会话指纹
// （auto-*，取字面首条 user 消息，被机器注入文本抢占）与未分组行重新
// 按 v2 规则推导（跳过机器消息），并同步修正会话名。幂等：处理过的行
// 变为 auto2-* 前缀，再次扫描不会命中。
func (s *Store) BackfillDerivedSessions() {
	// 组 1：v1 auto-*（注意 LIKE 'auto-%' 会命中 auto2-*，需排除）
	type groupKey struct {
		token int64
		sess  string
	}
	var groups []groupKey
	rows, err := s.db.Query(`SELECT DISTINCT token_id, session_id FROM request_logs
		WHERE session_id LIKE 'auto-%' AND session_id NOT LIKE 'auto2-%'`)
	if err == nil {
		for rows.Next() {
			var g groupKey
			if rows.Scan(&g.token, &g.sess) == nil {
				groups = append(groups, g)
			}
		}
		rows.Close()
	}
	for _, g := range groups {
		var entry, body string
		if err := s.db.QueryRow(`SELECT entry, request_body FROM request_logs
			WHERE token_id=? AND session_id=? AND request_body!='' ORDER BY id LIMIT 1`,
			g.token, g.sess).Scan(&entry, &body); err != nil {
			continue
		}
		newID := DeriveSessionID([]byte(body))
		if newID == "" {
			continue
		}
		name := FirstUserSnippet(entry, []byte(body), 40)
		_, _ = s.db.Exec(`UPDATE request_logs SET session_id=?, session_name=? WHERE token_id=? AND session_id=?`,
			newID, name, g.token, g.sess)
	}
	// 组 2：无会话字段的历史行（功能上线前的记录），按行推导归组。
	rows, err = s.db.Query(`SELECT id, token_id, entry, request_body, COALESCE(session_id,'') FROM request_logs
		WHERE (session_id='' OR session_id IS NULL) AND request_body!=''`)
	if err != nil {
		return
	}
	type rowInfo struct {
		id, token int64
		entry     string
		body      string
		session   string
	}
	var orphans []rowInfo
	for rows.Next() {
		var r rowInfo
		if rows.Scan(&r.id, &r.token, &r.entry, &r.body, &r.session) == nil {
			orphans = append(orphans, r)
		}
	}
	rows.Close()
	for _, r := range orphans {
		newID := DeriveSessionID([]byte(r.body))
		if newID == "" {
			continue
		}
		name := FirstUserSnippet(r.entry, []byte(r.body), 40)
		_, _ = s.db.Exec(`UPDATE request_logs SET session_id=?, session_name=? WHERE id=? AND (session_id='' OR session_id IS NULL)`,
			newID, name, r.id)
	}
	// 组 2b（v3）：metadata.user_id 内嵌真实 session_id 的行 —— v2 指纹
	// 是在无显式会话字段时代的降级产物；现在能提取真 id，把 auto2-*/空
	// 会话行统一改挂到真实会话 id（同 token 下归并），并重算会话名。
	var metaRows []rowInfo
	rows, err = s.db.Query(`SELECT id, token_id, entry, request_body FROM request_logs
		WHERE (session_id LIKE 'auto2-%' OR session_id='' OR session_id IS NULL) AND request_body!=''`)
	if err == nil {
		for rows.Next() {
			var r rowInfo
			if rows.Scan(&r.id, &r.token, &r.entry, &r.body) == nil {
				metaRows = append(metaRows, r)
			}
		}
		rows.Close()
	}
	for _, r := range metaRows {
		realID := RealSessionID([]byte(r.body))
		if realID == "" || realID == r.session {
			continue
		}
		name := FirstUserSnippet(r.entry, []byte(r.body), 40)
		_, _ = s.db.Exec(`UPDATE request_logs SET session_id=?, session_name=? WHERE id=?`,
			realID, name, r.id)
	}

	// 组 3：名称修正（一次性，schema_meta 标记防重复）——命名规则升级
	// 后重推导所有已分组行的会话名（机器通知名 / 环境前导段名 → 真实任务名）。
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='session_name_v3'`).Scan(&done)
	if done == "" {
		s.fixSessionNames()
		_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('session_name_v3','done')
			ON CONFLICT(key) DO UPDATE SET value='done'`)
	}
}

// fixSessionNames 重推导所有已分组行的会话名（一次性迁移用）。
// body 读取经 loadRequestBody（单元表重组，legacy 列兜底）：存量 body 已
// 迁入 data_units，直接读 request_body 列会得到空串导致空转。
// 已关联会话标题的行跳过（标题优先，不被摘要名覆盖）。
func (s *Store) fixSessionNames() {
	rows, err := s.db.Query(`SELECT id, token_id, entry, COALESCE(session_id,''), COALESCE(session_name,'')
		FROM request_logs WHERE session_id != '' AND session_id IS NOT NULL`)
	if err != nil {
		return
	}
	type rowInfo struct {
		id, token         int64
		entry, sess, name string
	}
	var rs []rowInfo
	for rows.Next() {
		var r rowInfo
		if rows.Scan(&r.id, &r.token, &r.entry, &r.sess, &r.name) == nil {
			rs = append(rs, r)
		}
	}
	rows.Close()
	for _, r := range rs {
		if _, has := s.SessionTitle(r.token, r.sess); has {
			continue // 标题已关联：标题优先
		}
		body := s.loadRequestBody(r.id)
		if body == "" {
			continue
		}
		newName := FirstUserSnippet(r.entry, []byte(body), 40)
		if newName == r.name {
			continue
		}
		// 旧名是机器文本而新名为空 → 显式清空，不让 <transcript>/
		// <system-reminder> 之类标签继续充当会话名。
		if newName == "" && !IsInjectedUserText(r.name) && !hasNamePreamble(r.name) {
			continue
		}
		_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE id=?`, newName, r.id)
	}
}

// RealSessionID 提取 Claude Code 请求里的真实会话 id：
// metadata.user_id 为内嵌 JSON 字符串（新版）{"device_id":…,"session_id":"<uuid>"}
// 或扁平串（旧版）user_<hex>_account_<uuid>_session_<uuid>；无则返回空。
func RealSessionID(body []byte) string {
	var probe struct {
		Metadata struct {
			UserID string `json:"user_id"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(body, &probe); err != nil || probe.Metadata.UserID == "" {
		return ""
	}
	uid := probe.Metadata.UserID
	var embedded struct {
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal([]byte(uid), &embedded); err == nil && embedded.SessionID != "" {
		return embedded.SessionID
	}
	if m := sessionIDFlatRe.FindStringSubmatch(uid); m != nil {
		return m[1]
	}
	return ""
}

var sessionIDFlatRe = regexp.MustCompile(`session_([0-9a-fA-F-]{8,})`)

// ResponsesSessionID 提取 Responses（Codex 直连）请求的会话标识：
// 优先 prompt_cache_key，其次 client_metadata 里的 conversation/thread/
// session id。无则返回空。
func ResponsesSessionID(body []byte) string {
	var probe struct {
		PromptCacheKey string          `json:"prompt_cache_key"`
		ClientMetadata json.RawMessage `json:"client_metadata"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return ""
	}
	if id := strings.TrimSpace(probe.PromptCacheKey); id != "" {
		return id
	}
	if len(probe.ClientMetadata) == 0 || string(probe.ClientMetadata) == "null" {
		return ""
	}
	var meta map[string]any
	if err := json.Unmarshal(probe.ClientMetadata, &meta); err != nil {
		return ""
	}
	for _, key := range []string{"session_id", "conversation_id", "thread_id", "session"} {
		switch v := meta[key].(type) {
		case string:
			if strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

// DeriveSessionID 会话指纹 v2：首个非机器注入 user 消息 content 原文
// sha256 前 16 hex（前缀 auto2-）。供 api 层与回填共用。
func DeriveSessionID(body []byte) string {
	raw, _, ok := FirstRealUser(body)
	if !ok {
		return ""
	}
	sum := sha256.Sum256(raw)
	return "auto2-" + hex.EncodeToString(sum[:8])
}

// InsertFailureLog stores a failure record.
func (s *Store) InsertFailureLog(l *FailureLog) error {
	if l.TS == "" {
		l.TS = now()
	}
	_, err := s.db.Exec(`INSERT INTO failure_logs
		(ts,request_id,channel_id,channel_name,provider,upstream_model,kind,http_status,detail,upstream_body)
		VALUES(?,?,?,?,?,?,?,?,?,?)`,
		l.TS, l.RequestID, l.ChannelID, l.ChannelName, l.Provider, l.UpstreamModel,
		l.Kind, l.HTTPStatus, l.Detail, l.UpstreamBody)
	return err
}

// failureFilter list/count 共用的故障筛选条件。
func failureFilter(channelID int64) (string, []any) {
	q := ` WHERE 1=1`
	var args []any
	if channelID > 0 {
		q += ` AND channel_id=?`
		args = append(args, channelID)
	}
	return q, args
}

// CountFailureLogs 按渠道筛选统计故障总数（分页展示"共 N 条"）。
func (s *Store) CountFailureLogs(channelID int64) (int64, error) {
	where, args := failureFilter(channelID)
	var n int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM failure_logs`+where, args...).Scan(&n)
	return n, err
}

// ListFailureLogs returns recent failure records, newest first.
func (s *Store) ListFailureLogs(limit int, channelID int64, offset int64) ([]*FailureLog, error) {
	where, args := failureFilter(channelID)
	q := `SELECT id,ts,request_id,channel_id,channel_name,provider,upstream_model,kind,http_status,detail,upstream_body
		FROM failure_logs` + where
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, limit, offset)
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*FailureLog
	for rows.Next() {
		var l FailureLog
		if err := rows.Scan(&l.ID, &l.TS, &l.RequestID, &l.ChannelID, &l.ChannelName,
			&l.Provider, &l.UpstreamModel, &l.Kind, &l.HTTPStatus, &l.Detail, &l.UpstreamBody); err != nil {
			return nil, err
		}
		out = append(out, &l)
	}
	return out, rows.Err()
}

// StatsRow aggregates per-channel outcomes over a time window.
type StatsRow struct {
	ChannelID   int64  `json:"channel_id"`
	ChannelName string `json:"channel_name"`
	PoolID      int64  `json:"pool_id"`
	PoolName    string `json:"pool_name"`
	Requests    int64  `json:"requests"`
	Successes   int64  `json:"successes"`
	Failures    int64  `json:"failures"`
	AvgMS       int64  `json:"avg_ms"`
}

// ChannelStats computes per-channel request/success counts over the last
// `hours` hours from request logs.
func (s *Store) ChannelStats(hours int) ([]*StatsRow, error) {
	return s.ChannelStatsByPool(hours, 0)
}

// ChannelStatsByPool 按渠道统计，并返回渠道所属池维度（多模型池）。
// poolID<=0 = 不按池过滤（保持旧行为）；>0 = 仅统计该池渠道。
// 池维度通过 channel join 得到；历史 pool_id=0 归入默认池，不破坏旧字段。
func (s *Store) ChannelStatsByPool(hours int, poolID int64) ([]*StatsRow, error) {
	if hours <= 0 {
		hours = 24
	}
	def := s.DefaultPoolID()
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour).UTC().Format(time.RFC3339)
	filter := ""
	var args []any
	args = append(args, def, def, cutoff)
	if poolID > 0 {
		filter = ` AND COALESCE(NULLIF(c.pool_id,0), ?) = ?`
		args = append(args, def, poolID)
	}
	rows, err := s.db.Query(`
		SELECT r.channel_id, r.channel_name,
		       COALESCE(NULLIF(c.pool_id,0), ?) AS pool_scope,
		       COALESCE(p.name, '') AS pool_label,
		       COUNT(*)                                AS requests,
		       SUM(CASE WHEN r.status='success' THEN 1 ELSE 0 END) AS successes,
		       SUM(CASE WHEN r.status='error'   THEN 1 ELSE 0 END) AS failures,
		       CAST(AVG(r.duration_ms) AS INTEGER)     AS avg_ms
		FROM request_logs r
		LEFT JOIN channels c ON c.id = r.channel_id
		LEFT JOIN pools p ON p.id = COALESCE(NULLIF(c.pool_id,0), ?)
		WHERE r.ts >= ? AND r.channel_id > 0`+filter+`
		GROUP BY r.channel_id, r.channel_name, pool_scope, pool_label
		ORDER BY requests DESC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*StatsRow
	for rows.Next() {
		var r StatsRow
		if err := rows.Scan(&r.ChannelID, &r.ChannelName, &r.PoolID, &r.PoolName,
			&r.Requests, &r.Successes, &r.Failures, &r.AvgMS); err != nil {
			return nil, err
		}
		out = append(out, &r)
	}
	return out, rows.Err()
}

// ClearRequestLogs 清空请求日志（管理台"清空记录"）。
// 全清语义：序列指针、前缀树节点与数据单元随之整体清空，无需孤儿回收。
// 会话标题记录与待关联队列一并清空。
func (s *Store) ClearRequestLogs() error {
	_ = s.ClearUsageStats() // 统计与记录同清，避免留下无源数据
	if _, err := s.db.Exec(`DELETE FROM request_logs`); err != nil {
		return err
	}
	if _, err := s.db.Exec(`DELETE FROM request_seqs`); err != nil {
		return err
	}
	if _, err := s.db.Exec(`DELETE FROM seq_nodes`); err != nil {
		return err
	}
	if _, err := s.db.Exec(`DELETE FROM data_units`); err != nil {
		return err
	}
	s.clearPending()
	_, err := s.db.Exec(`DELETE FROM session_titles`)
	return err
}

// ClearFailureLogs 清空故障日志。
func (s *Store) ClearFailureLogs() error {
	_, err := s.db.Exec(`DELETE FROM failure_logs`)
	return err
}

// firstUserSnippet 从请求体取首条用户消息文本前 n 字符，作会话名。
// machineUserPrefixes 框架注入的机器消息前缀（小写比较）。dsh / Claude Code
// 会把策略通知、checkpoint、运行时快照、system-reminder 等以 user 角色插在
// 真实用户消息之前，会话命名与会话指纹都必须跳过它们。
var machineUserPrefixes = []string{
	"this is an automatically generated checkpoint",
	"this session is being continued from a previous",
	"this is an automatically generated", // 泛化 checkpoint 变体
	"the approval policy changed",
	// dsh 审批策略变更通知（user 角色注入："The user changed the approval
	// policy from …"），与会话真实任务无关，须跳过命名与指纹
	"the user changed the approval policy",
	"current runtime context",
	"time sampled",
	"<system-reminder>",
	"<runtime_context>",
	"<compacted-summary>",
	"<task-notification>",
	"<transcript>",
	"<ide_opened_file>",
	"<environment_context>",
	// Codex 首轮会把仓库 AGENTS.md 以 user 角色注入；它不是用户任务，
	// 不能作为会话名/会话指纹来源。
	"# agents.md instructions",
	"agents.md instructions for ",
	"caveat:",
	// Claude Code 权限策略模板（sandbox 说明，随转录/上下文注入，
	// 多条记录分段出现：前导句与第 1 阶段说明分别成块）
	"err on the side of blocking",
	"stage 1 does not apply",
}

// IsMachineUserText 判断 user 消息文本是否为框架注入的机器消息。
func IsMachineUserText(s string) bool {
	t := strings.ToLower(strings.TrimSpace(s))
	for _, p := range machineUserPrefixes {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}

// userTextOf 提取一条 user 消息的纯文本（openai 字符串或 anthropic blocks；
// blocks 拼接全部 text 块 —— 机器标签（如 <transcript>）常单独占首块，
// 只取首块会漏掉同消息里的后续内容导致误判）。
func userTextOf(raw json.RawMessage) string {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &blocks) == nil {
			var parts []string
			for _, b := range blocks {
				if b.Type == "text" && b.Text != "" {
					parts = append(parts, b.Text)
				}
			}
			s = strings.Join(parts, "\n")
		}
	}
	return strings.TrimSpace(s)
}

// FirstRealUser 返回首个非机器注入的 user 消息（原始 content JSON 与纯文本）。
// 同时兼容 chat（messages）与 Responses（input item 数组）请求体；全部为
// 机器消息时 ok=false。
func FirstRealUser(body []byte) (raw json.RawMessage, text string, ok bool) {
	var probe struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return nil, "", false
	}
	for _, m := range probe.Messages {
		if m.Role != "user" || len(m.Content) == 0 {
			continue
		}
		s := userTextOf(m.Content)
		if s == "" || IsMachineUserText(s) {
			continue
		}
		return m.Content, s, true
	}
	if len(probe.Input) > 0 && string(probe.Input) != "null" {
		return firstRealResponsesUser(probe.Input)
	}
	return nil, "", false
}

// firstRealResponsesUser 从 Responses input 中取首个真实 user 文本。
func firstRealResponsesUser(input json.RawMessage) (json.RawMessage, string, bool) {
	var one string
	if err := json.Unmarshal(input, &one); err == nil {
		if one == "" || IsMachineUserText(one) {
			return nil, "", false
		}
		b, _ := json.Marshal(one)
		return b, one, true
	}
	var items []struct {
		Type    string          `json:"type"`
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(input, &items); err != nil {
		return nil, "", false
	}
	for _, item := range items {
		if item.Role != "user" || (item.Type != "" && item.Type != "message") || len(item.Content) == 0 {
			continue
		}
		s := responsesContentPlainText(item.Content)
		if s == "" || IsMachineUserText(s) {
			continue
		}
		b, _ := json.Marshal(s)
		return b, s, true
	}
	return nil, "", false
}

// responsesContentPlainText 提取 Responses content（string 或 part 数组）的
// 纯文本；只取文本类 part。
func responsesContentPlainText(raw json.RawMessage) string {
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		return strings.TrimSpace(one)
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return ""
	}
	var texts []string
	for _, p := range parts {
		switch p.Type {
		case "", "text", "input_text", "output_text":
			if p.Text != "" {
				texts = append(texts, p.Text)
			}
		}
	}
	return strings.TrimSpace(strings.Join(texts, "\n"))
}

// namePreamblePrefixes 命名时剥离的环境前导段（子代理任务提示词以
// "You are working in <dir>. …" 开头，真正的任务在后续段落）。仅用于
// 会话命名展示，不影响会话指纹。
var namePreamblePrefixes = []string{
	"you are working in ",
	"you are an ai agent",
}

// hasNamePreamble 判断名称是否仍是环境前导段开头（需升级）。
func hasNamePreamble(s string) bool {
	t := strings.ToLower(strings.TrimSpace(s))
	for _, p := range namePreamblePrefixes {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}

// stripNamePreamble 去掉任务提示词的环境前导段：首段若为环境描述，
// 取空行后的正文作为命名来源。
func stripNamePreamble(s string) string {
	t := strings.ToLower(strings.TrimSpace(s))
	for _, p := range namePreamblePrefixes {
		if !strings.HasPrefix(t, p) {
			continue
		}
		if i := strings.Index(s, "\n\n"); i > 0 {
			return strings.TrimSpace(s[i+2:])
		}
	}
	return s
}

// FirstUserSnippet 返回首个"真实"用户消息的截断摘要（跳过机器注入消息
// 与环境前导段）。goal/task 注入块内没有真实用户文本时，用块内
// Objective/目标 作为兜底名称（不带标签）。全部为机器消息且无目标时返回空。
func FirstUserSnippet(entry string, body []byte, n int) string {
	// Responses：input 为 string 或 item 数组；注入标签同样剥离。
	if entry == "responses" {
		candidate, fallback := nameFromResponsesBody(body)
		if candidate != "" {
			return snippetOf(stripNamePreamble(candidate), n)
		}
		if fallback != "" {
			return snippetOf(fallback, n)
		}
		return ""
	}
	var probe struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return ""
	}
	for _, m := range probe.Messages {
		if m.Role != "user" || len(m.Content) == 0 {
			continue
		}
		candidate, fallback := nameFromUserContent(m.Content)
		if candidate != "" {
			return snippetOf(stripNamePreamble(candidate), n)
		}
		if fallback != "" {
			return snippetOf(fallback, n)
		}
	}
	return ""
}

// RepairInjectedSessionNames 一次性修复被自动注入标签污染的会话名
// （<goal_round>/<task_round>/<runtime_context>/background job 等）。只扫描
// 名称本身是注入内容的会话，按首条可解析请求体重新命名；有会话标题的
// 优先使用标题。幂等：schema_meta.session_name_injected_v1。
func (s *Store) RepairInjectedSessionNames() {
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='session_name_injected_v1'`).Scan(&done)
	if done == "done" {
		return
	}
	type sessKey struct {
		token   int64
		session string
	}
	rows, err := s.db.Query(`SELECT token_id, session_id, MAX(session_name)
		FROM request_logs WHERE session_id!='' GROUP BY token_id, session_id`)
	if err != nil {
		return
	}
	var targets []sessKey
	for rows.Next() {
		var k sessKey
		var name string
		if rows.Scan(&k.token, &k.session, &name) != nil {
			continue
		}
		if IsInjectedUserText(name) || hasNamePreamble(name) {
			targets = append(targets, k)
		}
	}
	rows.Close()
	for _, k := range targets {
		if title, ok := s.SessionTitle(k.token, k.session); ok && strings.TrimSpace(title) != "" {
			_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE token_id=? AND session_id=?`,
				strings.TrimSpace(title), k.token, k.session)
			continue
		}
		// 首条请求可能只有 checkpoint/上下文；最多看前 5 条找命名素材。
		type row struct {
			id    int64
			entry string
		}
		var rs []row
		rr, err := s.db.Query(`SELECT id, entry FROM request_logs
			WHERE token_id=? AND session_id=? ORDER BY id LIMIT 5`, k.token, k.session)
		if err != nil {
			continue
		}
		for rr.Next() {
			var r row
			if rr.Scan(&r.id, &r.entry) == nil {
				rs = append(rs, r)
			}
		}
		rr.Close()
		newName := ""
		for _, r := range rs {
			body := s.loadRequestBody(r.id)
			if body == "" {
				continue
			}
			if n := FirstUserSnippet(r.entry, []byte(body), 40); n != "" {
				newName = n
				break
			}
		}
		_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE token_id=? AND session_id=?`,
			newName, k.token, k.session)
	}
	_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('session_name_injected_v1','done')
		ON CONFLICT(key) DO UPDATE SET value='done'`)
}

// snippetOf 截断为 n 个 rune 并压平换行。
func snippetOf(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		s = string(r[:n])
	}
	return strings.ReplaceAll(s, "\n", " ")
}

// SlotRecentCount 是 24h 渠道×模型维度的展示统计。
type SlotRecentCount struct {
	ChannelID     int64
	Model         string
	Successes     int64
	Failures      int64
	RateLimited   int64
	LastUsedAt    string // 最近一次成功/失败请求时间（UTC RFC3339）
	LastFailureAt string // 最近一次失败请求时间（UTC RFC3339）
}

// RecentSlotCounts 按渠道×上游模型统计成功、失败、限流次数。
// 失败/限流按失败事件计数（含重试尝试），成功按最终请求日志计数。
func (s *Store) RecentSlotCounts(hours int) (map[string]*SlotRecentCount, error) {
	if hours <= 0 {
		hours = 24
	}
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour).UTC().Format(time.RFC3339)
	out := map[string]*SlotRecentCount{}
	get := func(channelID int64, model string) *SlotRecentCount {
		key := fmt.Sprintf("%d|%s", channelID, model)
		if v := out[key]; v != nil {
			return v
		}
		v := &SlotRecentCount{ChannelID: channelID, Model: model}
		out[key] = v
		return v
	}
	// 成功日志的 upstream_model 是上游真实模型（可能带版本后缀），调度槽位
	// 使用 requested_model（用户请求/渠道模型名）；失败日志则记录槽位模型。
	rows, err := s.db.Query(`SELECT channel_id, requested_model, COUNT(*), MAX(ts)
		FROM request_logs WHERE ts >= ? AND status = 'success'
		GROUP BY channel_id, requested_model`, cutoff)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var ch int64
		var model string
		var count int64
		var lastTS string
		if err := rows.Scan(&ch, &model, &count, &lastTS); err != nil {
			rows.Close()
			return nil, err
		}
		item := get(ch, model)
		item.Successes += count
		if lastTS > item.LastUsedAt {
			item.LastUsedAt = lastTS
		}
	}
	rows.Close()
	rows, err = s.db.Query(`SELECT channel_id, upstream_model,
		COUNT(*), SUM(CASE WHEN kind IN ('rate_limited','rate_limited_cloud','rate_limited_channel') THEN 1 ELSE 0 END), MAX(ts)
		FROM failure_logs WHERE ts >= ? GROUP BY channel_id, upstream_model`, cutoff)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var ch int64
		var model string
		var failures, limited int64
		var lastTS string
		if err := rows.Scan(&ch, &model, &failures, &limited, &lastTS); err != nil {
			rows.Close()
			return nil, err
		}
		item := get(ch, model)
		item.Failures += failures
		item.RateLimited += limited
		if lastTS > item.LastUsedAt {
			item.LastUsedAt = lastTS
		}
		if lastTS > item.LastFailureAt {
			item.LastFailureAt = lastTS
		}
	}
	rows.Close()
	return out, rows.Err()
}

// RecentFailureCountsByPool 按池统计 24h 失败事件（用于池状态失败列）。
func (s *Store) RecentFailureCountsByPool(hours int) (map[int64]int64, error) {
	if hours <= 0 {
		hours = 24
	}
	def := s.DefaultPoolID()
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour).UTC().Format(time.RFC3339)
	rows, err := s.db.Query(`SELECT COALESCE(NULLIF(c.pool_id,0), ?) AS pool_id, COUNT(*)
		FROM failure_logs f LEFT JOIN channels c ON c.id = f.channel_id
		WHERE f.ts >= ? AND f.channel_id > 0
		GROUP BY pool_id`, def, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]int64{}
	for rows.Next() {
		var poolID, count int64
		if err := rows.Scan(&poolID, &count); err != nil {
			return nil, err
		}
		out[poolID] = count
	}
	return out, rows.Err()
}

// RecentRequestFailureCountsByPool 按池统计最终失败请求数（request_logs.status=error）。
// 历史无 channel_id 的错误请求归入默认池，避免失败列显示为 0。
func (s *Store) RecentRequestFailureCountsByPool(hours int) (map[int64]int64, error) {
	if hours <= 0 {
		hours = 24
	}
	def := s.DefaultPoolID()
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour).UTC().Format(time.RFC3339)
	rows, err := s.db.Query(`SELECT COALESCE(NULLIF(c.pool_id,0), ?) AS pool_id, COUNT(*)
		FROM request_logs r LEFT JOIN channels c ON c.id = r.channel_id
		WHERE r.ts >= ? AND r.status = 'error'
		GROUP BY pool_id`, def, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]int64{}
	for rows.Next() {
		var poolID, count int64
		if err := rows.Scan(&poolID, &count); err != nil {
			return nil, err
		}
		out[poolID] = count
	}
	return out, rows.Err()
}

// ChannelFailureCount 是近 N 小时按渠道统计的失败事件。
type ChannelFailureCount struct {
	ChannelID    int64
	ChannelName  string
	PoolID       int64
	PoolName     string
	FailureCount int64
}

// RecentChannelFailureCounts 按渠道统计失败事件；用于模型配置统计补齐失败列。
func (s *Store) RecentChannelFailureCounts(hours int) (map[int64]*ChannelFailureCount, error) {
	if hours <= 0 {
		hours = 24
	}
	def := s.DefaultPoolID()
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour).UTC().Format(time.RFC3339)
	rows, err := s.db.Query(`SELECT f.channel_id, COALESCE(c.name,''), COALESCE(NULLIF(c.pool_id,0), ?), COALESCE(p.name,''), COUNT(*)
		FROM failure_logs f
		LEFT JOIN channels c ON c.id = f.channel_id
		LEFT JOIN pools p ON p.id = COALESCE(NULLIF(c.pool_id,0), ?)
		WHERE f.ts >= ? AND f.channel_id > 0
		GROUP BY f.channel_id, c.name, pool_id, p.name`, def, def, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]*ChannelFailureCount{}
	for rows.Next() {
		item := &ChannelFailureCount{}
		if err := rows.Scan(&item.ChannelID, &item.ChannelName, &item.PoolID, &item.PoolName, &item.FailureCount); err != nil {
			return nil, err
		}
		out[item.ChannelID] = item
	}
	return out, rows.Err()
}
