package store

// 会话标题关联：捕获调用方（dsh / 其他 harness）自动发起的"会话标题生成"
// 请求，把模型生成的标题关联回它所属的会话，并回填为该会话全部请求行
// 的会话名（标题优先于首条消息摘要）。
//
// 背景：dsh 等客户端会为每个会话单独发一条标题生成请求（system 提示
// "Create a concise title for an AI coding-assistant session…"，user 消息
// 携带该会话近期人类消息的 JSON 数组，响应即生成的标题）。此前中继把
// 这类请求当普通会话处理：标题请求自身形成单例会话且会话名被标题提示
// 词抢占（"Generate the session title from this JSO"），而生成的标题从未
// 被利用。
//
// 数据结构：session_titles 表（token_id + session_id 维度的标题记录，
// session_id='' 表示待关联），见 store.go 迁移。
//
// 关联算法（双向，自动）：
//   - 标题请求入库时登记为待关联，随后在本 token 的近期会话中扫描：
//     每会话取最新 + 最早两个请求体，标题请求携带的人类消息出现在其中
//     即视为命中（原文或 JSON 转义形态包含）；
//   - 未命中则留在待关联队列，后续同 token 请求入库时逐一比对，命中
//     即关联（覆盖"标题请求先于会话首请求到达"的时序）；
//   - 先登记后扫描，杜绝并发漏配。
//
// 生效路径：SessionNameFor 优先返回已关联标题；applySessionTitle 把标题
// 回填到该会话全部历史行的 session_name。

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
)

// ---- 标题请求识别 ----

const (
	// dsh 标题生成请求的固定标记（system 提示 + user 消息前缀）。
	titleSystemMarker = "Create a concise title for an AI coding-assistant session"
	titleUserMarker   = "Generate the session title from this JSON array of human messages"
	// 标题请求体很小（携带的是消息摘要数组）；超大请求中的标记只是
	// 普通对话引用了标题提示词（如本仓库的分析工具代码），不算标题请求。
	titleMaxBody = 16384
	// 标题展示上限（rune），与 40 字符摘要相比标题更短，放宽到 80。
	titleMaxRunes = 80
	// 待关联标题的有效期：超时放弃（会话请求始终未到达）。
	pendingTitleTTL = 48 * time.Hour
)

// ParseTitleRequest 识别并解析调用方的会话标题生成请求：返回其携带的
// 人类消息文本列表（用于会话关联匹配）。结构要求：system（字段或 system
// 角色消息）含标记、user 消息以标记前缀开头且内嵌 [{seq,text}] 数组。
func ParseTitleRequest(body []byte) ([]string, bool) {
	if len(body) == 0 || len(body) > titleMaxBody {
		return nil, false
	}
	if !bytes.Contains(body, []byte(titleSystemMarker)) ||
		!bytes.Contains(body, []byte(titleUserMarker)) {
		return nil, false
	}
	var probe struct {
		System   json.RawMessage `json:"system"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return nil, false
	}
	sysOK := strings.Contains(string(probe.System), titleSystemMarker)
	userOK := false
	var texts []string
	for _, m := range probe.Messages {
		if m.Role == "system" && strings.Contains(string(m.Content), titleSystemMarker) {
			sysOK = true
			continue
		}
		if m.Role != "user" {
			continue
		}
		t := userTextOf(m.Content)
		if !strings.HasPrefix(t, titleUserMarker) {
			continue
		}
		userOK = true
		texts = append(texts, parseTitleTextArray(t)...)
	}
	// Responses 入口：instructions 承载 system 提示，input item 承载 user 文本。
	var respProbe struct {
		Instructions string          `json:"instructions"`
		Input        json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(body, &respProbe); err == nil {
		if strings.Contains(respProbe.Instructions, titleSystemMarker) {
			sysOK = true
		}
		var items []struct {
			Type    string          `json:"type"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		var inputText string
		switch {
		case len(respProbe.Input) > 0 && json.Unmarshal(respProbe.Input, &inputText) == nil:
			if strings.HasPrefix(inputText, titleUserMarker) {
				userOK = true
				texts = append(texts, parseTitleTextArray(inputText)...)
			}
		case len(respProbe.Input) > 0 && json.Unmarshal(respProbe.Input, &items) == nil:
			for _, item := range items {
				if item.Role != "user" || (item.Type != "" && item.Type != "message") {
					continue
				}
				t := responsesContentPlainText(item.Content)
				if !strings.HasPrefix(t, titleUserMarker) {
					continue
				}
				userOK = true
				texts = append(texts, parseTitleTextArray(t)...)
			}
		}
	}
	if !sysOK || !userOK || len(texts) == 0 {
		return nil, false
	}
	return texts, true
}

// parseTitleTextArray 从 "…messages:\n[{seq,text},…]" 文本中提取数组。
func parseTitleTextArray(s string) []string {
	i := strings.Index(s, "[")
	if i < 0 {
		return nil
	}
	arrJSON := s[i:]
	var arr []struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(arrJSON), &arr); err != nil {
		// 数组后可能还有尾随文本：截到最后一个 ']' 重试
		if j := strings.LastIndex(arrJSON, "]"); j > i {
			_ = json.Unmarshal([]byte(arrJSON[:j+1]), &arr)
		}
	}
	var out []string
	for _, a := range arr {
		if t := strings.TrimSpace(a.Text); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// ExtractTitle 从客户端响应体（JSON 或原样 SSE）提取生成的标题文本。
// entry 为客户端协议（openai | anthropic）。
func ExtractTitle(entry, respBody string) string {
	t := strings.TrimSpace(respBody)
	if t == "" {
		return ""
	}
	var text string
	if strings.HasPrefix(t, "{") {
		text = jsonRespText(entry, t)
	} else {
		text = sseRespText(entry, t)
	}
	return cleanTitle(text)
}

// jsonRespText 解析非流式响应。
func jsonRespText(entry, body string) string {
	if entry == "responses" {
		var ev struct {
			Output []struct {
				Type    string `json:"type"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"output"`
		}
		if err := json.Unmarshal([]byte(body), &ev); err != nil {
			return ""
		}
		var parts []string
		for _, item := range ev.Output {
			if item.Type != "message" {
				continue
			}
			for _, b := range item.Content {
				if b.Type == "output_text" || b.Type == "text" {
					parts = append(parts, b.Text)
				}
			}
		}
		return strings.Join(parts, "")
	}
	if entry == "anthropic" {
		var ev struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal([]byte(body), &ev); err != nil {
			return ""
		}
		var parts []string
		for _, b := range ev.Content {
			if b.Type == "text" {
				parts = append(parts, b.Text)
			}
		}
		return strings.Join(parts, "")
	}
	var ev struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(body), &ev); err != nil || len(ev.Choices) == 0 {
		return ""
	}
	return ev.Choices[0].Message.Content
}

// sseRespText 解析流式（SSE）响应：拼接文本增量。
func sseRespText(entry, body string) string {
	var sb strings.Builder
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		d := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if d == "" || d == "[DONE]" {
			continue
		}
		if entry == "responses" {
			var ev struct {
				Type  string `json:"type"`
				Delta string `json:"delta"`
			}
			if json.Unmarshal([]byte(d), &ev) == nil && ev.Type == "response.output_text.delta" {
				sb.WriteString(ev.Delta)
			}
			continue
		}
		if entry == "anthropic" {
			var ev struct {
				Delta struct {
					Text string `json:"text"`
				} `json:"delta"`
			}
			if json.Unmarshal([]byte(d), &ev) == nil {
				sb.WriteString(ev.Delta.Text)
			}
			continue
		}
		var ev struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(d), &ev) == nil && len(ev.Choices) > 0 {
			sb.WriteString(ev.Choices[0].Delta.Content)
		}
	}
	return sb.String()
}

// titleWrapChars 标题外围包裹字符（成对出现时剥离）。
var titleWrapChars = "`*\"'「」『』“”‘’《》"

// cleanTitle 规整标题：取首个非空行、剥包裹符号、压平空白、限长。
func cleanTitle(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	s = strings.TrimSpace(s)
	r := []rune(s)
	for len(r) >= 2 {
		first, last := string(r[0]), string(r[len(r)-1])
		if strings.Contains(titleWrapChars, first) && first == last {
			r = r[1 : len(r)-1]
			continue
		}
		break
	}
	s = strings.TrimSpace(string(r))
	s = strings.Join(strings.Fields(s), " ")
	if s == "" {
		return ""
	}
	if r = []rune(s); len(r) > titleMaxRunes {
		s = string(r[:titleMaxRunes])
	}
	return s
}

// ---- 会话匹配 ----

// titleTextIn 判断 text 是否出现在 body 中：原文包含，或以 JSON 字符串
// 转义形态包含（消息体是 JSON，文本值会被转义）。过短文本噪声大不参与。
func titleTextIn(body, text string) bool {
	n := len([]rune(text))
	if n < 6 || n > 8192 {
		return false
	}
	if strings.Contains(body, text) {
		return true
	}
	esc, err := json.Marshal(text)
	if err != nil {
		return false
	}
	return strings.Contains(body, string(esc[1:len(esc)-1]))
}

// countTitleTexts 统计 texts 中出现在 body 内的条数（匹配得分）。
func countTitleTexts(body string, texts []string) int {
	n := 0
	for _, t := range texts {
		if titleTextIn(body, t) {
			n++
		}
	}
	return n
}

// loadRequestBody 加载一条请求日志的客户端请求体（segment 1）：
// 单元清单重组，无清单时回退 legacy 列。
func (s *Store) loadRequestBody(id int64) string {
	if body, ok := s.loadSegment(id, segRequestBody); ok {
		return body
	}
	var body string
	_ = s.db.QueryRow(`SELECT request_body FROM request_logs WHERE id=?`, id).Scan(&body)
	return body
}

// loadResponseBody 加载一条请求日志的客户端响应体（segment 2）。
func (s *Store) loadResponseBody(id int64) string {
	if body, ok := s.loadSegment(id, segResponseBody); ok {
		return body
	}
	var body string
	_ = s.db.QueryRow(`SELECT response_body FROM request_logs WHERE id=?`, id).Scan(&body)
	return body
}

// loadSegment 重组单个 segment（字节级还原）；ok=false 表示无序列指针。
// v2：request_seqs 头节点 + seq_nodes 前缀链 + 单元解压；迁移窗口期回退旧清单。
func (s *Store) loadSegment(id int64, seg int) (string, bool) {
	var head int64
	if err := s.db.QueryRow(`SELECT head_id FROM request_seqs
		WHERE request_id=? AND segment=?`, id, seg).Scan(&head); err == nil && head > 0 {
		if body, err := s.loadSeq(head); err == nil {
			return body, body != ""
		}
	}
	rows, err := s.db.Query(`SELECT du.codec, du.data FROM request_units ru
		JOIN data_units du ON du.hash = ru.unit_hash
		WHERE ru.request_id = ? AND ru.segment = ? ORDER BY ru.seq`, id, seg)
	if err != nil {
		return "", false
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var codec int
		var data []byte
		if rows.Scan(&codec, &data) == nil {
			if raw, derr := decodeUnit(codec, data); derr == nil {
				sb.Write(raw)
			}
		}
	}
	return sb.String(), sb.Len() > 0
}

// titleCand 一个候选会话（本 token 近期有记录的会话）。
type titleCand struct {
	session string
	firstID int64
	lastID  int64
}

// titleCandidates 列出 token 近期 limit 个会话（含最早/最新行 id），
// 按 MAX(id) 倒序；excludeSession 为标题请求自身形成的单例会话。
func (s *Store) titleCandidates(tokenID int64, excludeSession string, limit int) []titleCand {
	return s.titleCandidatesScope(tokenID, excludeSession, limit, true)
}

// titleCandidatesScope 取近期会话候选；scoped=false 时不限令牌
// （当前调用方均为 scoped=true：匹配限定令牌，避免跨用户误配）。
func (s *Store) titleCandidatesScope(tokenID int64, excludeSession string, limit int, scoped bool) []titleCand {
	var q string
	var args []any
	if scoped {
		q = `SELECT session_id, MIN(id), MAX(id) FROM request_logs
			WHERE token_id=? AND session_id!='' AND session_id!=?
			GROUP BY session_id ORDER BY MAX(id) DESC LIMIT ?`
		args = []any{tokenID, excludeSession, limit}
	} else {
		q = `SELECT session_id, MIN(id), MAX(id) FROM request_logs
			WHERE session_id!='' AND session_id!=?
			GROUP BY session_id ORDER BY MAX(id) DESC LIMIT ?`
		args = []any{excludeSession, limit}
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []titleCand
	for rows.Next() {
		var c titleCand
		if rows.Scan(&c.session, &c.firstID, &c.lastID) == nil {
			out = append(out, c)
		}
	}
	return out
}

// matchTitleSessions 在本 token 的近期会话中找出包含 texts 的会话：
// 每会话检查最新与最早两个请求体（最新覆盖近期消息，最早覆盖首条消息，
// 覆盖标题请求先于/后于会话请求两种时序）；标题请求体自身（含标记）跳过。
// 返回得分最高者；同分取与 sourceLog 位置最近者。空 = 未命中。
func (s *Store) matchTitleSessions(tokenID, sourceLog int64, excludeSession string, texts []string) string {
	// 先在本令牌近期会话中匹配（最常见），无命中再跨令牌兜底：
	// 以"会话标题准确"为优先，允许换令牌/多用户共享同一会话的场景。
	if sid := s.matchTitleSessionsScoped(tokenID, sourceLog, excludeSession, texts, true); sid != "" {
		return sid
	}
	return s.matchTitleSessionsScoped(tokenID, sourceLog, excludeSession, texts, false)
}

// matchTitleSessionsScoped 在指定范围（是否限定令牌）内按携带文本匹配会话。
func (s *Store) matchTitleSessionsScoped(tokenID, sourceLog int64, excludeSession string, texts []string, scoped bool) string {
	best, bestScore, bestDist := "", 0, int64(1)<<62
	for _, c := range s.titleCandidatesScope(tokenID, excludeSession, 100, scoped) {
		score := 0
		for _, id := range []int64{c.lastID, c.firstID} {
			if c.lastID == c.firstID && id == c.firstID && score > 0 {
				continue // 单行会话只查一次
			}
			body := s.loadRequestBody(id)
			if _, isTitle := ParseTitleRequest([]byte(body)); isTitle {
				continue // 标题请求自身（内嵌携带文本，必假命中）
			}
			if n := countTitleTexts(body, texts); n > score {
				score = n
			}
		}
		if score == 0 {
			continue
		}
		dLast, dFirst := c.lastID-sourceLog, c.firstID-sourceLog
		if dLast < 0 {
			dLast = -dLast
		}
		if dFirst < 0 {
			dFirst = -dFirst
		}
		dist := dLast
		if dFirst < dist {
			dist = dFirst
		}
		if score > bestScore || (score == bestScore && dist < bestDist) {
			best, bestScore, bestDist = c.session, score, dist
		}
	}
	return best
}

// ---- 标题记录表操作 ----

// BackfillSessionTitlesCrossToken 把已关联的会话标题回填到**同会话的
// 所有令牌**行（一次性，幂等）。历史问题：标题按 (令牌,会话) 存储，
// 同一会话换了令牌后新行退回首条消息摘要，导致"会话名与实际不一致"。
func (s *Store) BackfillSessionTitlesCrossToken() {
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='session_titles_crosstoken_v1'`).Scan(&done)
	if done == "done" {
		return
	}
	// 以每个 session_id 的最新标题为准，回填该会话全部请求行
	if _, err := s.db.Exec(`UPDATE request_logs
		SET session_name = (
			SELECT t.title FROM session_titles t
			WHERE t.session_id = request_logs.session_id
			ORDER BY t.updated_at DESC, t.id DESC LIMIT 1
		)
		WHERE session_id != ''
		  AND EXISTS (SELECT 1 FROM session_titles t
		              WHERE t.session_id = request_logs.session_id
		                AND t.title != '' AND t.title != request_logs.session_name)`); err != nil {
		return // 失败下次启动重试
	}
	_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('session_titles_crosstoken_v1','done')
		ON CONFLICT(key) DO UPDATE SET value='done'`)
}

// SessionTitle 返回该会话已关联的标题，最新优先。
//
// 会话是用户对话本身，可能由**多个令牌**发起（例如同一 harness 换了 API
// 令牌继续同一会话，session_id 相同）——标题属于会话而非令牌，因此先按
// (令牌, 会话) 精确命中，命中不到再跨令牌按 session_id 兜底，避免"换令牌
// 后会话名退回首条消息摘要"。
func (s *Store) SessionTitle(tokenID int64, sessionID string) (string, bool) {
	if sessionID == "" {
		return "", false
	}
	var t string
	err := s.db.QueryRow(`SELECT title FROM session_titles
		WHERE token_id=? AND session_id=? ORDER BY id DESC LIMIT 1`, tokenID, sessionID).Scan(&t)
	if err == nil && t != "" {
		return t, true
	}
	err = s.db.QueryRow(`SELECT title FROM session_titles
		WHERE session_id=? ORDER BY updated_at DESC, id DESC LIMIT 1`, sessionID).Scan(&t)
	if err != nil || t == "" {
		return "", false
	}
	return t, true
}

// applySessionTitle 把标题回填为该会话全部请求行的会话名（标题优先于
// 首条消息摘要名；调用方负责已持有标题）。
//
// 回填范围是**整个会话**（所有令牌），因为切换令牌不改变会话本身；
// 同时把该 session_id 的标题记录对齐到最新标题。
func (s *Store) applySessionTitle(tokenID int64, sessionID, title string) {
	if sessionID == "" || title == "" {
		return
	}
	_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE session_id=?`,
		title, sessionID)
}

// pendingTitle 待关联标题（session_titles 中 session_id=” 行的内存镜像）。
type pendingTitle struct {
	rowID   int64
	tokenID int64
	title   string
	texts   []string
	at      time.Time
}

// savePendingTitle 登记待关联标题（DB + 内存）；返回行 id（0=失败）。
// 幂等：同一 source_log 重复登记复用既有行。
func (s *Store) savePendingTitle(tokenID int64, title string, texts []string, sourceLog int64) int64 {
	tj, err := json.Marshal(texts)
	if err != nil {
		return 0
	}
	ts := now()
	if _, err := s.db.Exec(`INSERT INTO session_titles
			(token_id,session_id,title,texts,source_log,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?) ON CONFLICT(token_id, source_log) DO UPDATE SET
			title=excluded.title, texts=excluded.texts, updated_at=excluded.updated_at`,
		tokenID, "", title, string(tj), sourceLog, ts, ts); err != nil {
		return 0
	}
	var id int64
	_ = s.db.QueryRow(`SELECT id FROM session_titles WHERE token_id=? AND source_log=?`,
		tokenID, sourceLog).Scan(&id)
	if id == 0 {
		return 0
	}
	s.pendMu.Lock()
	s.pending = append(s.pending, pendingTitle{rowID: id, tokenID: tokenID, title: title, texts: texts, at: time.Now()})
	s.pendMu.Unlock()
	return id
}

// resolvePendingRow 把待关联标题关联到会话：更新 DB 行、回填会话名、
// 从内存队列移除。dropPending 由调用方在持有 pendMu 的循环里内联完成
// （不可再经 dropPending 二次加锁 → 死锁）。
func (s *Store) resolvePendingRow(rowID, tokenID int64, sessionID, title string) {
	_, _ = s.db.Exec(`UPDATE session_titles SET session_id=?, updated_at=? WHERE id=?`,
		sessionID, now(), rowID)
	s.applySessionTitle(tokenID, sessionID, title)
}

// loadPendingTitles 启动时装载未关联标题（过期行删除）。
func (s *Store) loadPendingTitles() {
	rows, err := s.db.Query(`SELECT id, token_id, title, texts, updated_at FROM session_titles WHERE session_id=''`)
	if err != nil {
		return
	}
	type row struct {
		id, token int64
		title     string
		texts     string
		at        string
	}
	var loaded []row
	for rows.Next() {
		var r row
		if rows.Scan(&r.id, &r.token, &r.title, &r.texts, &r.at) == nil {
			loaded = append(loaded, r)
		}
	}
	rows.Close()
	for _, r := range loaded {
		at, err := time.Parse(time.RFC3339, r.at)
		if err == nil && time.Since(at) > pendingTitleTTL {
			_, _ = s.db.Exec(`DELETE FROM session_titles WHERE id=? AND session_id=''`, r.id)
			continue
		}
		var texts []string
		_ = json.Unmarshal([]byte(r.texts), &texts)
		if len(texts) == 0 {
			continue
		}
		s.pendMu.Lock()
		s.pending = append(s.pending, pendingTitle{rowID: r.id, tokenID: r.token, title: r.title, texts: texts, at: at})
		s.pendMu.Unlock()
	}
}

// hasPending 是否存在待关联标题（快速路径，无锁读近似值）。
func (s *Store) hasPending() bool {
	s.pendMu.Lock()
	n := len(s.pending)
	s.pendMu.Unlock()
	return n > 0
}

// clearPending 清空内存待关联队列（清空记录时随表一并清理）。
func (s *Store) clearPending() {
	s.pendMu.Lock()
	s.pending = nil
	s.pendMu.Unlock()
}

// NotifyRequestLogged 常规请求入库后的标题关联钩子：若存在同调用方的
// 待关联标题，且本请求体包含其携带的人类消息，则立即关联并回填会话名。
// 覆盖"标题请求先于会话首请求到达"的时序。内存比对，无命中零 DB 开销。
func (s *Store) NotifyRequestLogged(tokenID int64, sessionID, body string) {
	if sessionID == "" || body == "" || !s.hasPending() {
		return
	}
	if _, isTitle := ParseTitleRequest([]byte(body)); isTitle {
		return // 标题请求自身（其体内嵌携带文本，必假命中）
	}
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	for i := 0; i < len(s.pending); {
		p := s.pending[i]
		if time.Since(p.at) > pendingTitleTTL {
			_, _ = s.db.Exec(`DELETE FROM session_titles WHERE id=? AND session_id=''`, p.rowID)
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			continue
		}
		// 跨令牌解析：优先级是"会话标题准确"。同一会话可能换令牌继续
		// （甚至不同用户共享同一对话），文本精确包含即视为命中——
		// 标题属于会话本身，不应因调用方令牌变化而丢失。
		if countTitleTexts(body, p.texts) > 0 {
			// 关联命中：更新 DB 行 + 回填会话名（resolvePendingRow 不再
			// 触碰队列，由本循环内联完成移除，避免二次加锁）。
			s.resolvePendingRow(p.rowID, p.tokenID, sessionID, p.title)
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			continue
		}
		i++
	}
}

// ProcessTitleRequest 处理一条已入库的标题生成请求：先登记为待关联
// （杜绝并发漏配），再在本 token 近期会话中匹配携带消息；命中即建立
// 标题关联并回填会话名。未命中留在待关联队列等后续请求。
// 有 body 重组 IO，调用方应异步执行。幂等（source_log 唯一）。
func (s *Store) ProcessTitleRequest(sourceLog, tokenID int64, excludeSession string, texts []string, title string) {
	if title == "" || len(texts) == 0 || tokenID == 0 {
		return
	}
	rowID := s.savePendingTitle(tokenID, title, texts, sourceLog)
	if rowID == 0 {
		return
	}
	if sid := s.matchTitleSessions(tokenID, sourceLog, excludeSession, texts); sid != "" {
		s.resolvePendingRow(rowID, tokenID, sid, title)
	}
}

// TitleRequestLabel 标题生成请求行自身的会话名（区别于真实会话）。
func TitleRequestLabel(title string) string {
	return "标题生成：" + title
}

// MarkTitleRequestRow 把标题生成请求行自身的会话名改为「标题生成：…」。
func (s *Store) MarkTitleRequestRow(logID int64, label string) {
	_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE id=?`, label, logID)
}

// ---- 历史回填 ----

// BackfillSessionTitles 一次性迁移（启动异步执行，幂等）：
//   - 会话名修正 v4：补录新识别的机器前缀（策略变更通知等），
//     重推导被抢占的会话名；
//   - 扫描历史请求中的标题生成请求：改写其行为「标题生成：…」，
//     并按现行规则建立标题关联（找不到目标会话的保留待关联）。
//
// 须在 MigrateRequestBodies 之后执行（经单元重组读取请求体）。
func (s *Store) BackfillSessionTitles() {
	// v4：新增机器前缀后的会话名重推导（一次性）。
	var doneV4 string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='session_name_v4'`).Scan(&doneV4)
	if doneV4 == "" {
		s.fixSessionNames()
		_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('session_name_v4','done')
			ON CONFLICT(key) DO UPDATE SET value='done'`)
	}

	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key='session_titles_v1'`).Scan(&done)
	if done == "done" {
		return
	}

	// 扫描标题请求行：首个内容单元含标记 → 候选（标题请求体都很小，
	// 标记必在首单元内）；候选再全量解析验证。
	candIDs, err := s.scanTitleRequestIDs()
	if err != nil {
		return
	}
	for _, id := range candIDs {
		body := s.loadRequestBody(id)
		texts, ok := ParseTitleRequest([]byte(body))
		if !ok {
			continue
		}
		var meta struct {
			TokenID   int64  `json:"token_id"`
			SessionID string `json:"session_id"`
			Entry     string `json:"entry"`
		}
		_ = s.db.QueryRow(`SELECT token_id, COALESCE(session_id,''), entry FROM request_logs WHERE id=?`, id).
			Scan(&meta.TokenID, &meta.SessionID, &meta.Entry)
		title := ExtractTitle(meta.Entry, s.loadResponseBody(id))
		if title == "" {
			continue
		}
		_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE id=?`, TitleRequestLabel(title), id)
		s.ProcessTitleRequest(id, meta.TokenID, meta.SessionID, texts, title)
	}
	_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES('session_titles_v1','done')
		ON CONFLICT(key) DO UPDATE SET value='done'`)
}

// scanTitleRequestIDs 流式扫描全部请求的首个内容单元，返回含标题标记的
// 请求 id 列表（升序）。v2：从前缀链头节点回溯到根（首个单元）。
func (s *Store) scanTitleRequestIDs() ([]int64, error) {
	rows, err := s.db.Query(`WITH RECURSIVE up(req, id, parent_id, unit_hash) AS (
			SELECT rs.request_id, n.id, n.parent_id, n.unit_hash
			FROM request_seqs rs JOIN seq_nodes n ON n.id = rs.head_id
			WHERE rs.segment = ?
			UNION ALL
			SELECT u.req, n.id, n.parent_id, n.unit_hash
			FROM seq_nodes n JOIN up u ON n.id = u.parent_id
		)
		SELECT u.req, du.codec, du.data
		FROM up u JOIN data_units du ON du.hash = u.unit_hash
		WHERE u.parent_id = 0 ORDER BY u.req`, segRequestBody)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		var codec int
		var data []byte
		if rows.Scan(&id, &codec, &data) != nil {
			continue
		}
		raw, derr := decodeUnit(codec, data)
		if derr == nil && bytes.Contains(raw, []byte(titleSystemMarker)) {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}
