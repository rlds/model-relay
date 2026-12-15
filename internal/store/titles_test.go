package store

import (
	"strings"
	"testing"
	"time"
)

// dshTitleBody 构造一条 dsh 风格的标题生成请求体。
func dshTitleBody(texts ...string) []byte {
	type item struct {
		Seq  int    `json:"seq"`
		Text string `json:"text"`
	}
	arr := make([]item, len(texts))
	for i, t := range texts {
		arr[i] = item{Seq: i + 1, Text: t}
	}
	arrJSON, _ := jsonMarshal(arr)
	sys := "Create a concise title for an AI coding-assistant session from the supplied human messages.\nReturn only the title on one line."
	usr := titleUserMarker + ":\n" + string(arrJSON)
	body := map[string]any{
		"model": "opus5",
		"messages": []map[string]string{
			{"role": "system", "content": sys},
			{"role": "user", "content": usr},
		},
	}
	b, err := jsonMarshal(body)
	if err != nil {
		panic(err)
	}
	return b
}

// openTestStore 打开临时库。
func openTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir() + "/t.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestParseTitleRequest(t *testing.T) {
	// 标准形态
	texts, ok := ParseTitleRequest(dshTitleBody("帮我修复登录超时的bug", "继续上一步"))
	if !ok {
		t.Fatal("standard title request not recognized")
	}
	if len(texts) != 2 || texts[0] != "帮我修复登录超时的bug" {
		t.Fatalf("texts = %v", texts)
	}

	// 标记不符
	if _, ok := ParseTitleRequest([]byte(`{"messages":[{"role":"user","content":"hello"}]}`)); ok {
		t.Fatal("ordinary request misidentified")
	}
	// 超大请求体（引用了标题提示词的普通对话）
	big := dshTitleBody("x")
	padded := []byte(strings.Repeat(" ", titleMaxBody+1) + string(big))
	if _, ok := ParseTitleRequest(padded); ok {
		t.Fatal("oversized body misidentified")
	}
	// system 在顶层 system 字段（anthropic 形态）
	anthBody := map[string]any{
		"model":  "m",
		"system": titleSystemMarker,
		"messages": []map[string]string{
			{"role": "user", "content": titleUserMarker + ":\n" + `[{"seq":1,"text":"hi there"}]`},
		},
	}
	anthJSON, _ := jsonMarshal(anthBody)
	if texts, ok := ParseTitleRequest(anthJSON); !ok || len(texts) != 1 {
		t.Fatalf("anthropic-shape not recognized: %v %v", texts, ok)
	}
}

func TestExtractTitle(t *testing.T) {
	cases := []struct {
		name  string
		entry string
		body  string
		want  string
	}{
		{"openai json", "openai", `{"choices":[{"message":{"content":"修复登录超时"}}]}`, "修复登录超时"},
		{"openai sse", "openai", "data: {\"choices\":[{\"delta\":{\"content\":\"修复\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"登录超时\"}}]}\n\ndata: [DONE]\n\n", "修复登录超时"},
		{"anthropic json", "anthropic", `{"content":[{"type":"text","text":"Go 文件服务器实现"}]}`, "Go 文件服务器实现"},
		{"anthropic sse", "anthropic", "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"端口冲突排查\"}}\n\n", "端口冲突排查"},
		{"quoted", "openai", `{"choices":[{"message":{"content":"\"带引号的标题\""}}]}`, "带引号的标题"},
		{"multiline", "openai", `{"choices":[{"message":{"content":"标题\nsecond line"}}]}`, "标题"},
		{"empty", "openai", `{"choices":[{"message":{"content":""}}]}`, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ExtractTitle(c.entry, c.body); got != c.want {
				t.Fatalf("ExtractTitle = %q, want %q", got, c.want)
			}
		})
	}
}

func TestTitleTextIn(t *testing.T) {
	body := `{"messages":[{"role":"user","content":"排查\n服务新增需求并对，整个服务进行测试排查"}]}`
	if !titleTextIn(body, "排查\n服务新增需求并对，整个服务进行测试排查") {
		t.Fatal("escaped newline text should match")
	}
	if titleTextIn(body, "排查") {
		t.Fatal("too-short text must not match")
	}
	if titleTextIn(body, "") {
		t.Fatal("empty text must not match")
	}
}

// insertLog 插入一条最小请求日志（带单元存储）。
func insertLog(t *testing.T, s *Store, tokenID int64, sessionID, reqBody, respBody string) int64 {
	t.Helper()
	l := &RequestLog{
		TS: time.Now().UTC().Format(time.RFC3339), RequestID: "req-test",
		TokenID: tokenID, Entry: "openai", RequestedModel: "m",
		Status: "success", HTTPStatus: 200, DurationMS: 1,
		RequestBody: reqBody, ResponseBody: respBody,
		SessionID: sessionID,
	}
	if err := s.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
	return l.ID
}

func TestProcessTitleRequestMatchLatest(t *testing.T) {
	s := openTestStore(t)
	// 会话请求先到（seq 17 的人类消息在最新请求体里）
	sid := "sess-a"
	insertLog(t, s, 1, sid,
		`{"messages":[{"role":"user","content":"排查服务新增需求并对，整个服务进行测试排查，检查需求是否完成，修复发现的问题"}]}`, "{}")
	// 标题请求后到
	texts := []string{"排查服务新增需求并对，整个服务进行测试排查，检查需求是否完成，修复发现的问题"}
	titleID := insertLog(t, s, 1, "auto2-x", string(dshTitleBody(texts...)), `{"choices":[{"message":{"content":"服务需求排查与修复"}}]}`)

	s.ProcessTitleRequest(titleID, 1, "auto2-x", texts, "服务需求排查与修复")

	// 会话标题可查
	if tt, ok := s.SessionTitle(1, sid); !ok || tt != "服务需求排查与修复" {
		t.Fatalf("SessionTitle = %q %v", tt, ok)
	}
	// 会话行已回填标题
	var name string
	_ = s.db.QueryRow(`SELECT session_name FROM request_logs WHERE id=?`, 1).Scan(&name)
	if name != "服务需求排查与修复" {
		t.Fatalf("session_name = %q, want title", name)
	}
}

func TestNotifyRequestLoggedPendingMatch(t *testing.T) {
	s := openTestStore(t)
	// 标题请求先到，目标会话尚未出现
	texts := []string{"检查mole前端启动和修改agent配置部分，gateway port默认设置为0的问题排查"}
	titleID := insertLog(t, s, 2, "auto2-y", string(dshTitleBody(texts...)), `{"choices":[{"message":{"content":"排查agent端口冲突问题"}}]}`)
	s.ProcessTitleRequest(titleID, 2, "auto2-y", texts, "排查agent端口冲突问题") // 无目标 → 待关联

	// 目标会话请求后到
	sid := "sess-b"
	newID := insertLog(t, s, 2, sid,
		`{"messages":[{"role":"user","content":"检查mole前端启动和修改agent配置部分，gateway port默认设置为0的问题排查，请修复"}]}`, "{}")
	s.NotifyRequestLogged(2, sid, `{"messages":[{"role":"user","content":"检查mole前端启动和修改agent配置部分，gateway port默认设置为0的问题排查，请修复"}]}`)

	if tt, ok := s.SessionTitle(2, sid); !ok || tt != "排查agent端口冲突问题" {
		t.Fatalf("SessionTitle = %q %v", tt, ok)
	}
	// 待关联队列清空
	if s.hasPending() {
		t.Fatal("pending queue should be empty after resolve")
	}
	// 会话行（含新行）都回填了标题
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM request_logs WHERE token_id=2 AND session_id=? AND session_name=?`,
		sid, "排查agent端口冲突问题").Scan(&n)
	if n != 1 {
		t.Fatalf("titled rows = %d", n)
	}
	_ = newID
}

// TestSessionTitleResolveAcrossTokens：以「会话标题准确」为优先——待关联
// 标题可跨令牌在后续会话请求上命中（同一会话换令牌/多用户共享同一对话）。
func TestSessionTitleResolveAcrossTokens(t *testing.T) {
	s := openTestStore(t)
	texts := []string{"跨令牌的会话消息内容足够长以避免误匹配的文本"}
	titleID := insertLog(t, s, 1, "auto2-z", string(dshTitleBody(texts...)), `{"choices":[{"message":{"content":"令牌一会话"}}]}`)
	s.ProcessTitleRequest(titleID, 1, "auto2-z", texts, "令牌一会话")
	// 另一令牌下的会话收到包含相同携带文本的请求 → 应解析到标题
	insertLog(t, s, 2, "sess-other",
		`{"messages":[{"role":"user","content":"跨令牌的会话消息内容足够长以避免误匹配的文本"}]}`, "{}")
	s.NotifyRequestLogged(2, "sess-other", `{"messages":[{"role":"user","content":"跨令牌的会话消息内容足够长以避免误匹配的文本"}]}`)
	if title, ok := s.SessionTitle(2, "sess-other"); !ok || title != "令牌一会话" {
		t.Fatalf("title should resolve across tokens, got %q ok=%v", title, ok)
	}
}

func TestSessionNameForPrefersTitle(t *testing.T) {
	s := openTestStore(t)
	sid := "sess-c"
	insertLog(t, s, 3, sid, `{"messages":[{"role":"user","content":"原始首条用户消息内容很长很长"}]}`, "{}")
	// 标题关联（直接写表 + 回填）
	_, _ = s.db.Exec(`INSERT INTO session_titles(token_id,session_id,title,source_log,created_at,updated_at)
		VALUES(3,?,?,1,?,?)`, sid, "标题覆盖测试", now(), now())
	s.applySessionTitle(3, sid, "标题覆盖测试")
	// 新请求到达：SessionNameFor 应返回标题而非首条消息摘要
	got := s.SessionNameFor(3, sid, "openai", `{"messages":[{"role":"user","content":"后续消息另一段内容"}]}`)
	if got != "标题覆盖测试" {
		t.Fatalf("SessionNameFor = %q, want title", got)
	}
}

func TestCleanTitleTruncation(t *testing.T) {
	long := strings.Repeat("标", titleMaxRunes+10)
	if got := cleanTitle(long); got != strings.Repeat("标", titleMaxRunes) {
		t.Fatalf("cleanTitle length = %d", len([]rune(got)))
	}
}

// TestTitleOverwriteExisting 新标题覆盖旧标题：同一会话第二次标题生成
// 请求到达后，SessionTitle 与全部会话行的会话名都应更新为最新标题
// （旧标题行保留作审计，读取永远取最新）。
func TestTitleOverwriteExisting(t *testing.T) {
	s := openTestStore(t)
	sid := "sess-ow"
	task1 := "第一阶段的会话任务描述内容，足够长以参与文本匹配"
	task2 := "第二阶段的会话任务描述内容，也足够长可参与匹配"

	// 会话业务请求 + 第一条标题
	insertLog(t, s, 1, sid, `{"messages":[{"role":"user","content":"`+task1+`"}]}`, "{}")
	id1 := insertLog(t, s, 1, "auto2-ow1", string(dshTitleBody(task1)), `{"choices":[{"message":{"content":"旧标题名称"}}]}`)
	s.ProcessTitleRequest(id1, 1, "auto2-ow1", []string{task1}, "旧标题名称")
	if tt, _ := s.SessionTitle(1, sid); tt != "旧标题名称" {
		t.Fatalf("first title = %q", tt)
	}

	// 会话继续：新用户消息入库（新标题请求携带的就是它）
	insertLog(t, s, 1, sid, `{"messages":[{"role":"user","content":"`+task1+`"},{"role":"user","content":"`+task2+`"}]}`, "{}")

	// 第二条标题（新标题请求，携带新消息）
	id2 := insertLog(t, s, 1, "auto2-ow2", string(dshTitleBody(task2)), `{"choices":[{"message":{"content":"新标题名称"}}]}`)
	s.ProcessTitleRequest(id2, 1, "auto2-ow2", []string{task2}, "新标题名称")

	// SessionTitle 取最新
	if tt, ok := s.SessionTitle(1, sid); !ok || tt != "新标题名称" {
		t.Fatalf("SessionTitle = %q %v, want 新标题名称", tt, ok)
	}
	// 全部会话行（含旧标题时代写入的行）都已更新为新标题
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM request_logs WHERE token_id=1 AND session_id=? AND session_name=?`,
		sid, "新标题名称").Scan(&n)
	if n != 2 {
		t.Fatalf("rows with new title = %d, want 2 (all session rows)", n)
	}
	var old int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM request_logs WHERE token_id=1 AND session_id=? AND session_name=?`,
		sid, "旧标题名称").Scan(&old)
	if old != 0 {
		t.Fatalf("rows still on old title = %d, want 0", old)
	}
	// 旧标题行保留（审计），但读取永远取最新
	var rows int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM session_titles WHERE token_id=1 AND session_id=?`, sid).Scan(&rows)
	if rows != 2 {
		t.Fatalf("session_titles rows = %d, want 2 (audit trail)", rows)
	}
	// 后续新请求到达：SessionNameFor 返回新标题
	if name := s.SessionNameFor(1, sid, "openai", `{"messages":[{"role":"user","content":"后续消息"}]}`); name != "新标题名称" {
		t.Fatalf("SessionNameFor = %q, want new title", name)
	}
}

// TestFixSessionNamesUnitsAware v4 会话名修正须能读取单元表存储的 body
// （存量 body 迁移后 request_body 列为空，直接读列会空转），
// 且不覆盖已关联标题的行。
func TestFixSessionNamesUnitsAware(t *testing.T) {
	s := openTestStore(t)
	// 会话 A：机器通知占据名字（body 经 InsertRequestLog 存入单元表）
	sessA := "sess-fix-a"
	idA := insertLog(t, s, 1, sessA,
		`{"messages":[{"role":"user","content":"The user changed the approval policy from \"ask the user for approval\" to \"never ask the user for approval\"."},{"role":"user","content":"真实的会话任务内容，用于命名验证的场景"}]}`, "{}")
	_, _ = s.db.Exec(`UPDATE request_logs SET session_name=? WHERE id=?`,
		"The user changed the approval policy from \"ask the user for approval\" to", idA)
	// 会话 B：已关联标题（修正不得覆盖）
	sessB := "sess-fix-b"
	idB := insertLog(t, s, 1, sessB,
		`{"messages":[{"role":"user","content":"另一个会话的首条真实消息内容较长较长"}]}`, "{}")
	_, _ = s.db.Exec(`INSERT INTO session_titles(token_id,session_id,title,source_log,created_at,updated_at)
		VALUES(1,?,?,?, ?,?)`, sessB, "已关联的标题", idB, now(), now())
	s.applySessionTitle(1, sessB, "已关联的标题")

	s.fixSessionNames()

	var nameA, nameB string
	_ = s.db.QueryRow(`SELECT session_name FROM request_logs WHERE id=?`, idA).Scan(&nameA)
	_ = s.db.QueryRow(`SELECT session_name FROM request_logs WHERE id=?`, idB).Scan(&nameB)
	if strings.Contains(nameA, "approval policy") {
		t.Fatalf("sessA name still machine text: %q", nameA)
	}
	if !strings.HasPrefix(nameA, "真实的会话任务内容") {
		t.Fatalf("sessA name = %q, want re-derived snippet", nameA)
	}
	if nameB != "已关联的标题" {
		t.Fatalf("sessB name = %q, title must not be clobbered", nameB)
	}
}

// TestSessionTitleCrossToken：会话标题属于会话，不随令牌变化——
// 同一 session_id 换令牌后仍能取到标题；回填覆盖所有令牌的行。
func TestSessionTitleCrossToken(t *testing.T) {
	st := openTestStore(t)
	sid := "auto2-crosstoken0001"

	// 令牌 A 的会话行 + 标题关联
	if err := st.InsertRequestLog(&RequestLog{
		TS: "2026-10-29T01:00:00Z", RequestID: "r1", TokenID: 16, TokenName: "tok-a",
		Entry: "openai", RequestedModel: "m", Status: "success", HTTPStatus: 200,
		SessionID: sid, SessionName: "首条消息摘要",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`INSERT INTO session_titles
		(token_id,session_id,title,texts,source_log,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?)`,
		16, sid, "真实会话标题", "[]", 1, "2026-10-29T01:01:00Z", "2026-10-29T01:01:00Z"); err != nil {
		t.Fatal(err)
	}
	// 令牌 A 能取到
	if title, ok := st.SessionTitle(16, sid); !ok || title != "真实会话标题" {
		t.Fatalf("token A should resolve title, got %q ok=%v", title, ok)
	}
	// 令牌 B（换令牌继续同一会话）也应取到同一标题
	if title, ok := st.SessionTitle(136, sid); !ok || title != "真实会话标题" {
		t.Fatalf("token B must share the session title, got %q ok=%v", title, ok)
	}
	// SessionNameFor 对新令牌同样返回标题（而不是首条消息摘要）
	if name := st.SessionNameFor(136, sid, "openai", `{"messages":[{"role":"user","content":"hi"}]}`); name != "真实会话标题" {
		t.Fatalf("SessionNameFor for new token want title, got %q", name)
	}

	// applySessionTitle 回填该会话所有令牌的行
	if err := st.InsertRequestLog(&RequestLog{
		TS: "2026-10-29T02:00:00Z", RequestID: "r2", TokenID: 136, TokenName: "tok-b",
		Entry: "openai", RequestedModel: "m", Status: "success", HTTPStatus: 200,
		SessionID: sid, SessionName: "首条消息摘要",
	}); err != nil {
		t.Fatal(err)
	}
	st.applySessionTitle(16, sid, "真实会话标题")
	rows, err := st.ListRequestLogs(10, RequestLogFilter{SessionID: sid}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("want 2 rows, got %d", len(rows))
	}
	for _, r := range rows {
		if r.SessionName != "真实会话标题" {
			t.Fatalf("row token=%d session_name want title, got %q", r.TokenID, r.SessionName)
		}
	}

	// 跨令牌存量回填
	if _, err := st.db.Exec(`UPDATE request_logs SET session_name='首条消息摘要' WHERE session_id=?`, sid); err != nil {
		t.Fatal(err)
	}
	st.BackfillSessionTitlesCrossToken()
	rows, _ = st.ListRequestLogs(10, RequestLogFilter{SessionID: sid}, 0)
	for _, r := range rows {
		if r.SessionName != "真实会话标题" {
			t.Fatalf("cross-token backfill failed: token=%d name=%q", r.TokenID, r.SessionName)
		}
	}
}
