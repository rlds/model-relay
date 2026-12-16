package api

// 标题关联端到端：模拟 dsh 客户端行为 ——
// 1. 会话请求（正常业务请求，携带人类消息）；
// 2. 标题生成请求（system 提示 + user 携带 [{seq,text}] 数组，流式）；
// 验证：标题请求行被改名「标题生成：…」，目标会话全部行回填标题
//（mock 上游流式响应拼接为 "Hello world"），SessionNameFor 标题优先。

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rlds/model-relay/store"
)

const titleSysPrompt = "Create a concise title for an AI coding-assistant session from the supplied human messages.\nReturn only the title on one line, **in plain text of natural language**, with no quotes, prefix, explanation, Markdown, XML, or terminal control codes."

func titleRequestBody(task string) string {
	arr, _ := json.Marshal([]map[string]any{{"seq": 17, "text": task}})
	usr := "Generate the session title from this JSON array of human messages:\n" + string(arr)
	b, _ := json.Marshal(map[string]any{
		"model": "mock-model",
		"messages": []map[string]string{
			{"role": "system", "content": titleSysPrompt},
			{"role": "user", "content": usr},
		},
		"stream": true,
	})
	return string(b)
}

func TestE2ETitleAssociation(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	task := "排查服务新增需求并对，整个服务进行测试排查，检查需求是否完成，修复发现的问题"

	// 1. 目标会话的业务请求（无显式会话头 → auto2 指纹会话）
	chatBody, _ := json.Marshal(map[string]any{
		"model":    "mock-model",
		"messages": []map[string]string{{"role": "user", "content": task}},
	})
	req, _ := http.NewRequest("POST", f.ts.URL+"/v1/chat/completions", strings.NewReader(string(chatBody)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("chat status %d", resp.StatusCode)
	}

	// 2. 标题生成请求（流式 → mock 上游拼出 "Hello world"）
	req2, _ := http.NewRequest("POST", f.ts.URL+"/v1/chat/completions", strings.NewReader(titleRequestBody(task)))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer "+f.token)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 200 {
		t.Fatalf("title req status %d", resp2.StatusCode)
	}

	// 3. 等异步关联完成：标题行改名 + 目标会话回填 "Hello world"
	wantTitle := "Hello world" // mock 上游流式 chunk: Hel + lo + world
	deadline := time.Now().Add(5 * time.Second)
	var titleRow, targetTitled bool
	var targetSess string
	for time.Now().Before(deadline) && !(titleRow && targetTitled) {
		titleRow, targetTitled, targetSess = false, false, ""
		for _, l := range f.listLogs(t, 50) {
			if strings.HasPrefix(l.SessionName, "标题生成：") {
				titleRow = true
			}
			if l.SessionName == wantTitle && strings.HasPrefix(l.SessionID, "auto2-") {
				targetTitled = true
				targetSess = l.SessionID
			}
		}
		if !(titleRow && targetTitled) {
			time.Sleep(100 * time.Millisecond)
		}
	}
	for _, l := range f.listLogs(t, 50) {
		t.Logf("id=%d sess=%q name=%q", l.ID, l.SessionID, l.SessionName)
	}
	if !titleRow {
		t.Fatal("title request row not labeled 「标题生成：…」")
	}
	if !targetTitled {
		t.Fatal("target session rows not backfilled with extracted title")
	}

	// 4. 标题表可查 & 新请求到达时 SessionNameFor 标题优先
	if tt, ok := f.st.SessionTitle(1, targetSess); !ok || tt != wantTitle {
		t.Fatalf("SessionTitle = %q %v", tt, ok)
	}
	name := f.st.SessionNameFor(1, targetSess, "openai", `{"messages":[{"role":"user","content":"后续消息"}]}`)
	if name != wantTitle {
		t.Fatalf("SessionNameFor = %q, want title", name)
	}
	_ = store.TitleRequestLabel
}

// TestE2ETitleBeforeSession 标题请求先到、目标会话后到的时序：
// 标题先入待关联队列，会话首请求到达时命中并回填（含该首行自身）。
func TestE2ETitleBeforeSession(t *testing.T) {
	f := newFixture(t, 0, &atomic.Int64{})
	task := "检查mole前端启动和修改agent配置部分，gateway port默认设置为0的问题排查与修复"
	wantTitle := "Hello world"

	// 1. 标题生成请求先到（此时无目标会话 → 待关联）
	req, _ := http.NewRequest("POST", f.ts.URL+"/v1/chat/completions", strings.NewReader(titleRequestBody(task)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("title req status %d", resp.StatusCode)
	}

	// 2. 目标会话的业务请求后到
	chatBody, _ := json.Marshal(map[string]any{
		"model":    "mock-model",
		"messages": []map[string]string{{"role": "user", "content": task}},
	})
	req2, _ := http.NewRequest("POST", f.ts.URL+"/v1/chat/completions", strings.NewReader(string(chatBody)))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer "+f.token)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()

	// 3. 等待关联生效
	deadline := time.Now().Add(5 * time.Second)
	var targetSess string
	for time.Now().Before(deadline) {
		for _, l := range f.listLogs(t, 50) {
			if l.SessionName == wantTitle && strings.HasPrefix(l.SessionID, "auto2-") {
				targetSess = l.SessionID
			}
		}
		if targetSess != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if targetSess == "" {
		for _, l := range f.listLogs(t, 50) {
			t.Logf("id=%d sess=%q name=%q", l.ID, l.SessionID, l.SessionName)
		}
		t.Fatal("late-arriving session not titled from pending queue")
	}
	if tt, ok := f.st.SessionTitle(1, targetSess); !ok || tt != wantTitle {
		t.Fatalf("SessionTitle = %q %v", tt, ok)
	}
}

func (f *fixture) listLogs(t *testing.T, limit int) []*store.RequestLog {
	t.Helper()
	resp := f.doAdmin(t, "GET", fmt.Sprintf("/admin/logs/requests?limit=%d", limit), nil)
	defer resp.Body.Close()
	var out struct {
		Logs []*store.RequestLog `json:"logs"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out.Logs
}
