package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/rlds/model-relay/store"
)

// contextDeadline returns a context.DeadlineExceeded error for classify tests.
func contextDeadline() error {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancel()
	<-ctx.Done()
	return ctx.Err()
}

func TestUpstreamURL(t *testing.T) {
	cases := []struct{ endpoint, provider, want string }{
		{"", "openai", "https://api.openai.com/v1/chat/completions"},
		{"https://api.openai.com/v1", "openai", "https://api.openai.com/v1/chat/completions"},
		{"https://api.openai.com/v1/", "openai", "https://api.openai.com/v1/chat/completions"},
		{"http://127.0.0.1:11434/v1", "local", "http://127.0.0.1:11434/v1/chat/completions"},
		{"https://relay.example.com/openai", "custom", "https://relay.example.com/openai/chat/completions"},
		{"", "anthropic", "https://api.anthropic.com/v1/messages"},
		{"https://api.anthropic.com", "anthropic", "https://api.anthropic.com/v1/messages"},
		{"https://api.anthropic.com/v1", "anthropic", "https://api.anthropic.com/v1/messages"},
		{"https://proxy.example.com/anthropic/v1/messages", "anthropic", "https://proxy.example.com/anthropic/v1/messages"},
	}
	for _, c := range cases {
		if got := upstreamURL(c.endpoint, c.provider); got != c.want {
			t.Errorf("upstreamURL(%q,%q) = %q, want %q", c.endpoint, c.provider, got, c.want)
		}
	}
}

func TestClassify(t *testing.T) {
	if k := classify(420, nil); k != KindSpendLimit {
		t.Fatalf("classify(420) = %q, want %q", k, KindSpendLimit)
	}
	if k := classify(429, nil); k != KindRateLimited {
		t.Errorf("429 → %s", k)
	}
	if k := classify(503, nil); k != KindHTTP5xx {
		t.Errorf("503 → %s", k)
	}
	if k := classify(400, nil); k != KindBadRequest {
		t.Errorf("400 → %s", k)
	}
	if k := classify(404, nil); k != KindHTTPError {
		t.Errorf("404 → %s", k)
	}
	if k := classify(0, contextDeadline()); k != KindTimeout {
		t.Errorf("deadline → %s", k)
	}
}

func TestModelPriorityFallback(t *testing.T) {
	r := NewRouter()
	// 渠道 A：只声明 opus5；渠道 B：未声明 claude-opus-5 但模型优先级里有（次选）
	a := &store.Channel{ID: 1, Name: "A", Enabled: true, Priority: 10, ModelName: "opus5"}
	b := &store.Channel{ID: 2, Name: "B", Enabled: true, Priority: 5, ModelName: "opus5",
		Models: store.StringList{"gpt-x"}, ModelPriorities: store.ModelPriorities{"claude-opus-5": 8}}
	// 严格命中：A、B 都声明 opus5 → 都入选，渠道 priority 高的 A 先
	got := r.SelectCandidatesMode([]*store.Channel{b, a}, "opus5", RouteFailover)
	if len(got) != 2 || got[0].Name != "A" || got[1].Name != "B" {
		t.Fatalf("strict match should pick A then B, got %v", got)
	}
	// claude-opus-5 无人严格声明 → 次选 B（模型优先级承接，原样透传模型名）
	got = r.SelectCandidatesMode([]*store.Channel{a, b}, "claude-opus-5", RouteAuto)
	if len(got) != 1 || got[0].Name != "B" {
		t.Fatalf("model-priority fallback should pick B, got %v", got)
	}
	if m := resolveUpstreamModel(b, []byte(`{"model":"claude-opus-5"}`)); m != "claude-opus-5" {
		t.Fatalf("fallback model should pass through, got %q", m)
	}
	// 两个次选渠道：模型优先级高的胜出（即使渠道 priority 更低）
	c := &store.Channel{ID: 3, Name: "C", Enabled: true, Priority: 20,
		ModelPriorities: store.ModelPriorities{"claude-opus-5": 3}}
	got = r.SelectCandidatesMode([]*store.Channel{a, b, c}, "claude-opus-5", RouteFailover)
	if len(got) != 2 || got[0].Name != "B" || got[1].Name != "C" {
		t.Fatalf("model priority dominates: got %v", got)
	}
	// 模型优先级相同 → 渠道 priority 决定
	c.ModelPriorities["claude-opus-5"] = 8
	got = r.SelectCandidatesMode([]*store.Channel{b, c}, "claude-opus-5", RouteFailover)
	if got[0].Name != "C" {
		t.Fatalf("tie should fall to channel priority: got %v", got)
	}
	// 严格命中优先于次选：即便次选模型优先级更高
	a.Models = store.StringList{"claude-opus-5"} // A 也声明了
	got = r.SelectCandidatesMode([]*store.Channel{b, c, a}, "claude-opus-5", RouteFailover)
	if len(got) != 1 || got[0].Name != "A" {
		t.Fatalf("strict beats loose: got %v", got)
	}
}

func TestRouterPriorityAndFailoverOrder(t *testing.T) {
	r := NewRouter()
	chs := []*store.Channel{
		{ID: 1, Name: "low", ModelName: "m", Priority: 0, Weight: 1, Enabled: true},
		{ID: 2, Name: "high-a", ModelName: "m", Priority: 10, Weight: 1, Enabled: true},
		{ID: 3, Name: "high-b", ModelName: "m", Priority: 10, Weight: 3, Enabled: true},
		{ID: 4, Name: "other", ModelName: "other", Priority: 100, Enabled: true},
		{ID: 5, Name: "disabled", ModelName: "m", Priority: 99, Enabled: false},
	}
	got := r.SelectCandidates(chs, "m")
	if len(got) != 3 {
		t.Fatalf("want 3 candidates, got %d", len(got))
	}
	// highest priority layer first
	if got[0].Priority != 10 {
		t.Fatalf("first candidate should be priority 10, got %d", got[0].Priority)
	}
	foundLow := false
	for _, c := range got[len(got)-1:] {
		if c.Priority == 0 {
			foundLow = true
		}
	}
	if !foundLow {
		t.Fatalf("last candidate should be the priority-0 channel: %+v", got)
	}
	// alias matching
	chs = append(chs, &store.Channel{ID: 6, Name: "alias", ModelName: "real", Aliases: store.StringList{"m"}, Enabled: true})
	got = r.SelectCandidates(chs, "m")
	if len(got) != 4 {
		t.Fatalf("alias not matched: %d", len(got))
	}
	// unknown model → none
	if got2 := r.SelectCandidates(chs, "nope"); len(got2) != 0 {
		t.Fatalf("unknown model returned candidates")
	}
	// auto → 全部启用渠道（禁用的 5 不含），按优先级排序
	gotAuto := r.SelectCandidates(chs, "auto")
	if len(gotAuto) != 5 {
		t.Fatalf("auto candidates want 5 (enabled only), got %d", len(gotAuto))
	}
	if gotAuto[0].Priority != 100 {
		t.Fatalf("auto first should be priority 100, got %d", gotAuto[0].Priority)
	}
}

// TestSelectCandidatesMode: failover 固定顺序不分摊；any 全渠道。
func TestSelectCandidatesMode(t *testing.T) {
	r := NewRouter()
	chs := []*store.Channel{
		{ID: 1, Name: "p10a", ModelName: "m", Priority: 10, Weight: 1, Enabled: true},
		{ID: 2, Name: "p10b", ModelName: "n", Priority: 10, Weight: 9, Enabled: true},
		{ID: 3, Name: "p0", ModelName: "o", Priority: 0, Weight: 1, Enabled: true},
		{ID: 4, Name: "off", ModelName: "m", Priority: 99, Enabled: false},
	}
	// failover：请求 m → 只匹配到 p10a，固定首选
	got := r.SelectCandidatesMode(chs, "m", RouteFailover)
	if len(got) != 1 || got[0].Name != "p10a" {
		t.Fatalf("failover m → [p10a], got %+v", got)
	}
	// any：忽略模型，全部启用渠道按优先级排序（不加分摊洗牌）
	got = r.SelectCandidatesMode(chs, "m", RouteAny)
	if len(got) != 3 || got[0].Priority != 10 || got[2].Priority != 0 {
		t.Fatalf("any → 3 个启用渠道按优先级, got %+v", got)
	}
	// auto：同优先级层加权分摊（p10a/p10b 同层，顺序可能互换但都在前）
	got = r.SelectCandidatesMode(chs, "m", RouteAuto)
	if len(got) != 1 {
		t.Fatalf("auto m → [p10a], got %+v", got)
	}
	// failover + auto 模型：全渠道固定顺序
	got = r.SelectCandidatesMode(chs, "auto", RouteFailover)
	if len(got) != 3 || got[0].Priority != 10 {
		t.Fatalf("failover auto → 3 个启用渠道固定排序, got %+v", got)
	}
}

// TestResolveUpstreamModelAuto: 请求模型 auto 时上游用渠道主模型/Models 首个。
func TestResolveUpstreamModelAuto(t *testing.T) {
	body := []byte(`{"model":"auto","messages":[]}`)
	if got := resolveUpstreamModel(&store.Channel{ModelName: "claude-opus-4-5"}, body); got != "claude-opus-4-5" {
		t.Fatalf("auto → model_name, got %q", got)
	}
	if got := resolveUpstreamModel(&store.Channel{Models: store.StringList{"gpt-x", "other"}}, body); got != "gpt-x" {
		t.Fatalf("auto + no model_name → Models[0], got %q", got)
	}
	// 指定模型仍按原规则
	if got := resolveUpstreamModel(&store.Channel{ModelName: "up-id"}, []byte(`{"model":"alias-a","messages":[]}`)); got != "up-id" {
		t.Fatalf("alias → model_name, got %q", got)
	}
	if got := resolveUpstreamModel(&store.Channel{Models: store.StringList{"m1", "m2"}}, []byte(`{"model":"m2","messages":[]}`)); got != "m2" {
		t.Fatalf("Models 命中应原样, got %q", got)
	}
}

func TestBreakerLifecycle(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	b := NewBreaker(2, 30*time.Second)
	b.nowFn = func() time.Time { return now }

	// closed: allowed
	if ok, probe := b.Allow(1, "m"); !ok || probe {
		t.Fatal("closed breaker must allow")
	}
	// first failure: still closed
	if a := b.RecordFailure(1, "m"); a != "" {
		t.Fatalf("no action expected, got %q", a)
	}
	// second failure: opens
	if a := b.RecordFailure(1, "m"); a != "circuit_opened" {
		t.Fatalf("want circuit_opened, got %q", a)
	}
	// open: rejected
	if ok, _ := b.Allow(1, "m"); ok {
		t.Fatal("open breaker must reject")
	}
	// 同渠道其他模型不受影响（渠道×模型独立熔断）
	if ok, _ := b.Allow(1, "other"); !ok {
		t.Fatal("breaker must be per channel×model, other model allowed")
	}
	// advance past cooldown → half-open probe allowed once
	now = now.Add(31 * time.Second)
	ok, probe := b.Allow(1, "m")
	if !ok || !probe {
		t.Fatal("half-open probe expected")
	}
	if ok2, _ := b.Allow(1, "m"); ok2 {
		t.Fatal("second request during probe must be rejected")
	}
	// probe fails → reopen
	if a := b.RecordFailure(1, "m"); a != "circuit_probe_failed" {
		t.Fatalf("want circuit_probe_failed, got %q", a)
	}
	// advance again → probe succeeds → recovered
	now = now.Add(31 * time.Second)
	if ok, probe := b.Allow(1, "m"); !ok || !probe {
		t.Fatal("probe expected after reopen")
	}
	if a := b.RecordSuccess(1, "m"); a != "circuit_recovered" {
		t.Fatalf("want circuit_recovered, got %q", a)
	}
	if ok, probe := b.Allow(1, "m"); !ok || probe {
		t.Fatal("recovered breaker must be closed")
	}
	// Forget 清空整渠道（含全部模型）
	b.Allow(1, "m2")
	b.RecordFailure(1, "m2")
	b.Forget(1)
	if ok, _ := b.Allow(1, "m"); !ok {
		t.Fatal("Forget must clear all models of the channel")
	}
	if ok, _ := b.Allow(1, "m2"); !ok {
		t.Fatal("Forget must clear all models of the channel")
	}
}

func TestAvailableModels(t *testing.T) {
	chs := []*store.Channel{
		{ModelName: "b-model", Aliases: store.StringList{"shared"}, Enabled: true},
		{ModelName: "a-model", Aliases: store.StringList{"shared"}, Enabled: true},
		{ModelName: "off", Enabled: false},
	}
	got := AvailableModels(chs)
	if len(got) != 4 || got[0] != "a-model" || got[1] != "auto" || got[2] != "b-model" || got[3] != "shared" {
		t.Fatalf("models wrong: %v", got)
	}
}

// TestBreakerOnlyAuthOpens：只有 token 失效（auth）才熔断渠道；限流、
// 限费、超时、连接失败、5xx 等"暂时不可用"绝不能把渠道打成不可用。
func TestBreakerOnlyAuthOpens(t *testing.T) {
	now := time.Unix(7_000_000, 0)
	b := NewBreaker(2, 30*time.Second)
	b.nowFn = func() time.Time { return now }

	// 非 auth 类型：无论失败多少次都不熔断
	for _, kind := range []string{
		KindRateLimited, KindSpendLimit, KindTimeout,
		KindConnection, KindHTTP5xx, KindHTTPError, KindStreamError,
	} {
		if !isDisablingKind(kind) {
			continue
		}
		t.Fatalf("%s must not be disabling", kind)
	}
	// 只有 auth 是 disabling
	if !isDisablingKind(KindAuth) {
		t.Fatal("auth (token invalid) must be disabling")
	}

	// 模拟 Relay 的记账规则：非 auth 不喂熔断 → 渠道始终可用
	for i := 0; i < 10; i++ {
		if isDisablingKind(KindRateLimited) {
			b.RecordFailure(1, "m")
		}
	}
	if ok, _ := b.Allow(1, "m"); !ok {
		t.Fatal("rate-limited channel must stay available (no circuit break)")
	}
	// auth 连续 2 次（threshold=2）→ 熔断
	b.RecordFailure(1, "m") // 第 1 次（auth）
	if a := b.RecordFailure(1, "m"); a != "circuit_opened" {
		t.Fatalf("consecutive auth failures must open the circuit, got %q", a)
	}
	if ok, _ := b.Allow(1, "m"); ok {
		t.Fatal("token-invalid channel should be circuit-open")
	}
	// 快照标出原因 auth
	snap := b.Snapshot()
	if len(snap) != 1 || snap[0].Reason != "auth" {
		t.Fatalf("breaker snapshot should explain reason=auth, got %+v", snap)
	}
	// 换密钥后探测成功 → 恢复
	now = now.Add(31 * time.Second)
	if ok, probe := b.Allow(1, "m"); !ok || !probe {
		t.Fatal("after cooldown a probe should be allowed")
	}
	if a := b.RecordSuccess(1, "m"); a != "circuit_recovered" {
		t.Fatalf("want circuit_recovered, got %q", a)
	}
}

// TestRateLimitScope：按限流响应文案区分云端限流与渠道限流。
func TestRateLimitScope(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			"cloud-qianfan",
			`{"error":{"code":"tpm_rate_limit_exceeded","message":"云端供应商id: qianfan, 模型id: deepseek-v4.1-flash, traceid: onepaas-llm-gateway^^abc, 云端报错信息: Rate limit reached for TPM","type":"rate_limit_exceeded"}}`,
			KindRateLimitedCloud,
		},
		{
			"cloud-english",
			`{"error":{"message":"Cloud provider rate limit reached","type":"rate_limit_exceeded"}}`,
			KindRateLimitedCloud,
		},
		{
			"channel-plain",
			`{"code":"rate_limit_exceeded","message":"Rate limit exceeded"}`,
			KindRateLimitedChannel,
		},
		{
			"channel-empty-body",
			``,
			KindRateLimitedChannel,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := rateLimitScope([]byte(c.body)); got != c.want {
				t.Fatalf("rateLimitScope(%s) = %s, want %s", c.body, got, c.want)
			}
			// classifyWithBody 对 429 产出细分 kind
			if got := classifyWithBody(429, []byte(c.body), nil); got != c.want {
				t.Fatalf("classifyWithBody(429) = %s, want %s", got, c.want)
			}
			// 三类限流都视为限流（冷却/AIMD 一致），且都不是熔断原因
			if !isRateLimitedKind(c.want) {
				t.Fatalf("%s must be treated as rate limited", c.want)
			}
			if isDisablingKind(c.want) {
				t.Fatalf("%s must never open the circuit", c.want)
			}
		})
	}
	// 旧值仍归入限流家族（历史数据兼容）
	if !isRateLimitedKind(KindRateLimited) {
		t.Fatal("legacy rate_limited must remain in the rate-limit family")
	}
	// 非 429 不受影响
	if got := classifyWithBody(402, []byte(`{"error":{"message":"云端"}}`), nil); got != KindSpendLimit {
		t.Fatalf("402 must stay spend_limit, got %s", got)
	}
}

// TestSourcePenaltyDecays：动态降权必须按时间自动衰减——否则被降权的源
// 只能靠“再次被选中并成功”来恢复，而它恰恰因为降权永远选不中，形成
// 永久饥饿（线上 7 分钟 24 笔请求全部落在单一源的根因之一）。
func TestSourcePenaltyDecays(t *testing.T) {
	g := &Gateway{
		sourcePenalty:  make(map[int64]sourcePenaltyState),
		sourceAuthFail: make(map[int64]bool),
	}
	ch := &store.Channel{ID: 1, Name: "A", Priority: 5}
	g.lowerSourcePriority(ch, KindRateLimited)
	if got := g.sourcePenaltyFor(1); got != 1 {
		t.Fatalf("penalty after one rate limit = %d, want 1", got)
	}
	// 拨回 2 个衰减周期：线性衰减归零，且从 map 中清理
	g.sourceHealthMu.Lock()
	st := g.sourcePenalty[1]
	st.at = time.Now().Add(-2 * sourcePenaltyDecay)
	g.sourcePenalty[1] = st
	g.sourceHealthMu.Unlock()
	if got := g.sourcePenaltyFor(1); got != 0 {
		t.Fatalf("penalty should decay to 0 after 2 periods, got %d", got)
	}
	// 衰减后再失败：从 1 起算，而不是把旧分数继续累加/顶格
	g.lowerSourcePriority(ch, KindRateLimited)
	if got := g.sourcePenaltyFor(1); got != 1 {
		t.Fatalf("penalty after decay + new failure = %d, want 1", got)
	}
}

// TestOrderedCandidatesRotatesDespitePenalty：同优先级多源中部分源被降权时，
// 调度轮转不能被健康度压死。关键语义：
//  1. 初始同负载时健康源优先（降权生效）；
//  2. 健康源占用配额后，空闲的降权源应接手（负载/空闲优先于健康度）；
//  3. 长时间看三个源都应被轮转到，而不是单一源吃满。
func TestOrderedCandidatesRotatesDespitePenalty(t *testing.T) {
	g := &Gateway{
		Sched:          NewScheduler(4, 16, time.Second, 8),
		sourcePenalty:  make(map[int64]sourcePenaltyState),
		sourceAuthFail: make(map[int64]bool),
	}
	a := &store.Channel{ID: 1, Name: "A", ModelName: "m", Priority: 5, Weight: 1, Enabled: true}
	b := &store.Channel{ID: 2, Name: "B", ModelName: "m", Priority: 5, Weight: 1, Enabled: true}
	c := &store.Channel{ID: 3, Name: "C", ModelName: "m", Priority: 5, Weight: 1, Enabled: true}
	// B、C 刚被上游 429 降权；A 健康
	g.lowerSourcePriority(b, KindRateLimited)
	g.lowerSourcePriority(c, KindRateLimited)

	// 首轮同负载：健康源 A 优先
	if got := g.orderedCandidates([]*store.Channel{a, b, c}, "m")[0]; got.ID != a.ID {
		t.Fatalf("healthy source should lead on equal load, got channel %d", got.ID)
	}
	// A 承接一笔后（TPM 窗口负载升高），降权但空闲的 B/C 必须接手
	if !g.Sched.TryAcquire(a.ID, "m") {
		t.Fatal("acquire A")
	}
	g.Sched.NoteSuccess(a.ID, "m")
	g.Sched.Release(a.ID, "m")
	if got := g.orderedCandidates([]*store.Channel{a, b, c}, "m")[0]; got.ID == a.ID {
		t.Fatalf("penalized idle sources must outrank the loaded healthy source (got A)")
	}

	// 多轮模拟：A 不应包揽全部请求
	picks := map[int64]int{}
	for i := 0; i < 12; i++ {
		ch := g.orderedCandidates([]*store.Channel{a, b, c}, "m")[0]
		if !g.Sched.TryAcquire(ch.ID, "m") {
			t.Fatalf("round %d: acquire channel %d failed", i, ch.ID)
		}
		g.Sched.NoteSuccess(ch.ID, "m")
		g.Sched.Release(ch.ID, "m")
		g.restoreSourcePriority(ch.ID) // 真实成功路径会恢复该源优先级
		picks[ch.ID]++
	}
	if picks[a.ID] == 12 {
		t.Fatalf("round-robin starved penalized sources: picks=%v", picks)
	}
	for _, ch := range []*store.Channel{a, b, c} {
		if picks[ch.ID] == 0 {
			t.Fatalf("source %s never picked in 12 rounds: %v", ch.Name, picks)
		}
	}
}
