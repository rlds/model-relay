package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/platform/httpclient"
	"github.com/rlds/model-relay/state"
	"github.com/rlds/model-relay/store"
	"github.com/rlds/model-relay/wire"
)

// Failure kinds recorded into failure_logs.
const (
	KindTimeout            = "timeout"
	KindConnection         = "connection"
	KindRateLimited        = "rate_limited"         // 限流（未细分的旧值/无法判定时）
	KindRateLimitedCloud   = "rate_limited_cloud"   // 云端限流：上游云厂商配额（响应文案含"云端供应商"等）
	KindRateLimitedChannel = "rate_limited_channel" // 渠道限流：中转/渠道网关自身限流（如 "Rate limit exceeded"）
	KindSpendLimit         = "spend_limit"          // HTTP 420：渠道当日费用超额
	KindHTTP5xx            = "http_5xx"
	KindAuth               = "auth"
	KindBadRequest         = "bad_request"
	KindHTTPError          = "http_error"
	KindStreamError        = "stream_error"
	KindClientCanceled     = "client_canceled"
	KindConvertError       = "convert_error"
	KindCongested          = "congested"    // 全部候选渠道并发满载/配额用尽且排队超时（未触达上游）
	KindCircuitOpen        = "circuit_open" // 全部候选处于熔断 open（一个都没试）
)

// ErrNoChannel is returned when no enabled channel serves the model.
var ErrNoChannel = errors.New("no available channel for model")

// ErrAllFailed is returned when every candidate channel failed.
var ErrAllFailed = errors.New("all channels failed")

// ErrAllBusy is returned when every candidate channel is at its concurrency
// limit and the queue wait timed out (no upstream attempt was made).
var ErrAllBusy = errors.New("all candidate channels are busy (concurrency or TPM quota limit)")

// Gateway orchestrates routing, failover, protocol conversion and logging.
type Gateway struct {
	St      *store.Store
	Cfg     *config.Config
	Breaker *Breaker
	Router  *Router
	Sched   *Scheduler // 渠道×模型并发调度（空闲优先 + 并发上限自适应）
	// Shared 是多实例共享状态后端（MySQL 全局并发槽/熔断/配额）。
	// nil 表示纯本地调度（单机版语义）；注入后与本地调度器共同准入。
	Shared     state.Shared
	InstanceID string
	client     *http.Client
	log        *slog.Logger

	// sourceHealth 记录本进程内的模型源动态健康度：认证/限费/限流失败后
	// 临时降低优先级；成功一次后恢复。数据库 priority 是静态基线。
	// 惩罚带时间衰减：一次失败不能把源永久踢出轮转（否则并发多任务时
	// 未被降权的源会一直吃满，降权源拿不到成功机会而无法恢复）。
	sourceHealthMu sync.Mutex
	sourcePenalty  map[int64]sourcePenaltyState
	sourceAuthFail map[int64]bool

	// T-17：故障日志改为异步批量写入（有界队列 + 单个写协程），
	// 避免同步 DB 插入阻塞模型转发响应。
	failureLogCh      chan *store.FailureLog
	failureLogStop    chan struct{}
	failureLogWG      sync.WaitGroup
	failureLogPending atomic.Int64
	// failureLogMu 保护 failureLogCh 的 send 与 close：Reload 热替换 gateway 时，
	// 旧 in-flight 请求仍可能记录失败日志；直接 close(channel) 后 send 会 panic。
	failureLogMu      sync.RWMutex
	failureLogClosed  bool
	failureLogDropped atomic.Uint64
	failureLogWriter  func(*store.FailureLog) error
}

// sourcePenaltyState 是模型源动态降权的计分与计时：score 每
// sourcePenaltyDecay 自动 -1，最多 maxSourcePenalty×decay 后归零。
type sourcePenaltyState struct {
	score int
	at    time.Time
}

const (
	// maxSourcePenalty 单源动态降权上限（与静态 priority 相减使用）。
	maxSourcePenalty = 5
	// sourcePenaltyDecay 动态降权的衰减步长：每过 1 分钟 score 自动 -1，
	// 即一次限流/限费的降权最多持续数分钟，而不是直到该源再次成功。
	sourcePenaltyDecay = time.Minute
)

// effective 返回 now 时刻生效的降权值（按经过时间线性衰减）。
func (p sourcePenaltyState) effective(now time.Time) int {
	if p.score <= 0 {
		return 0
	}
	age := now.Sub(p.at)
	if age < 0 {
		age = 0
	}
	return p.score - int(age/sourcePenaltyDecay)
}

// applyChannelTPM 把渠道的 TPM 配置同步到调度槽位：
//   - 渠道显式 tpm_limit>0：固定上限，自适应学习在其内升降；
//   - 渠道 tpm_limit=0：使用 DefaultTPM 作为起始值，硬上限取
//     MaxConcurrency*4，运行中由调度器学习升降（不是固定 3）；
//   - DefaultTPM=0：显式关闭 TPM 限制。
func (g *Gateway) applyChannelTPM(ch *store.Channel, upModel string) {
	if ch == nil {
		return
	}
	if ch.TPMLimit > 0 {
		g.Sched.SetTPM(ch.ID, upModel, ch.TPMLimit)
		return
	}
	if g.Cfg.DefaultTPM > 0 {
		hardMax := g.Cfg.MaxConcurrency * 4
		if hardMax < g.Cfg.DefaultTPM {
			hardMax = g.Cfg.DefaultTPM
		}
		g.Sched.SetAutoTPM(ch.ID, upModel, g.Cfg.DefaultTPM, hardMax)
		return
	}
	g.Sched.SetTPM(ch.ID, upModel, 0)
}

// New creates a Gateway.
func New(st *store.Store, cfg *config.Config, logger *slog.Logger) *Gateway {
	g := &Gateway{
		St:      st,
		Cfg:     cfg,
		Breaker: NewBreaker(cfg.BreakerThreshold, time.Duration(cfg.BreakerCooldownSec)*time.Second),
		Router:  NewRouter(),
		Sched: NewSchedulerOpts(SchedulerOptions{
			Initial:      cfg.InitialConcurrency,
			Max:          cfg.MaxConcurrency,
			RateCool:     time.Duration(cfg.RateLimitCooldownSec) * time.Second,
			SpendCool:    spendCool(cfg),
			MaxTransient: time.Duration(cfg.BreakerCooldownSec) * time.Second,
			DefaultTPM:   cfg.DefaultTPM,
			// 真实云端 TPM 配额按分钟窗口：429 冷却对齐到窗口末尾，
			// 避免 5s 重试继续撞墙、放大 429 风暴
			AlignMinute: true,
		}),
		client:         newUpstreamHTTPClient(), // T-13：统一工厂的共享连接池
		log:            logger,
		sourcePenalty:  make(map[int64]sourcePenaltyState),
		sourceAuthFail: make(map[int64]bool),
	}
	g.failureLogWriter = g.St.InsertFailureLog
	return g
}

// EnableAsyncFailureLogs 启动故障日志异步写入（有界队列 + 单写协程）。
//
// server 多实例开启（转发路径不被慢 DB 阻塞）；单机版默认保持同步写入，
// 保证失败记录立即可查、测试与排障不需要额外等待/flush。
// 必须在开始处理请求前调用（装配期）。
func (g *Gateway) EnableAsyncFailureLogs() {
	if g == nil {
		return
	}
	g.failureLogMu.Lock()
	defer g.failureLogMu.Unlock()
	if g.failureLogCh != nil || g.failureLogClosed {
		return
	}
	g.failureLogCh = make(chan *store.FailureLog, 1024)
	g.failureLogStop = make(chan struct{})
	g.failureLogWG.Add(1)
	go g.failureLogWorker()
}

// newUpstreamHTTPClient 构造 relay 上游客户端。
//
// 不能使用共享 Transport 默认的 ResponseHeaderTimeout=10s：非流式上游（OpenAI
// 兼容）要等模型生成完毕才返回响应头，长生成通常 >10s，固定 10s 头超时会把
// 正常请求按“连接失败”掐断（真实环境发布后大量 timeout 的根因）。
// relay 已有 TTFB/idle guard 与渠道 timeout 语义，这里显式关闭 Transport 头超时，
// 由 guard(context) 统一控制生命周期。
func newUpstreamHTTPClient() *http.Client {
	return httpclient.New(httpclient.Options{DisableResponseHeaderTimeout: true})
}

// CloseIdleConnections 关闭空闲的上游连接。仅用于系统设置热更新替换
// Gateway 时释放旧连接池；不影响转发/路由逻辑。
func (g *Gateway) CloseIdleConnections() {
	if g != nil && g.client != nil {
		g.client.CloseIdleConnections()
	}
}

// spendCool 限费冷却时长：未显式配置（0）时跟随限流冷却——限费与限流
// 同属"短时、外部可恢复"，不需要更长的惩罚。
func spendCool(cfg *config.Config) time.Duration {
	sec := cfg.SpendLimitCooldownSec
	if sec <= 0 {
		sec = cfg.RateLimitCooldownSec
	}
	return time.Duration(sec) * time.Second
}

// cloudRateMarkers 判定「云端限流」的文案标记：上游云厂商配额耗尽时，
// 中转/网关的错误文案里会带云端供应商信息（如"云端供应商id: qianfan …
// 云端报错信息: Rate limit reached for TPM"）。
var cloudRateMarkers = []string{
	"云端", "云端供应商", "云端报错", "cloud provider", "cloud_rate", "provider rate limit",
}

// rateLimitScope 按限流响应文案区分限流来源：
//   - cloud：云端限流（云厂商配额，多个渠道若共用同一云账号会一起受限）；
//   - channel：渠道限流（中转/渠道网关自身限流，与云厂商无关）。
//
// 判定依据：429 响应体/错误文案是否包含云端供应商标记。无标记（如
// {"code":"rate_limit_exceeded","message":"Rate limit exceeded"}）→ 渠道限流。
func rateLimitScope(body []byte) string {
	if len(body) == 0 {
		return KindRateLimitedChannel
	}
	lower := strings.ToLower(string(body))
	for _, m := range cloudRateMarkers {
		if strings.Contains(lower, strings.ToLower(m)) {
			return KindRateLimitedCloud
		}
	}
	return KindRateLimitedChannel
}

// isRateLimitedKind 三类限流 kind 的统一判定（云端/渠道/未细分）。
func isRateLimitedKind(kind string) bool {
	return kind == KindRateLimited || kind == KindRateLimitedCloud || kind == KindRateLimitedChannel
}

// classify maps an upstream outcome to a failure kind.
func classify(status int, transportErr error) string {
	if transportErr != nil {
		if errors.Is(transportErr, context.DeadlineExceeded) {
			return KindTimeout
		}
		if errors.Is(transportErr, context.Canceled) {
			return KindClientCanceled
		}
		return KindConnection
	}
	switch {
	case status == http.StatusTooManyRequests:
		return KindRateLimited // 细分由 classifyWithBody 依文案判定云端/渠道
	case status == 402: // Payment Required：上游"当日费用/额度超限"
		return KindSpendLimit
	case status == 420: // 非标准状态码：上游"当日费用超额"
		return KindSpendLimit
	case status >= 500:
		return KindHTTP5xx
	case status == 401 || status == 403:
		return KindAuth
	case status == http.StatusNotFound:
		// often "model not found on this channel": worth trying others
		return KindHTTPError
	case status == 400 || status == 422:
		// client-side error: fail over would not help
		return KindBadRequest
	default:
		return KindHTTPError
	}
}

func isRetryableKind(kind string) bool {
	switch kind {
	case KindBadRequest, KindClientCanceled, KindConvertError:
		return false
	}
	return true
}

// isDisablingKind 只有"渠道真实不可用"才喂熔断（熔断 = 冷却期内整渠道
// 跳过）：token 失效（401/403）必须人工换密钥/修配置才能恢复，是唯一
// 真正的不可用。
//
// 限流（429）、限费（402/420）、超时/连接失败/5xx/404 等都不是不可用：
//   - 限流：分钟级配额，调度器冷却 + AIMD 降并发，自动恢复；
//   - 限费：额度靠外部充值/次日重置，调度器按 spend_limit_cooldown 跳过；
//   - 瞬时故障：上游抖动/重启，调度器指数退避 2s→30s，自动恢复；
//
// 若这些也开熔断，会把"暂时忙/暂时贵"的渠道打成"不可用"，多用户并发时
// 所有渠道轮流熔断 → 请求无渠道可用（正是此前 429 风暴的放大器）。
func isDisablingKind(kind string) bool {
	return kind == KindAuth
}

// classifyWithBody 在 classify 基础上结合响应体细化限流来源
// （云端限流 vs 渠道限流）。
func classifyWithBody(status int, body []byte, transportErr error) string {
	kind := classify(status, transportErr)
	if kind == KindRateLimited {
		return rateLimitScope(body)
	}
	return kind
}

// upstreamURL builds the full upstream URL for the channel's protocol.
func upstreamURL(endpoint, provider string) string {
	switch provider {
	case "anthropic":
		if endpoint == "" {
			endpoint = "https://api.anthropic.com"
		}
		e := strings.TrimRight(endpoint, "/")
		switch {
		case strings.HasSuffix(e, "/messages"):
			return e
		case strings.HasSuffix(e, "/v1"):
			return e + "/messages"
		default:
			return e + "/v1/messages"
		}
	default: // openai-compatible family (openai/custom/local)
		if endpoint == "" {
			endpoint = "https://api.openai.com/v1"
		}
		e := strings.TrimRight(endpoint, "/")
		if strings.HasSuffix(e, "/chat/completions") {
			return e
		}
		return e + "/chat/completions"
	}
}

// rewriteModel replaces the "model" field of a JSON request body, keeping
// every other field intact. Returns (body, changed).
func rewriteModel(raw []byte, model string) ([]byte, bool) {
	var probe struct {
		Model *string `json:"model"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil || probe.Model == nil || *probe.Model == model {
		return nil, false
	}
	var full map[string]json.RawMessage
	if err := json.Unmarshal(raw, &full); err != nil {
		return nil, false
	}
	if _, ok := full["model"]; !ok {
		return nil, false
	}
	mb, _ := json.Marshal(model)
	full["model"] = mb
	out, err := json.Marshal(full)
	if err != nil {
		return nil, false
	}
	return out, true
}

// channelWire returns the wire protocol spoken by the channel upstream.
func channelWire(c *store.Channel) string {
	if c.Provider == "anthropic" {
		return "anthropic"
	}
	return "openai"
}

// requestModel extracts the client-requested model from a JSON body.
func requestModel(rawBody []byte) string {
	var probe struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(rawBody, &probe); err != nil {
		return ""
	}
	return probe.Model
}

// resolveUpstreamModel decides which model id to send upstream:
//   - requested == primary model_name            → model_name
//   - requested is an alias                      → model_name
//   - requested ∈ Models (multi-model endpoint)  → requested, verbatim
//   - requested == "auto"                        → model_name，为空则取
//     Models 首个（auto 不应原样发给上游）
func resolveUpstreamModel(c *store.Channel, rawBody []byte) string {
	return resolveUpstreamModelFor(c, requestModel(rawBody))
}

// resolveUpstreamModelFor 是 resolveUpstreamModel 的纯逻辑版本：
// 请求模型名已由调用方解析（避免每个候选渠道重复解析大请求体）。
func resolveUpstreamModelFor(c *store.Channel, req string) string {
	if req == "auto" {
		if c.ModelName != "" {
			return c.ModelName
		}
		if len(c.Models) > 0 {
			return c.Models[0]
		}
		return req
	}
	if req == "" {
		return c.ModelName
	}
	// 严格命中：请求模型在渠道声明（主模型/models）里 → 原样发送
	if c.ModelName == req || c.Models.Contains(req) {
		return req
	}
	// 模型优先级次选命中（未严格声明但承接了该请求）→ 原样透传请求模型，
	// 由上游网关决定能否服务（与直连上游行为一致）
	if _, ok := c.ModelPriorities[req]; ok {
		return req
	}
	// 别名/主模型名匹配进来 → 渠道主模型名（别名翻译）
	return c.ModelName
}

// headerRedact 请求头脱敏名单。
// 已按要求取消脱敏：上游请求头完整保留（含密钥），便于核对认证与排查问题。
var headerRedact = map[string]bool{}

// headersJSON 序列化请求头为 JSON（键小写、全量保留）。
func headersJSON(h http.Header) string {
	if len(h) == 0 {
		return ""
	}
	out := make(map[string]any, len(h))
	for k, vs := range h {
		if headerRedact[strings.ToLower(k)] {
			masked := make([]string, len(vs))
			for i, v := range vs {
				if len(v) > 12 {
					masked[i] = v[:8] + "****"
				} else {
					masked[i] = "****"
				}
			}
			out[strings.ToLower(k)] = masked
			continue
		}
		out[strings.ToLower(k)] = vs
	}
	b, err := json.Marshal(out)
	if err != nil {
		return ""
	}
	return string(b)
}

// buildUpstreamRequest constructs the HTTP request for one attempt,
// converting the body when the client protocol differs from the upstream's.
// conv 是 Responses 入口预解析的 canonical 请求（其它入口为 nil）。
func (g *Gateway) buildUpstreamRequest(ctx context.Context, c *store.Channel, entryProto string, rawBody []byte, conv *wire.ConvRequest, stream bool) (*http.Request, []byte, error) {
	upWire := channelWire(c)
	url := upstreamURL(c.Endpoint, c.Provider)
	upModel := resolveUpstreamModel(c, rawBody)

	body := rawBody
	switch {
	case entryProto == "responses":
		// Responses 入口：canonical → 上游 chat/messages。每次尝试复制一份
		// canonical 请求，避免不同候选渠道的默认 MaxTokens 互相污染。
		if conv == nil {
			parsed, err := wire.ResponsesToConv(rawBody)
			if err != nil {
				return nil, nil, err
			}
			conv = parsed
		}
		local := *conv
		local.Model = upModel // always address the resolved upstream model id
		local.Stream = stream
		// Responses 的 response.completed 必须带 usage；OpenAI 系上游默认
		// 流式不返回 usage，需要显式 include_usage。
		local.IncludeStreamUsage = stream
		if local.MaxTokens <= 0 {
			local.MaxTokens = c.MaxTokens
			if local.MaxTokens <= 0 {
				local.MaxTokens = 4096
			}
		}
		var err error
		if upWire == "openai" {
			body, err = wire.ConvToOpenAI(&local)
		} else {
			body, err = wire.ConvToAnthropic(&local, c.MaxTokens)
		}
		if err != nil {
			return nil, nil, err
		}
	case entryProto != upWire:
		var convReq *wire.ConvRequest
		var err error
		if entryProto == "openai" {
			convReq, err = wire.OpenAIToConv(rawBody)
		} else {
			convReq, err = wire.AnthropicToConv(rawBody)
		}
		if err != nil {
			return nil, nil, err
		}
		convReq.Stream = stream
		convReq.Model = upModel // always address the resolved upstream model id
		if upWire == "openai" {
			body, err = wire.ConvToOpenAI(convReq)
		} else {
			body, err = wire.ConvToAnthropic(convReq, c.MaxTokens)
		}
		if err != nil {
			return nil, nil, err
		}
	default:
		if rewritten, ok := rewriteModel(rawBody, upModel); ok {
			// Same protocol: keep everything verbatim but still map the client's
			// model name (exact name or alias) to the upstream model id.
			body = rewritten
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	if c.Provider == "anthropic" {
		if c.APIKey != "" {
			req.Header.Set("x-api-key", c.APIKey)
		}
		req.Header.Set("anthropic-version", "2023-06-01")
	} else if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	return req, body, nil
}

// AttemptResult describes one completed upstream attempt.
type AttemptResult struct {
	Channel     *store.Channel
	HTTPStatus  int
	Body        []byte // full body (non-stream, error or success)
	UpstreamReq []byte // exact request body sent upstream (may be converted/rewritten)
	// UpstreamReqHeaders 是实际发往上游的请求头 JSON（Authorization/x-api-key
	// 已脱敏），供日志存档与排查（如上游 401 时核对认证头）。
	UpstreamReqHeaders string
	// UpstreamModel 是本次实际发往上游的模型 id（别名/次选解析结果），
	// 熔断与并发调度均按渠道×该模型计。
	UpstreamModel string
	// RespContentType 是上游响应的 Content-Type（错误透传时原样回写）。
	RespContentType string
	// RespRetryAfter 是上游 429/503 响应带的 Retry-After（原样转发给客户端）。
	RespRetryAfter string
	Resp           *http.Response     // live response (streaming success)
	Cancel         context.CancelFunc // aborts the attempt context; caller MUST call when done with Resp
	// guard 守护成功响应的空闲超时（见 timeout.go）：每读到一段上游数据
	// 就重置计时，上游持续输出则无总时长限制。失败路径上为 nil。
	guard       *upstreamGuard
	FailureKind string
	FailureErr  error
}

// attempt performs a single upstream request. It never retries.
// On success with Resp set, Cancel is returned for the caller to invoke
// after the body has been consumed (keeps streaming bodies alive).
//
// 超时语义（见 timeout.go）：
//   - 非流式：ttfb 只限制"等到上游返回响应头"（上游生成期间零字节可观测，
//     这是唯一防线，取渠道 timeout_sec / upstream_timeout_sec，宜长）；
//   - 流式：响应头本就该秒回，等头阶段按 idle 短超时判定（等不到头=无输出）；
//   - 响应开始后没有总时长限制——每读到数据按 idle 重置空闲计时，
//     上游持续输出就永不超时；连续 idle 无任何新数据（真挂起）才判失败。
func (g *Gateway) attempt(ctx context.Context, c *store.Channel, entryProto string, rawBody []byte, conv *wire.ConvRequest, stream bool) *AttemptResult {
	ttfb := time.Duration(c.TimeoutSec) * time.Second
	if ttfb <= 0 {
		ttfb = time.Duration(g.Cfg.UpstreamTimeoutSec) * time.Second
	}
	idle := time.Duration(g.Cfg.UpstreamIdleTimeoutSec) * time.Second
	// 首字节阶段：流式请求的响应头通常秒回，但大上下文/推理模型的首段正文
	// 可能 >30s 才产出；用非流式 TTFB（默认 120s / 渠道自定义）兜底，
	// 避免把「首字慢」误判成「流挂起」。
	first := ttfb
	if stream && idle > 0 {
		ttfb = idle // 等响应头：流式本该秒回
	}
	guard := newUpstreamGuardPhases(ctx, ttfb, first, idle)

	upModel := resolveUpstreamModel(c, rawBody)
	req, sentBody, err := g.buildUpstreamRequest(guard.Ctx(), c, entryProto, rawBody, conv, stream)
	if err != nil {
		guard.Cancel()
		return &AttemptResult{Channel: c, UpstreamModel: upModel, FailureKind: KindConvertError, FailureErr: err}
	}
	resp, err := g.client.Do(req)
	if err != nil {
		guard.Cancel()
		ar := &AttemptResult{Channel: c, UpstreamModel: upModel, UpstreamReq: sentBody, UpstreamReqHeaders: headersJSON(req.Header)}
		switch {
		case errors.Is(err, context.Canceled) && ctx.Err() != nil:
			// 客户端（handler 侧）主动断开
			ar.FailureKind, ar.FailureErr = KindClientCanceled, err
		case errors.Is(err, context.DeadlineExceeded) || guard.firedByTimeout():
			ar.FailureKind = KindTimeout
			ar.FailureErr = fmt.Errorf("upstream did not respond within %s (time-to-first-response)", guard.TTFB())
		default:
			ar.FailureKind, ar.FailureErr = KindConnection, err
		}
		return ar
	}
	// 响应头已到：切换到空闲超时阶段——每次读到数据重置计时，数据流动则永不超时
	resp.Body = activityBody{ReadCloser: resp.Body, guard: guard}
	guard.afterHeaders()
	ar := g.finishAttempt(&AttemptResult{Channel: c, UpstreamModel: upModel, UpstreamReq: sentBody, UpstreamReqHeaders: headersJSON(req.Header)}, resp)
	if ar.FailureKind != "" {
		guard.Cancel() // error status: nothing live to keep alive
	} else {
		ar.guard = guard
		ar.Cancel = guard.Cancel // success: caller MUST call when done with Resp
	}
	return ar
}

// finishAttempt completes an attempt after the upstream responded.
func (g *Gateway) finishAttempt(ar *AttemptResult, resp *http.Response) *AttemptResult {
	ar.Resp = resp
	ar.HTTPStatus = resp.StatusCode
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		ar.RespContentType = ct
	}
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		ar.RespRetryAfter = ra
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// 上游返回必须全量存储：错误响应体也完整读取（与成功路径同上限）
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 32*1024*1024))
		resp.Body.Close()
		ar.Body = body
		ar.FailureKind = classifyWithBody(resp.StatusCode, body, nil)
		ar.FailureErr = fmt.Errorf("upstream status %d", resp.StatusCode)
	}
	return ar
}

// TokenUsage records usage for logs.
// Prompt 为输入总量（未缓存输入 + 缓存读取 + 缓存写入，openai 计费口径）；
// CacheRead/CacheCreation 记录缓存命中与新建明细。
type TokenUsage struct {
	Prompt        int `json:"prompt_tokens"`
	Completion    int `json:"completion_tokens"`
	Total         int `json:"total_tokens"`
	CacheRead     int `json:"cache_read_tokens,omitempty"`
	CacheCreation int `json:"cache_creation_tokens,omitempty"`
}

func (u *TokenUsage) fillTotal() {
	if u.Total == 0 {
		u.Total = u.Prompt + u.Completion
	}
}

// streamState carries an in-flight upstream response for streaming.
type streamState struct {
	resp      *http.Response
	cancel    context.CancelFunc
	upWire    string
	entry     string
	converter any // *wire.OpenAIChunkToAnthropic | *wire.AnthropicToOpenAIStream
	// timedOut 非 nil 时：读流报错可能源于空闲超时（而非客户端断开），
	// 用它区分 kind=timeout 与 kind=client_canceled / stream_error。
	timedOut func() bool
	// lease 本次转发占用的渠道×模型并发槽：流结束时释放（PumpStream
	// defer），长流期间槽位保持占用，调度器据此把新请求分给空闲渠道。
	lease *slotLease
}

// RelayResult is the outcome handed to the HTTP layer.
type RelayResult struct {
	Channel *store.Channel
	// LastChannel 是最后一次实际尝试的渠道；全部失败时用于错误请求日志归属。
	LastChannel *store.Channel
	Status      int
	Body        []byte       // non-stream response body (already converted)
	Stream      *streamState // set when streaming
	Attempts    int
	Usage       TokenUsage
	Err         error // final error (client-facing message)
	ErrStatus   int   // suggested HTTP status for the error
	LastKind    string

	// UpstreamModel is the model id actually sent to the channel (differs
	// from the requested name for aliases; equals it for multi-model
	// endpoints).
	UpstreamModel string

	// RequestedModel 是客户端请求的模型名（alias 不展开）；Responses 响应
	// 体/事件的 model 字段使用它。
	RequestedModel string

	// UpstreamRequestBody is the exact request body sent to the upstream.
	UpstreamRequestBody []byte
	// UpstreamReqHeaders is the JSON of headers actually sent upstream
	// (secrets redacted); from the last successful attempt.
	UpstreamReqHeaders string
	// UpstreamResponseBody is the raw upstream response for non-stream
	// calls (before any conversion to the client dialect).
	UpstreamResponseBody []byte
	// UpstreamStreamCapture accumulates the raw upstream SSE bytes while
	// the stream is pumped (streaming results only).
	UpstreamStreamCapture *strings.Builder
	// UpstreamRespBody 非流式失败时上游返回的完整错误响应体（全量存储）。
	UpstreamRespBody []byte

	// LastUpstreamStatus/LastUpstreamBody/LastUpstreamCT 是最后一个返回
	// HTTP 错误状态的上游尝试的实际响应（状态码/响应体/Content-Type）。
	// 全部候选失败时 HTTP 层将其原样透传给客户端，外部能看到渠道的
	// 真实报错原因（如 429 的 tpm_rate_limit_exceeded 详情）。
	LastUpstreamStatus int
	LastUpstreamBody   []byte
	LastUpstreamCT     string
	// LastUpstreamRetryAfter 上游 Retry-After 头（原样转发）。
	LastUpstreamRetryAfter string
	// ErrDetail 是失败的具体原因说明（如"TPM 分钟配额用尽，最早 42s
	// 后有名额"），用于 429 等中继自身错误响应体里给调用方可操作信息。
	ErrDetail string
	// RetryAfterSec 建议客户端退避秒数（写响应 Retry-After 头）。
	RetryAfterSec int
}

// SettleStream 结算流式请求占用的并发槽：HTTP 层在 PumpStream 返回并
// 清洗收尾噪音（完整交付后的客户端关闭）之后调用。kind 语义同
// slotLease.finish（""=成功、client_canceled=中性、其余=失败）。
// 非流式结果（Stream == nil）为 no-op；幂等。
func (r *RelayResult) SettleStream(kind string) {
	if r.Stream == nil {
		return
	}
	r.Stream.lease.finish(kind)
}

// StartLeaseRenew 为长流周期续期全局槽位租约；返回停止函数。
func (r *RelayResult) StartLeaseRenew(ctx context.Context, ttl time.Duration) func() {
	if r == nil || r.Stream == nil || r.Stream.lease == nil || r.Stream.lease.shared == nil || r.Stream.lease.sharedLease == "" {
		return func() {}
	}
	lease := r.Stream.lease
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(60 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-t.C:
				_ = lease.shared.RenewSchedulerLease(context.Background(), lease.sharedLease, ttl)
			}
		}
	}()
	return func() { close(stop) }
}

// slotLease 是一次调度的并发占用凭证：finish 把结果喂给调度器（AIMD
// 学习）并释放槽位（唤醒排队请求）。幂等：重复调用只生效一次。
type slotLease struct {
	sched       *Scheduler
	chID        int64
	model       string
	sharedLease string
	shared      state.Shared
	sharedMax   int
	sharedCool  time.Duration
	released    bool
}

// finish 结束占用：kind 为空 = 成功（喂升限学习）；KindClientCanceled =
// 客户端侧事件（只释放，不喂成功也不喂失败——上游并无异常）；其余 =
// 以该失败类型记账（429 触发降限+冷却）。
func (l *slotLease) finish(kind string) {
	if l == nil || l.released {
		return
	}
	l.released = true
	switch {
	case kind == "":
		l.sched.NoteSuccess(l.chID, l.model)
	case kind == KindClientCanceled:
		// 客户端取消/收尾关闭：上游可能本可成功，中性处理
	default:
		l.sched.NoteFailure(l.chID, l.model, kind)
	}
	if l.shared != nil && kind != KindClientCanceled {
		_ = l.shared.RecordSchedulerOutcome(context.Background(), l.chID, l.model, kind, l.sharedMax, l.sharedCool)
	}
	l.sched.Release(l.chID, l.model)
	if l.shared != nil && l.sharedLease != "" {
		_ = l.shared.ReleaseSchedulerSlot(context.Background(), l.sharedLease)
	}
}

// Relay tries candidate channels in order until one succeeds. For streaming
// requests failover happens until the first 2xx (nothing has been sent to
// the client yet); mid-stream failures are recorded but not retried.
// failureConsumesAttempt 认证失败与模型限额属于“换源即可继续”的错误，
// 不消耗 MaxAttempts 的重试预算；其它失败仍按原预算保护上游。
func failureConsumesAttempt(kind string) bool {
	switch kind {
	case KindAuth, KindSpendLimit, KindRateLimited, KindRateLimitedCloud, KindRateLimitedChannel:
		return false
	default:
		return true
	}
}

// allCandidatesSpendLimited 判断本次请求的所有候选渠道×模型是否都已返回
// 402/420 限额。限费是外部额度问题，等冷却窗口不会让额度恢复；此时应立即
// 结束换源，而不是排队等到同一渠道冷却结束后再次请求。
func allCandidatesSpendLimited(candidates []*store.Channel, upModels map[int64]string, limited map[string]bool) bool {
	if len(candidates) == 0 {
		return false
	}
	for _, ch := range candidates {
		key := fmt.Sprintf("%d|%s", ch.ID, upModels[ch.ID])
		if !limited[key] {
			return false
		}
	}
	return true
}

func shouldDegradeSource(kind string) bool {
	switch kind {
	case KindAuth, KindSpendLimit, KindRateLimited, KindRateLimitedCloud, KindRateLimitedChannel:
		return true
	default:
		return false
	}
}

func (g *Gateway) sourcePenaltyFor(channelID int64) int {
	g.sourceHealthMu.Lock()
	defer g.sourceHealthMu.Unlock()
	st, ok := g.sourcePenalty[channelID]
	if !ok {
		return 0
	}
	eff := st.effective(time.Now())
	if eff <= 0 {
		delete(g.sourcePenalty, channelID) // 衰减归零：恢复正常优先级
		return 0
	}
	return eff
}

func (g *Gateway) lowerSourcePriority(ch *store.Channel, kind string) {
	if ch == nil {
		return
	}
	g.sourceHealthMu.Lock()
	defer g.sourceHealthMu.Unlock()
	step := 1
	if kind == KindAuth {
		step = 2
		g.sourceAuthFail[ch.ID] = true
	}
	now := time.Now()
	// 在“当前已衰减值”上累加，避免很久以前的失败把降权永久顶在 5。
	score := g.sourcePenalty[ch.ID].effective(now) + step
	if score > maxSourcePenalty {
		score = maxSourcePenalty
	}
	g.sourcePenalty[ch.ID] = sourcePenaltyState{score: score, at: now}
}

func (g *Gateway) restoreSourcePriority(channelID int64) {
	g.sourceHealthMu.Lock()
	defer g.sourceHealthMu.Unlock()
	delete(g.sourcePenalty, channelID)
	delete(g.sourceAuthFail, channelID)
}

// orderedCandidates 计算本轮的尝试顺序：由调度器按「空闲/负载 → 源健康度
// → LRU 轮转」重排。健康度（静态 priority - 动态惩罚）只作为同层同负载时
// 的次级参考，不能覆盖负载轮转——否则被限流降权、尚待恢复的源会被持续
// 排到未降权源之后，永远拿不到被选中的机会（源饥饿），多任务并发时轮转
// 会退化成单源打满（线上曾出现 6 分钟内 21 笔请求全部落在同一源，直到该源
// 被上游 429 才换源，随后批量 congested）。
func (g *Gateway) orderedCandidates(candidates []*store.Channel, model string) []*store.Channel {
	var health map[int64]int
	if len(candidates) > 1 {
		health = make(map[int64]int, len(candidates))
		for _, c := range candidates {
			if p := g.sourcePenaltyFor(c.ID); p != 0 {
				health[c.ID] = p
			}
		}
	}
	return g.Sched.OrderCandidatesWithHealth(candidates, model, health)
}

// Relay 执行一次转发：按令牌的 routeMode 选择候选渠道并依次尝试。
// routeMode: "" / "auto" 自动切换；"failover" 固定最高优先级、故障才切；
// "any" 全渠道全模型。
//
// 调度（并发控制，见 scheduler.go）：候选按负载状态重排——空闲（在途 0）
// 的渠道优先，其次有余量的，最后满载/限流冷却中的；并发槽按渠道×上游
// 模型独立计数（同渠道不同模型互不影响）。全部候选满载时排队等待
// （queue_wait_sec），槽位释放即唤醒重试，而不是把并发硬打给上游。
func (g *Gateway) Relay(ctx context.Context, entryProto string, rawBody []byte, model string, stream bool, requestID string, routeMode string) *RelayResult {
	return g.RelayInPool(ctx, entryProto, rawBody, model, stream, requestID, routeMode, 0)
}

// RelayInPool 在指定模型池内执行一次转发。
// poolID<=0 = 默认池（历史令牌/无 pool_id 数据），候选渠道仅来自该池；
// 池内仍沿用原有路由、加权分摊、故障切换与并发调度逻辑。
func (g *Gateway) RelayInPool(ctx context.Context, entryProto string, rawBody []byte, model string, stream bool, requestID string, routeMode string, poolID int64) *RelayResult {
	return g.RelayInPoolWithConv(ctx, entryProto, rawBody, nil, model, stream, requestID, routeMode, poolID)
}

// RelayInPoolWithConv 与 RelayInPool 相同，但允许调用方传入已解析的
// canonical 请求（Responses 入口在鉴权/校验阶段解析一次，避免重复解析
// 大请求体）。conv 为 nil 时按入口协议在选渠道前解析。
// relayPlan 是一次转发所需的路由计划（候选渠道 + 每渠道上游模型）。
type relayPlan struct {
	poolID     int64
	candidates []*store.Channel
	upModels   map[int64]string
}

// prepareRelayPlan 解析入口协议/渠道池并选出候选渠道（T-17：从主流程拆出）。
func (g *Gateway) prepareRelayPlan(entryProto string, rawBody []byte, conv *wire.ConvRequest, model, routeMode string, poolID int64) (*relayPlan, *wire.ConvRequest, *RelayResult) {
	if entryProto == "responses" && conv == nil {
		parsed, err := wire.ResponsesToConv(rawBody)
		if err != nil {
			return nil, nil, &RelayResult{ErrStatus: http.StatusBadRequest, Err: err, LastKind: KindBadRequest, RequestedModel: model}
		}
		conv = parsed
	}
	if poolID <= 0 {
		poolID = g.St.DefaultPoolID()
	}
	channels, err := g.St.ListChannelsRawByPool(poolID)
	if err != nil {
		return nil, conv, &RelayResult{ErrStatus: 500, Err: fmt.Errorf("list channels: %w", err)}
	}
	candidates := g.Router.SelectCandidatesMode(channels, model, routeMode)
	if len(candidates) == 0 {
		return nil, conv, &RelayResult{ErrStatus: http.StatusNotFound, Err: fmt.Errorf("%w: %q", ErrNoChannel, model)}
	}
	upModels := make(map[int64]string, len(candidates))
	for _, ch := range candidates {
		upModels[ch.ID] = resolveUpstreamModelFor(ch, model)
	}
	return &relayPlan{poolID: poolID, candidates: candidates, upModels: upModels}, conv, nil
}

// acquireRelaySlot 依次做 TPM 同步、熔断判定、共享/本地并发槽与分钟限流（T-17：从主流程拆出）。
// 返回 (lease, isProbe, reason)：reason 为 "" 表示成功；"circuit"/"congested" 表示跳过原因。
func (g *Gateway) acquireRelaySlot(ctx context.Context, ch *store.Channel, upModel string, tpmApplied map[slotKey]bool) (*slotLease, bool, string) {
	tpmKey := slotKey{ch.ID, upModel}
	if !tpmApplied[tpmKey] {
		g.applyChannelTPM(ch, upModel)
		tpmApplied[tpmKey] = true
	}
	allowed, isProbe := g.Breaker.Allow(ch.ID, upModel)
	if !allowed {
		return nil, false, "circuit"
	}
	if g.Shared != nil {
		sharedAllowed, sharedProbe, err := g.Shared.AllowBreaker(ctx, ch.ID, upModel, time.Duration(g.Cfg.BreakerCooldownSec)*time.Second)
		if err == nil && !sharedAllowed {
			return nil, false, "circuit"
		}
		if err == nil {
			isProbe = isProbe || sharedProbe
		}
	}
	sharedLease := ""
	if g.Shared != nil {
		leaseID, err := g.Shared.AcquireSchedulerSlot(ctx, ch.ID, upModel, g.InstanceID, g.Cfg.InitialConcurrency, 5*time.Minute)
		if err != nil || leaseID == "" {
			return nil, false, "congested"
		}
		sharedLease = leaseID
	}
	if !g.Sched.TryAcquire(ch.ID, upModel) {
		if sharedLease != "" {
			_ = g.Shared.ReleaseSchedulerSlot(ctx, sharedLease)
		}
		return nil, false, "congested"
	}
	if g.Shared != nil {
		// 共享限流使用调度器当前生效 TPM：自动 TPM 升高后，
		// 多实例的分钟窗口也应同步放宽，不能在 3/min 处固定封顶。
		tpm := g.Sched.EffectiveTPM(ch.ID, upModel)
		if tpm > 0 {
			ok, rerr := g.Shared.TakeRateLimitToken(ctx, ch.ID, upModel, time.Now().UTC().Truncate(time.Minute).Format(time.RFC3339), tpm)
			if rerr == nil && !ok {
				if sharedLease != "" {
					_ = g.Shared.ReleaseSchedulerSlot(ctx, sharedLease)
				}
				g.Sched.Release(ch.ID, upModel)
				return nil, false, "congested"
			}
		}
	}
	lease := &slotLease{sched: g.Sched, chID: ch.ID, model: upModel}
	if sharedLease != "" {
		lease.shared = g.Shared
		lease.sharedLease = sharedLease
		lease.sharedMax = g.Cfg.MaxConcurrency
		lease.sharedCool = time.Duration(g.Cfg.RateLimitCooldownSec) * time.Second
	}
	return lease, isProbe, ""
}

// handleAttemptFailure 记录一次失败尝试；返回非 nil 表示应立即返回给调用方（T-17：从主流程拆出）。
func (g *Gateway) handleAttemptFailure(requestID string, res *RelayResult, ar *AttemptResult, ch *store.Channel, lease *slotLease, spendLimited map[string]bool, spendKey string) *RelayResult {
	res.LastChannel = ch
	if ar.UpstreamModel != "" {
		res.UpstreamModel = ar.UpstreamModel
	}
	// 记录最后一个上游 HTTP 错误（即使响应体为空也要记状态码，
	// 否则客户端只能收到笼统 502，看不到真实错误码）
	if ar.HTTPStatus != 0 {
		res.LastUpstreamStatus, res.LastUpstreamBody, res.LastUpstreamCT =
			ar.HTTPStatus, ar.Body, ar.RespContentType
		res.LastUpstreamRetryAfter = ar.RespRetryAfter
	}
	lease.finish(ar.FailureKind)
	g.recordFailure(requestID, ar)
	if ar.FailureKind == KindSpendLimit {
		spendLimited[spendKey] = true
	}
	switch ar.FailureKind {
	case KindConvertError:
		// conversion rejected the payload: other channels would reject it too.
		res.ErrStatus, res.Err = http.StatusBadRequest, ar.FailureErr
		res.UpstreamRespBody = res.LastUpstreamBody
		return res
	case KindClientCanceled:
		res.ErrStatus, res.Err = 499, context.Canceled
		return res
	}
	return nil
}

// relayStreamSuccess 组装流式成功结果（槽位在 PumpStream 结束时释放）。
func (g *Gateway) relayStreamSuccess(res *RelayResult, ch *store.Channel, ar *AttemptResult, entryProto, upModel string, isProbe bool, lease *slotLease) *RelayResult {
	st := &streamState{resp: ar.Resp, cancel: ar.Cancel, upWire: channelWire(ch), entry: entryProto, lease: lease}
	if ar.guard != nil {
		st.timedOut = ar.guard.firedByTimeout
	}
	if st.upWire != entryProto && entryProto != "responses" {
		if entryProto == "anthropic" {
			st.converter = &wire.OpenAIChunkToAnthropic{}
		} else {
			st.converter = &wire.AnthropicToOpenAIStream{}
		}
	}
	res.Channel, res.Stream, res.Status = ch, st, ar.HTTPStatus
	res.Usage = TokenUsage{}
	res.UpstreamModel = upModel
	res.UpstreamRequestBody = ar.UpstreamReq
	res.UpstreamReqHeaders = ar.UpstreamReqHeaders
	res.UpstreamStreamCapture = &strings.Builder{}
	g.afterSuccess(ch, upModel, isProbe)
	return res
}

// relayNonStreamSuccess 读取上游响应体、统计 usage、做协议转换并组装成功结果。
// 读取/转换失败时返回 (nil, true) 表示应继续尝试下一个候选。
func (g *Gateway) relayNonStreamSuccess(res *RelayResult, requestID string, ch *store.Channel, ar *AttemptResult, entryProto, model, upModel string, isProbe bool, lease *slotLease) (*RelayResult, bool) {
	usage := TokenUsage{}
	body, rerr := io.ReadAll(io.LimitReader(ar.Resp.Body, 32*1024*1024))
	ar.Resp.Body.Close()
	ar.Cancel()
	if rerr != nil {
		kind, ferr := KindConnection, rerr
		if ar.guard != nil && ar.guard.firedByTimeout() {
			kind = KindTimeout
			ferr = fmt.Errorf("upstream stalled: no data for %s (idle timeout)", ar.guard.Idle())
		}
		lease.finish(kind)
		g.recordFailure(requestID, &AttemptResult{Channel: ch, UpstreamModel: upModel, FailureKind: kind, FailureErr: ferr})
		return nil, true
	}
	upWire := channelWire(ch)
	if upWire == "openai" {
		if u := sniffOpenAIUsage(body); u != nil {
			usage.Prompt, usage.Completion, usage.Total = u.PromptTokens, u.CompletionTokens, u.TotalTokens
			if u.PromptDetails != nil {
				usage.CacheRead = u.PromptDetails.CachedTokens
			}
		}
	} else {
		if u := sniffAnthropicUsage(body); u != nil {
			usage.Prompt = u.InputTokens + u.CacheReadInputTokens + u.CacheCreationInputTokens
			usage.Completion = u.OutputTokens
			usage.CacheRead = u.CacheReadInputTokens
			usage.CacheCreation = u.CacheCreationInputTokens
			usage.fillTotal()
		}
	}
	out, cerr := convertRelayResponse(body, upWire, entryProto, model)
	if cerr != nil {
		lease.finish(KindConvertError)
		g.recordFailure(requestID, &AttemptResult{Channel: ch, UpstreamModel: upModel, FailureKind: KindConvertError, FailureErr: cerr, HTTPStatus: ar.HTTPStatus})
		return nil, true
	}
	lease.finish("") // 非流式成功：响应体已读满，立即释放槽位
	res.Channel, res.Status, res.Body = ch, ar.HTTPStatus, out
	res.Usage = usage
	res.UpstreamModel = upModel
	// 上游响应体自带真实模型名（如 claude-opus-4-5-latest），覆盖我们发送的模型名
	if m := sniffRespModel(body); m != "" {
		res.UpstreamModel = m
	}
	res.UpstreamRequestBody = ar.UpstreamReq
	res.UpstreamReqHeaders = ar.UpstreamReqHeaders
	res.UpstreamResponseBody = body
	g.afterSuccess(ch, upModel, isProbe)
	return res, false
}

// convertRelayResponse 按入口协议/上游协议做必要的响应格式转换。
func convertRelayResponse(body []byte, upWire, entryProto, model string) ([]byte, error) {
	out := body
	switch {
	case entryProto == "responses":
		var convResp *wire.ConvResponse
		var cerr error
		if upWire == "openai" {
			convResp, cerr = wire.OpenAIRespToConv(body)
		} else {
			convResp, cerr = wire.AnthropicRespToConv(body)
		}
		if cerr != nil {
			return nil, cerr
		}
		convResp.Model = model
		return wire.ConvToResponses(convResp)
	case upWire != entryProto:
		var convResp *wire.ConvResponse
		var cerr error
		if upWire == "openai" {
			if convResp, cerr = wire.OpenAIRespToConv(body); cerr == nil {
				convResp.Model = model
				out, cerr = wire.ConvToAnthropicResp(convResp)
			}
		} else {
			if convResp, cerr = wire.AnthropicRespToConv(body); cerr == nil {
				convResp.Model = model
				out, cerr = wire.ConvToOpenAIResp(convResp)
			}
		}
		if cerr != nil {
			return nil, cerr
		}
		return out, nil
	}
	return out, nil
}

// RelayInPoolWithConv 在指定渠道池内转发；结构见 T-17：
// 路由计划 → 候选循环（槽位获取/失败处理/流式或非流式成功）→ 排队收尾。
func (g *Gateway) RelayInPoolWithConv(ctx context.Context, entryProto string, rawBody []byte, conv *wire.ConvRequest, model string, stream bool, requestID string, routeMode string, poolID int64) *RelayResult {
	plan, conv, failed := g.prepareRelayPlan(entryProto, rawBody, conv, model, routeMode, poolID)
	if failed != nil {
		return failed
	}
	candidates, upModels := plan.candidates, plan.upModels

	res := &RelayResult{RequestedModel: model}
	retryBudget := 0
	queueDeadline := time.Now().Add(time.Duration(g.Cfg.QueueWaitSec) * time.Second)
	circuitOpen, congested := 0, 0
	// tpmApplied 记录已把渠道 tpm_limit 同步到调度槽位的渠道：槽位
	// 以实际发往上游的模型为 key，每渠道×模型同步一次即可（渠道编辑
	// 会 Forget 清空槽位，届时重新同步新值）。
	tpmApplied := map[slotKey]bool{}
	// 本次请求中已确认限费的渠道×模型：不再重试；全部候选限费时立即结束。
	spendLimited := map[string]bool{}
	for {
		circuitOpen, congested = 0, 0
		// 每轮都按当前负载重排候选：空闲渠道优先承接新请求；源健康度只
		// 作为同层参考（见 orderedCandidates 的顺序说明，不能反过来）。
		ordered := g.orderedCandidates(candidates, model)
		for _, ch := range ordered {
			if retryBudget >= g.Cfg.MaxAttempts {
				break // 非认证/限额失败的重试预算上限
			}
			upModel := upModels[ch.ID]
			spendKey := fmt.Sprintf("%d|%s", ch.ID, upModel)
			if spendLimited[spendKey] {
				continue
			}
			lease, isProbe, reason := g.acquireRelaySlot(ctx, ch, upModel, tpmApplied)
			switch reason {
			case "circuit":
				circuitOpen++ // 熔断 open / half-open 探测中：跳过不消耗尝试
				continue
			case "congested":
				congested++ // 并发满载 / 429 冷却 / TPM 分钟配额用尽
				continue
			}
			res.Attempts++
			ar := g.attempt(ctx, ch, entryProto, rawBody, conv, stream)
			res.LastKind = ar.FailureKind
			if ar.FailureKind != "" {
				if terminal := g.handleAttemptFailure(requestID, res, ar, ch, lease, spendLimited, spendKey); terminal != nil {
					return terminal
				}
				if failureConsumesAttempt(ar.FailureKind) {
					retryBudget++
				}
				continue
			}
			if stream {
				return g.relayStreamSuccess(res, ch, ar, entryProto, upModel, isProbe, lease)
			}
			if success, shouldContinue := g.relayNonStreamSuccess(res, requestID, ch, ar, entryProto, model, upModel, isProbe, lease); !shouldContinue {
				return success
			}
		}

		// 本轮结束未成功：有尝试发生（已按失败语义处理）或全部候选
		// 熔断/满载。仅当还有满载候选可等、未到尝试上限、未超排队
		// 截止时才继续排队等待，否则跳出收尾。
		if congested == 0 || retryBudget >= g.Cfg.MaxAttempts || time.Now().After(queueDeadline) {
			break
		}
		if res.Attempts > 0 && allCandidatesSpendLimited(candidates, upModels, spendLimited) {
			break
		}
		// 等待槽位释放或 TPM 窗口/冷却到期（Wait 内部按 1s 片轮询）
		if !g.Sched.Wait(ctx, time.Until(queueDeadline)) {
			break // 排队超时或客户端取消
		}
	}

	if res.Attempts == 0 {
		if congested > 0 {
			// 一个上游请求都没发出：全部候选并发满载/TPM 配额/冷却中，
			// 排队超时。给出具体原因与最早可用时间，便于调用方退避重试。
			wait, reason := g.Sched.CongestInfo(candidates, model)
			res.ErrStatus, res.Err = http.StatusTooManyRequests, ErrAllBusy
			res.LastKind = KindCongested
			// ErrDetail 只补充原因，不重复 Err 文本（消息由 HTTP 层拼接）
			tpmNote := g.Cfg.DefaultTPM
			for _, ch := range candidates {
				if ch.TPMLimit > 0 {
					tpmNote = ch.TPMLimit
					break
				}
			}
			res.ErrDetail = fmt.Sprintf("reason=%s, next available in %ds (tpm_limit=%d/min)",
				reason, int(wait.Seconds()+0.999), tpmNote)
			if wait > 0 {
				res.RetryAfterSec = int(wait.Seconds() + 0.999)
			}
			return res
		}
		return &RelayResult{ErrStatus: http.StatusServiceUnavailable, Err: fmt.Errorf("%w: every candidate is circuit-open", ErrAllFailed), LastKind: KindCircuitOpen}
	}
	res.ErrStatus, res.Err = http.StatusBadGateway, ErrAllFailed
	res.UpstreamRespBody = res.LastUpstreamBody
	return res
}

// afterSuccess resets the breaker (recording recovery via probe).
func (g *Gateway) afterSuccess(ch *store.Channel, upModel string, wasProbe bool) {
	g.restoreSourcePriority(ch.ID)
	if g.Shared != nil {
		_, _ = g.Shared.RecordBreakerResult(context.Background(), ch.ID, upModel, true, g.Cfg.BreakerThreshold, time.Duration(g.Cfg.BreakerCooldownSec)*time.Second)
	}
	if action := g.Breaker.RecordSuccess(ch.ID, upModel); action != "" && wasProbe {
		g.insertFailureLog(&store.FailureLog{
			ChannelID: ch.ID, ChannelName: ch.Name, Provider: ch.Provider,
			UpstreamModel: upModel, Kind: action,
			Detail: "channel recovered via half-open probe",
		})
	}
}

// recordFailure writes a failure log row and feeds the breaker.
// detail 带上上游真实错误消息（从错误响应体提取），外部看故障记录
// 不用再点开 upstream_body 就能知道具体原因；完整响应体仍全量存档。
func (g *Gateway) recordFailure(requestID string, ar *AttemptResult) {
	ch := ar.Channel
	action := ""
	if isDisablingKind(ar.FailureKind) {
		// 仅 token 失效（401/403）才累积熔断；其余失败由调度器降温
		action = g.Breaker.RecordFailure(ch.ID, ar.UpstreamModel)
		if g.Shared != nil {
			if a, err := g.Shared.RecordBreakerResult(context.Background(), ch.ID, ar.UpstreamModel, false, g.Cfg.BreakerThreshold, time.Duration(g.Cfg.BreakerCooldownSec)*time.Second); err == nil && a != "" {
				action = a
			}
		}
	}
	if shouldDegradeSource(ar.FailureKind) {
		g.lowerSourcePriority(ch, ar.FailureKind)
	}
	detail := ""
	if ar.FailureErr != nil {
		detail = ar.FailureErr.Error()
	}
	if msg := UpstreamErrorMessage(ar.Body); msg != "" {
		if detail == "" {
			detail = msg
		} else {
			detail = detail + ": " + msg
		}
	}
	if ar.FailureKind == KindAuth {
		detail += "；认证失败：已降低该模型源优先级，需要用户确认停用或更换密钥"
	} else if ar.FailureKind == KindSpendLimit || ar.FailureKind == KindRateLimited || ar.FailureKind == KindRateLimitedCloud || ar.FailureKind == KindRateLimitedChannel {
		detail += "；模型限额：已降低该模型源优先级，恢复可用后自动提升"
	}
	if len(detail) > 800 {
		detail = detail[:800]
	}
	g.log.Warn("upstream failure",
		"request_id", requestID, "channel", ch.Name, "kind", ar.FailureKind,
		"status", ar.HTTPStatus, "detail", detail, "breaker", action)
	upBody := ""
	if len(ar.Body) > 0 {
		upBody = string(ar.Body) // 上游错误响应体全量存储，不做筛选截断
	}
	g.insertFailureLog(&store.FailureLog{
		RequestID: requestID, ChannelID: ch.ID, ChannelName: ch.Name,
		Provider: ch.Provider, UpstreamModel: ar.UpstreamModel,
		Kind: ar.FailureKind, HTTPStatus: ar.HTTPStatus, Detail: detail,
		UpstreamBody: upBody,
	})
}

// UpstreamErrorMessage 从上游错误响应体提取人类可读的错误消息
// （openai/anthropic 两种方言 + 扁平形态），供故障日志 detail 与
// 错误透传摘要使用。解析失败返回空串。
func UpstreamErrorMessage(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var e struct {
		Error json.RawMessage `json:"error"`
		// anthropic: {"type":"error","error":{"type":..,"message":..}}
		Type    string `json:"type"`
		Message string `json:"message"`
		Code    any    `json:"code"`
	}
	if err := json.Unmarshal(body, &e); err != nil {
		return ""
	}
	if len(e.Error) > 0 {
		// error 为对象：取 message（+code 前缀）；为字符串：直接用
		var eo struct {
			Message string `json:"message"`
			Code    any    `json:"code"`
			Type    string `json:"type"`
		}
		if err := json.Unmarshal(e.Error, &eo); err == nil && (eo.Message != "" || eo.Code != nil) {
			return joinErrParts(eo.Code, eo.Type, eo.Message)
		}
		var es string
		if err := json.Unmarshal(e.Error, &es); err == nil && es != "" {
			return es
		}
	}
	if e.Message != "" || e.Code != nil {
		return joinErrParts(e.Code, e.Type, e.Message)
	}
	return ""
}

// joinErrParts 拼装 code/type/message 为一条简洁的错误描述。
func joinErrParts(code any, typ, msg string) string {
	parts := make([]string, 0, 2)
	switch v := code.(type) {
	case string:
		if v != "" {
			parts = append(parts, v)
		}
	case float64:
		parts = append(parts, fmt.Sprintf("%.0f", v))
	}
	if typ != "" && typ != "error" {
		parts = append(parts, typ)
	}
	if msg != "" {
		parts = append(parts, msg)
	}
	out := strings.Join(parts, ": ")
	if runes := []rune(out); len(runes) > 400 {
		out = string(runes[:400]) + "…"
	}
	return out
}

// insertFailureLog 把故障日志投递到异步队列：调用方（转发路径）不被 DB 写入阻塞。
// 队列满时丢弃并计数告警（故障日志允许少量丢失，不能拖慢/阻塞转发）。
func (g *Gateway) insertFailureLog(l *store.FailureLog) {
	if l == nil {
		return
	}
	// 同步模式（单机版/测试）：直接写库，失败记录立即可查。
	if g.failureLogCh == nil {
		if g.failureLogWriter != nil {
			if err := g.failureLogWriter(l); err != nil {
				g.log.Error("insert failure log", "err", err)
			}
		}
		return
	}
	g.failureLogMu.RLock()
	defer g.failureLogMu.RUnlock()
	if g.failureLogClosed {
		return
	}
	g.failureLogPending.Add(1)
	select {
	case g.failureLogCh <- l:
	default:
		g.failureLogPending.Add(-1)
		dropped := g.failureLogDropped.Add(1)
		if dropped == 1 || dropped%100 == 0 {
			g.log.Warn("failure log queue full; dropping log", "dropped_total", dropped)
		}
	}
}

// failureLogWorker 串行批量写入故障日志，直到 Close 关闭队列。
func (g *Gateway) failureLogWorker() {
	defer g.failureLogWG.Done()
	for l := range g.failureLogCh {
		if g.failureLogWriter != nil {
			if err := g.failureLogWriter(l); err != nil {
				g.log.Error("insert failure log", "err", err)
			}
		}
		g.failureLogPending.Add(-1)
	}
}

// FlushFailureLogs 等待队列中的故障日志写完（测试/优雅关闭使用）。
func (g *Gateway) FlushFailureLogs(timeout time.Duration) bool {
	if g == nil || g.failureLogCh == nil {
		return true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if g.failureLogPending.Load() == 0 {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return g.failureLogPending.Load() == 0
}

// Close 停止异步日志写协程并冲刷队列（Gateway 被热替换/进程退出时调用）。
func (g *Gateway) Close() {
	if g == nil {
		return
	}
	if g.failureLogStop == nil {
		g.CloseIdleConnections()
		return
	}
	g.failureLogMu.Lock()
	if g.failureLogClosed {
		g.failureLogMu.Unlock()
		return
	}
	g.failureLogClosed = true
	close(g.failureLogStop)
	close(g.failureLogCh)
	g.failureLogMu.Unlock()
	g.failureLogWG.Wait()
	g.CloseIdleConnections()
}

// RecordStreamOutcome feeds the breaker after a stream ended abnormally.
// kind should be KindStreamError or KindClientCanceled.
func (g *Gateway) RecordStreamOutcome(requestID string, ch *store.Channel, upModel string, kind string, detail string) {
	if kind == "" {
		return
	}
	g.recordFailure(requestID, &AttemptResult{Channel: ch, UpstreamModel: upModel, FailureKind: kind, FailureErr: errors.New(detail)})
}

// TestChannel probes one channel with a tiny chat request in its own
// protocol (admin health check). No failover, no breaker effects.
func (g *Gateway) TestChannel(ctx context.Context, ch *store.Channel) *AttemptResult {
	proto := channelWire(ch)
	body, err := json.Marshal(map[string]any{
		"model":      ch.ModelName,
		"messages":   []map[string]string{{"role": "user", "content": "ping"}},
		"max_tokens": 8,
	})
	if err != nil {
		return &AttemptResult{Channel: ch, FailureKind: KindConvertError, FailureErr: err}
	}
	return g.attempt(ctx, ch, proto, body, nil, false)
}

// PumpStream copies the upstream SSE stream to the client, translating
// events when protocols differ, sniffing usage along the way. Headers must
// already be sent. Returns final usage and, on abnormal termination, the
// failure kind.
// 并发槽（st.lease）不在本函数释放：返回的 kind 可能是"客户端收完终止
// 事件后关闭连接"的收尾噪音，HTTP 层（public.go）清洗出最终结果后再
// 结算槽位（成功喂升限学习 / 失败喂降限 / 取消中性只释放）。
func (g *Gateway) PumpStream(ctx context.Context, w io.Writer, flush func(), res *RelayResult) (usage TokenUsage, kind string) {
	usage = TokenUsage{}
	st := res.Stream
	defer func() {
		st.resp.Body.Close()
		if st.cancel != nil {
			st.cancel()
		}
	}()

	upBody := io.Reader(st.resp.Body)
	if res.UpstreamStreamCapture != nil {
		// Capture the raw upstream stream verbatim for the request log.
		upBody = io.TeeReader(st.resp.Body, res.UpstreamStreamCapture)
	}

	if st.entry == "responses" {
		return g.pumpResponsesStream(ctx, w, flush, res, st, upBody)
	}

	anthropicClient := st.entry == "anthropic"
	sw := wire.NewSSEWriter(w, anthropicClient)
	uw := st.upWire

	if uw == st.entry {
		// Same protocol: forward raw frames verbatim, sniffing usage.
		err := wire.ForEachRawFrame(upBody, func(frame []byte, ev wire.SSEEvent) error {
			if werr := sw.Raw(frame); werr != nil {
				return errClientWrite
			}
			flush()
			sniffStreamUsage(uw, ev.Name, ev.Data, &usage, &res.UpstreamModel)
			return nil
		})
		usage.fillTotal()
		return usage, streamExitKind(ctx, err, st.timedOut)
	}

	// Cross-protocol conversion.
	var streamErr error
	if anthropicClient {
		// OpenAI upstream → Anthropic client.
		conv := st.converter.(*wire.OpenAIChunkToAnthropic)
		sniffModel := func(data []byte) {
			var cm struct {
				Model string `json:"model"`
			}
			if err := json.Unmarshal(data, &cm); err == nil && cm.Model != "" {
				res.UpstreamModel = cm.Model
			}
		}
		defer func() {
			// 流正常结束后补发最终 message_delta（含 usage）+ message_stop
			if streamErr == nil {
				if ferr := conv.Flush(sw); ferr != nil {
					streamErr = errClientWrite
				}
			}
		}()
		streamErr = wire.ScanSSE(upBody, func(ev wire.SSEEvent) error {
			d := string(ev.Data)
			if d == "" || d == "[DONE]" {
				return nil
			}
			var chunk wire.OpenAIChunk
			if err := json.Unmarshal(ev.Data, &chunk); err != nil {
				return nil // skip malformed chunk rather than kill the stream
			}
			sniffModel(ev.Data)
			if err := conv.Convert(&chunk, sw); err != nil {
				return err
			}
			flush()
			if chunk.Usage != nil {
				usage.Prompt, usage.Completion, usage.Total =
					chunk.Usage.PromptTokens, chunk.Usage.CompletionTokens, chunk.Usage.TotalTokens
			}
			return nil
		})
	} else {
		// Anthropic upstream → OpenAI client.
		conv := st.converter.(*wire.AnthropicToOpenAIStream)
		streamErr = wire.ScanSSE(upBody, func(ev wire.SSEEvent) error {
			if len(ev.Data) == 0 || string(ev.Data) == "[DONE]" {
				return nil
			}
			var data map[string]any
			if err := json.Unmarshal(ev.Data, &data); err != nil {
				return nil
			}
			if err := conv.Convert(ev.Name, data, sw); err != nil {
				return err
			}
			flush()
			sniffStreamUsage("anthropic", ev.Name, ev.Data, &usage, &res.UpstreamModel)
			return nil
		})
		if streamErr == nil {
			if derr := sw.Done(); derr != nil {
				streamErr = errClientWrite
			}
			flush()
		}
	}
	if errors.Is(streamErr, errClientWrite) {
		usage.fillTotal()
		return usage, KindClientCanceled
	}
	if streamErr != nil {
		if st.timedOut != nil && st.timedOut() {
			// 空闲超时：上游连续 timeout 时长没有任何新数据（真挂起）
			usage.fillTotal()
			return usage, KindTimeout
		}
		if errors.Is(streamErr, context.Canceled) || ctx.Err() != nil {
			usage.fillTotal()
			return usage, KindClientCanceled
		}
		usage.fillTotal()
		return usage, KindStreamError
	}
	usage.fillTotal()
	return usage, ""
}

// pumpResponsesStream 把上游 chat/messages SSE 翻译为 Responses 事件流。
// 事件编码/状态机在 wire.ResponsesSSEWriter；这里只负责读上游、嗅探
// usage/model、区分失败类型并给出 response.failed。
func (g *Gateway) pumpResponsesStream(ctx context.Context, w io.Writer, flush func(), res *RelayResult, st *streamState, upBody io.Reader) (TokenUsage, string) {
	usage := TokenUsage{}
	model := res.RequestedModel
	if model == "" {
		model = res.UpstreamModel
	}
	rw := wire.NewResponsesSSEWriter(w, model, flush)
	if err := rw.Start(); err != nil {
		return usage, KindClientCanceled
	}
	conv := wire.NewResponsesStreamConverter(rw)

	var streamErr error
	if st.upWire == "openai" {
		streamErr = wire.ScanSSE(upBody, func(ev wire.SSEEvent) error {
			d := strings.TrimSpace(string(ev.Data))
			if d == "" || d == "[DONE]" {
				return nil
			}
			var chunk wire.OpenAIChunk
			if err := json.Unmarshal(ev.Data, &chunk); err != nil {
				return nil // 跳过坏块，不杀流
			}
			if chunk.Model != "" {
				res.UpstreamModel = chunk.Model
			}
			if err := conv.OpenAIChunk(&chunk); err != nil {
				return err
			}
			if chunk.Usage != nil {
				usage.Prompt, usage.Completion, usage.Total =
					chunk.Usage.PromptTokens, chunk.Usage.CompletionTokens, chunk.Usage.TotalTokens
				if chunk.Usage.PromptDetails != nil {
					usage.CacheRead = chunk.Usage.PromptDetails.CachedTokens
				}
			}
			return nil
		})
	} else {
		streamErr = wire.ScanSSE(upBody, func(ev wire.SSEEvent) error {
			if len(ev.Data) == 0 || string(ev.Data) == "[DONE]" {
				return nil
			}
			var data map[string]any
			if err := json.Unmarshal(ev.Data, &data); err != nil {
				return nil
			}
			if err := conv.AnthropicEvent(ev.Name, data); err != nil {
				return err
			}
			sniffStreamUsage("anthropic", ev.Name, ev.Data, &usage, &res.UpstreamModel)
			return nil
		})
	}

	usage.fillTotal()
	if streamErr != nil {
		kind := streamExitKind(ctx, streamErr, st.timedOut)
		if kind != KindClientCanceled {
			_ = rw.Fail(responsesFailureCode(kind), "upstream stream error: "+streamErr.Error())
		}
		return usage, kind
	}
	if err := rw.Finish(wire.ResponsesUsage{Input: usage.Prompt, Output: usage.Completion, CacheRead: usage.CacheRead}); err != nil {
		return usage, KindClientCanceled
	}
	return usage, ""
}

// responsesFailureCode 把 relay 失败类型映射为 Responses error.code。
func responsesFailureCode(kind string) string {
	switch kind {
	case KindTimeout:
		return "timeout"
	case KindStreamError:
		return "stream_error"
	case KindClientCanceled:
		return "client_canceled"
	default:
		return "upstream_error"
	}
}

var errClientWrite = errors.New("client write failed")

// streamExitKind maps a passthrough loop error to a failure kind.
// timedOut 非 nil 时优先区分空闲超时：流被空闲超时掐断记 KindTimeout
// 而不是误判为客户端取消。
func streamExitKind(ctx context.Context, err error, timedOut func() bool) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, errClientWrite) {
		return KindClientCanceled
	}
	if timedOut != nil && timedOut() {
		return KindTimeout
	}
	if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return KindClientCanceled
	}
	return KindStreamError
}

// sniffStreamUsage extracts usage fields from one SSE data payload.
// sniffRespModel 从非流式上游响应体提取真实模型名（openai/anthropic 均为顶层 model 字段）。
func sniffRespModel(body []byte) string {
	var m struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &m); err != nil {
		return ""
	}
	return m.Model
}

func sniffStreamUsage(upWire string, evName string, data []byte, usage *TokenUsage, model *string) {
	if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
		return
	}
	if upWire == "openai" {
		var chunk wire.OpenAIChunk
		if err := json.Unmarshal(data, &chunk); err == nil {
			if chunk.Model != "" && model != nil {
				*model = chunk.Model // 上游真实模型（如 claude-opus-4-5-latest）
			}
			if chunk.Usage == nil {
				return
			}
			usage.Prompt, usage.Completion, usage.Total =
				chunk.Usage.PromptTokens, chunk.Usage.CompletionTokens, chunk.Usage.TotalTokens
			if chunk.Usage.PromptDetails != nil {
				usage.CacheRead = chunk.Usage.PromptDetails.CachedTokens
			}
		}
		return
	}
	var ev struct {
		Type    string `json:"type"`
		Message struct {
			Model string              `json:"model"`
			Usage wire.AnthropicUsage `json:"usage"`
		} `json:"message"`
		Usage wire.AnthropicUsage `json:"usage"`
	}
	if err := json.Unmarshal(data, &ev); err != nil {
		return
	}
	// 部分上游的 data 不带 "type" 字段，只有 SSE event: 行——用事件名兜底
	etype := ev.Type
	if etype == "" {
		etype = evName
	}
	switch etype {
	case "message_start":
		if ev.Message.Model != "" && model != nil {
			*model = ev.Message.Model // 上游真实模型
		}
		mergeAnthropicUsage(usage, ev.Message.Usage)
	case "message_delta":
		// 部分上游把真实 usage 放在 message_delta（message_start 全 0），
		// usage 为累计语义，各字段取已见最大值合并
		mergeAnthropicUsage(usage, ev.Usage)
	}
	// Note: total is finalized once at the end of the stream (PumpStream),
	// not here — intermediate events would freeze a partial sum.
}

// mergeAnthropicUsage 合并一次 usage 快照：输入总量含缓存读取/写入，
// 各字段只增不减（usage 事件为累计语义）。
func mergeAnthropicUsage(usage *TokenUsage, u wire.AnthropicUsage) {
	if p := u.InputTokens + u.CacheReadInputTokens + u.CacheCreationInputTokens; p > usage.Prompt {
		usage.Prompt = p
	}
	if u.CacheReadInputTokens > usage.CacheRead {
		usage.CacheRead = u.CacheReadInputTokens
	}
	if u.CacheCreationInputTokens > usage.CacheCreation {
		usage.CacheCreation = u.CacheCreationInputTokens
	}
	if u.OutputTokens > usage.Completion {
		usage.Completion = u.OutputTokens
	}
}

// ---- usage sniffing for non-stream bodies ----

func sniffOpenAIUsage(body []byte) *wire.OpenAIUsage {
	var resp struct {
		Usage *wire.OpenAIUsage `json:"usage"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil
	}
	return resp.Usage
}

func sniffAnthropicUsage(body []byte) *wire.AnthropicUsage {
	var resp struct {
		Usage *wire.AnthropicUsage `json:"usage"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil
	}
	return resp.Usage
}
