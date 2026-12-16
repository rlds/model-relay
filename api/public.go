package api

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
	"github.com/rlds/model-relay/wire"
)

// handlePublic returns the data-plane handler for the given client-facing
// protocol ("openai" → /v1/chat/completions, "anthropic" → /v1/messages).
func (s *Server) handlePublic(entry string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requestID := newRequestID()
		start := time.Now()

		// 1. Authenticate the caller.
		tok, authErr := s.authenticate(r)
		if authErr != "" {
			writeError(w, http.StatusUnauthorized, entry, authErr)
			s.insertRequestLog(requestID, entry, "", nil, nil, 0, 0, gateway.TokenUsage{}, false, authErr, "unauthorized", time.Since(start), "", "", "", "", "", nil)
			return
		}

		// 2. Parse the request body.
		body, err := parseBody(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, entry, "failed to read request body: "+err.Error())
			return
		}

		// 2.5 会话关联提取（头 + 身份字段 + 客户端元信息）。
		sess := extractSession(entry, r, body)

		// 3. Extract model + stream flag from either dialect.
		model, stream, perr := extractMeta(entry, body)
		if perr != "" {
			writeError(w, http.StatusBadRequest, entry, perr)
			s.insertRequestLog(requestID, entry, model, tok, nil, 0, 0, gateway.TokenUsage{}, stream, perr, "bad_request", time.Since(start), string(body), "", "", "", "", &sess)
			return
		}

		// 4. Model restriction for the token.
		if len(tok.AllowedModels) > 0 && !tok.AllowedModels.Contains(model) {
			msg := fmt.Sprintf("token %q is not allowed to use model %q", tok.Name, model)
			writeError(w, http.StatusForbidden, entry, msg)
			s.insertRequestLog(requestID, entry, model, tok, nil, 0, 0, gateway.TokenUsage{}, stream, msg, "bad_request", time.Since(start), string(body), "", "", "", "", &sess)
			return
		}

		// 4.5 Responses 请求在选渠道前解析一次：previous_response_id /
		// background / 多模态输入等不支持项在这里给出结构化 400，避免把
		// 请求发到上游后才失败。
		var convReq *wire.ConvRequest
		if entry == "responses" {
			parsed, cerr := wire.ResponsesToConv(body)
			if cerr != nil {
				status := http.StatusBadRequest
				msg := cerr.Error()
				var re *wire.ResponsesError
				if errors.As(cerr, &re) {
					if re.Status != 0 {
						status = re.Status
					}
					writeResponsesError(w, re)
				} else {
					writeError(w, status, entry, msg)
				}
				s.insertRequestLog(requestID, entry, model, tok, nil, status, 0, gateway.TokenUsage{}, stream, msg, "bad_request", time.Since(start), string(body), "", "", "", "", &sess)
				return
			}
			convReq = parsed
		}

		// 5. Relay with failover. The response writer tees every byte sent
		// to the client so the log keeps the complete stream/content.
		tw := &teeWriter{ResponseWriter: w}
		// 令牌绑定的模型池决定候选渠道；pool_id=0 的旧令牌走默认池。
		res := s.gw.RelayInPoolWithConv(r.Context(), entry, body, convReq, model, stream, requestID, tok.RouteMode, tok.PoolID)

		// 6a. Error path: nothing selected.
		if res.Stream == nil && res.Channel == nil {
			status := res.ErrStatus
			if status == 0 {
				status = http.StatusBadGateway
			}
			msg := "relay failed"
			if res.Err != nil {
				msg = res.Err.Error()
			}
			if status == 499 { // client went away: bare response
				w.WriteHeader(499)
				s.insertRequestLog(requestID, entry, model, tok, nil, status, res.Attempts, res.Usage, stream, "client_canceled", "client_canceled", time.Since(start), string(body), "", res.UpstreamModel, string(res.UpstreamRequestBody), "", &sess)
				return
			}
			// 上游实际报错原样透传：全部候选失败时，把最后一个上游的
			// 状态码 / Content-Type / Retry-After / 完整响应体（含空体）
			// 返回给客户端——外部既能拿到真实错误码，也能拿到渠道的
			// 原始错误文案（如 429 的 tpm_rate_limit_exceeded 详情）。
			if res.LastUpstreamStatus != 0 {
				ct := res.LastUpstreamCT
				if ct == "" {
					ct = "application/json"
				}
				w.Header().Set("Content-Type", ct)
				if ra := res.LastUpstreamRetryAfter; ra != "" {
					w.Header().Set("Retry-After", ra)
				} else if res.LastUpstreamStatus == http.StatusTooManyRequests {
					w.Header().Set("Retry-After", "5")
				}
				w.WriteHeader(res.LastUpstreamStatus)
				// 响应体原样（可能为空：上游只回状态码，此时客户端仍
				// 能看到正确错误码，而不是后退成 502）
				_, _ = w.Write(res.LastUpstreamBody)
				summary := upstreamErrSummary(res.LastUpstreamBody)
				if summary == "" {
					summary = "(empty upstream body)"
				}
				logMsg := fmt.Sprintf("%s (upstream %d: %s)", msg, res.LastUpstreamStatus, summary)
				s.insertRequestLog(requestID, entry, model, tok, res.LastChannel, res.LastUpstreamStatus, res.Attempts, res.Usage, stream, logMsg, res.LastKind, time.Since(start), string(body), "", res.UpstreamModel, string(res.UpstreamRequestBody), string(res.LastUpstreamBody), &sess)
				return
			}
			// 中继自身产生的错误（排队超时/熔断全开等）：错误体里给出
			// 可操作的具体原因（原因代码 + 最早可用秒数），并带 Retry-After。
			if res.ErrDetail != "" {
				msg += ": " + res.ErrDetail
			}
			ra := res.RetryAfterSec
			if ra <= 0 && status == http.StatusTooManyRequests {
				ra = 1
			}
			if ra > 0 {
				w.Header().Set("Retry-After", fmt.Sprintf("%d", ra))
			}
			if entry == "responses" {
				var re *wire.ResponsesError
				if errors.As(res.Err, &re) {
					writeResponsesError(w, re)
					reStatus := re.Status
					if reStatus == 0 {
						reStatus = http.StatusBadRequest
					}
					s.insertRequestLog(requestID, entry, model, tok, res.LastChannel, reStatus, res.Attempts, res.Usage, stream, msg, res.LastKind, time.Since(start), string(body), "", res.UpstreamModel, string(res.UpstreamRequestBody), string(res.UpstreamRespBody), &sess)
					return
				}
			}
			writeError(w, status, entry, msg)
			s.insertRequestLog(requestID, entry, model, tok, res.LastChannel, status, res.Attempts, res.Usage, stream, msg, res.LastKind, time.Since(start), string(body), "", res.UpstreamModel, string(res.UpstreamRequestBody), string(res.UpstreamRespBody), &sess)
			return
		}

		// 6b. Non-stream success.
		if res.Stream == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(res.Status)
			_, _ = w.Write(res.Body)
			sess.UpHdrs = res.UpstreamReqHeaders
			s.insertRequestLog(requestID, entry, model, tok, res.Channel, res.Status, res.Attempts, res.Usage, false, "", "", time.Since(start), string(body), string(res.Body), res.UpstreamModel, string(res.UpstreamRequestBody), string(res.UpstreamResponseBody), &sess)
			return
		}

		// 6c. Streaming success: headers first, then pump.
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(res.Status)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		stopLeaseRenew := res.StartLeaseRenew(r.Context(), 5*time.Minute)
		usage, kind := s.gw.PumpStream(r.Context(), tw, func() {
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}, res)
		if kind != "" && clientGotCompleteStream(entry, tw.String()) {
			// 终止事件（openai=[DONE] / anthropic=message_stop）已送达客户端，
			// 客户端随后正常关闭连接造成的取消/写失败只是收尾噪音，不算失败。
			kind = ""
		}
		stopLeaseRenew()
		// 流结束：结算并发槽（成功喂升限学习；取消中性只释放）
		res.SettleStream(kind)
		finalErr := ""
		if kind != "" {
			finalErr = kind
			s.gw.RecordStreamOutcome(requestID, res.Channel, res.UpstreamModel, kind, "stream terminated abnormally")
		}
		sess.UpHdrs = res.UpstreamReqHeaders
		s.insertRequestLog(requestID, entry, model, tok, res.Channel, res.Status, res.Attempts, usage, true, finalErr, kind, time.Since(start), string(body), tw.String(), res.UpstreamModel, string(res.UpstreamRequestBody), res.UpstreamStreamCapture.String(), &sess)
	}
}

// upstreamErrSummary 生成上游错误响应体的短摘要（用于请求日志 error 列，
// 完整响应体已原样透传给客户端并存档 upstream_response_body）。
func upstreamErrSummary(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	if msg := gateway.UpstreamErrorMessage(body); msg != "" {
		return msg
	}
	if len(body) > 200 {
		return string(body[:200]) + "…"
	}
	return string(body)
}

// teeWriter captures the complete client-facing response bytes while
// forwarding them, so streaming replies can be stored verbatim.
type teeWriter struct {
	http.ResponseWriter
	buf strings.Builder
}

// clientGotCompleteStream 判断客户端是否已收到其协议的终止事件：
// openai 客户端 = data: [DONE]；anthropic 客户端 = message_stop 事件；
// responses 客户端 = response.completed 事件（无 [DONE] 尾帧）。
// 收到即认为响应完整交付，之后的连接关闭错误不改变记录结果。
func clientGotCompleteStream(entry string, sent string) bool {
	tail := strings.TrimRight(sent, "\n\r\t ")
	if entry == "openai" {
		return strings.HasSuffix(tail, "data: [DONE]")
	}
	if entry == "responses" {
		return strings.Contains(tail, `"type":"response.completed"`)
	}
	return strings.HasSuffix(tail, `"type":"message_stop"}`)
}

func (t *teeWriter) Write(p []byte) (int, error) {
	n, err := t.ResponseWriter.Write(p)
	if n > 0 {
		t.buf.Write(p[:n]) // 只记真正送达的字节，失败的写入不算
	}
	return n, err
}

func (t *teeWriter) Flush() {
	if f, ok := t.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (t *teeWriter) String() string { return t.buf.String() }

// authenticate resolves the presented key to a usable token record.
func (s *Server) authenticate(r *http.Request) (*store.Token, string) {
	secret := presentedSecret(r)
	if secret == "" {
		return nil, "missing API key (Authorization: Bearer … or x-api-key)"
	}
	tok, err := s.st.FindTokenBySecret(secret)
	if err != nil {
		return nil, "invalid API key"
	}
	if reason := tok.TokenUsable(); reason != "" {
		return nil, reason
	}
	s.st.TouchToken(tok.ID)
	return tok, ""
}

// extractMeta pulls the model name and stream flag out of the request body.
func extractMeta(entry string, body []byte) (model string, stream bool, errMsg string) {
	var meta struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &meta); err != nil {
		return "", false, "invalid JSON body: " + err.Error()
	}
	if meta.Model == "" {
		return "", false, "missing required field: model"
	}
	return meta.Model, meta.Stream, ""
}

// handleListModels serves GET /v1/models (OpenAI dialect).
func (s *Server) handleListModels(w http.ResponseWriter, r *http.Request) {
	channels, err := s.st.ListChannels()
	if err != nil {
		writeInternalError(w, err)
		return
	}
	data := make([]map[string]any, 0)
	for _, m := range gateway.AvailableModels(channels) {
		data = append(data, map[string]any{
			"id": m, "object": "model", "owned_by": "model-relay",
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

// clientHeaderRedact 客户端请求头脱敏名单。
// 已按要求取消脱敏：日志用于分析请求与排查问题，需要看到完整请求头
// （含 Authorization / x-api-key / cookie）——仅本机管理台可访问。
var clientHeaderRedact = map[string]bool{}

// clientHeadersJSON 序列化客户端请求头（键小写、全量保留）。
func clientHeadersJSON(h http.Header) string {
	if len(h) == 0 {
		return ""
	}
	out := make(map[string]any, len(h))
	for k, vs := range h {
		lk := strings.ToLower(k)
		if clientHeaderRedact[lk] {
			masked := make([]string, len(vs))
			for i, v := range vs {
				if len(v) > 12 {
					masked[i] = v[:8] + "****"
				} else {
					masked[i] = "****"
				}
			}
			out[lk] = masked
			continue
		}
		out[lk] = vs
	}
	b, err := json.Marshal(out)
	if err != nil {
		return ""
	}
	return string(b)
}

// sessionExtract is the session correlation result for one request.
type sessionExtract struct {
	ID      string // 规范化 session id（空 = 无法关联）
	Source  string // hdr | anthropic_meta | openai_user
	ClintJS string // client_meta JSON
	Headers string // 客户端完整请求头 JSON（敏感头脱敏）
	UpHdrs  string // 上游请求头 JSON（网关回传，敏感头脱敏）
}

// extractSession 解析调用方请求的会话关联字段：
//  1. 显式头 X-Session-Id（任意入口，推荐 openai 协议调用方使用）
//  2. Responses body prompt_cache_key / client_metadata 中的会话标识
//  3. anthropic body metadata.user_id 中的 session_<uuid> 段
//     （Claude Code 形如 user_<hex>_account_<uuid>_session_<uuid>）
//  4. openai body user 字段（终端用户 id，非会话，仅记录）——不作为会话 id
func extractSession(entry string, r *http.Request, body []byte) sessionExtract {
	out := sessionExtract{}
	cm := map[string]any{}
	out.Headers = clientHeadersJSON(r.Header)
	if ua := r.Header.Get("User-Agent"); ua != "" {
		cm["user_agent"] = ua
	}
	if xrid := r.Header.Get("X-Request-Id"); xrid != "" {
		cm["x_request_id"] = xrid
	}
	for _, hn := range []string{"X-Session-Id", "X-Session-Affinity", "Session-Id"} {
		if sid := r.Header.Get(hn); sid != "" {
			out.ID, out.Source = sid, "hdr"
			break
		}
	}
	if out.ID == "" && entry == "responses" {
		// Codex 用 prompt_cache_key 标识会话；client_metadata 可能携带
		// conversation/thread id（不同版本字段名不同）。
		var probe struct {
			PromptCacheKey string          `json:"prompt_cache_key"`
			ClientMetadata json.RawMessage `json:"client_metadata"`
		}
		if err := json.Unmarshal(body, &probe); err == nil {
			if len(probe.ClientMetadata) > 0 && string(probe.ClientMetadata) != "null" {
				cm["client_metadata"] = probe.ClientMetadata
			}
			if sid := store.ResponsesSessionID(body); sid != "" {
				out.ID, out.Source = sid, "responses_prompt_cache_key"
			}
		}
	}
	if out.ID == "" {
		var probe struct {
			Metadata struct {
				UserID string `json:"user_id"`
			} `json:"metadata"`
			User string `json:"user"`
		}
		_ = json.Unmarshal(body, &probe)
		if probe.User != "" {
			cm["body_user"] = probe.User
		}
		// user_id 有两种形态（见 store.RealSessionID）：内嵌 JSON 字符串
		//（新版）{"device_id":…,"session_id":"<uuid>"}；扁平串（旧版）
		// user_<hex>_account_<uuid>_session_<uuid>
		if realID := store.RealSessionID(body); realID != "" {
			out.ID, out.Source = realID, "anthropic_meta"
		}
		if out.ID == "" {
			if derived := deriveSessionID(body); derived != "" {
				// 无显式会话字段：以首个非机器注入 user 消息哈希推断会话
				out.ID, out.Source = derived, "derived_first_user"
			}
		}
	}
	if b, err := json.Marshal(cm); err == nil && len(b) > 2 {
		out.ClintJS = string(b)
	}
	return out
}

// deriveSessionID 无显式会话字段时的降级推断：取首条 user 消息全文的
// sha256 前 16 hex。同一会话的消息序列共享同一起点（未压缩时是真实
// 首问，压缩后是 checkpoint 指令），跨会话碰撞需要两条 8KB+ 文本完全
// 一致，实际不可能。
// deriveSessionID 无显式会话字段时的降级推断（v2）：取首个非机器注入的
// user 消息 content 原文 sha256 前 16 hex。v1 取字面首条 user 消息，被
// dsh 注入的策略通知等机器文本抢占，导致名称错误且不同会话可能因相同
// 模板文本被错误合并；v2 跳过机器消息。
func deriveSessionID(body []byte) string {
	raw, _, ok := store.FirstRealUser(body)
	if !ok {
		return ""
	}
	sum := sha256.Sum256(raw)
	return "auto2-" + hex.EncodeToString(sum[:8])
}

// insertRequestLog is a thin adapter for store.InsertRequestLog.
// reqBody/respBody carry the complete client request and the complete
// client-facing response (raw SSE for streams); both are optional.
//
//nolint:gocritic // 参数多为可选空串，保持位置参数直观
func (s *Server) insertRequestLog(requestID, entry, model string, tok *store.Token, ch *store.Channel, status, attempts int, usage gateway.TokenUsage, stream bool, errMsg, failKind string, dur time.Duration, reqBody, respBody, upstreamModel, upReq, upResp string, sess *sessionExtract) {
	l := &store.RequestLog{
		TS:             time.Now().UTC().Format(time.RFC3339),
		RequestID:      requestID,
		Entry:          entry,
		RequestedModel: model,
		Status:         map[bool]string{true: "success", false: "error"}[errMsg == ""],
		HTTPStatus:     status,
		Attempts:       attempts,
		Stream:         stream,
		Error:          errMsg,
		FailureKind:    failKind,
		DurationMS:     dur.Milliseconds(),
		RequestBody:    reqBody,
		ResponseBody:   respBody,

		UpstreamRequestBody:  upReq,
		UpstreamResponseBody: upResp,
	}
	if sess != nil {
		l.SessionID = sess.ID
		l.ClientMeta = sess.ClintJS
		l.RequestHeaders = sess.Headers
		l.UpstreamHeaders = sess.UpHdrs
		// 同一调用方的会话名以首条请求的首条用户消息为准（组内共享）
		if sess.ID != "" && tok != nil {
			if name := s.st.SessionNameFor(tok.ID, sess.ID, entry, reqBody); name != "" {
				l.SessionName = name
			}
		}
	}
	if tok != nil {
		l.TokenID, l.TokenName = tok.ID, tok.Name
		if nickname, err := s.st.AgentNicknameByRelayTokenID(tok.ID); err == nil {
			l.AgentNickname = nickname
		}
	}
	if ch != nil {
		l.ChannelID, l.ChannelName = ch.ID, ch.Name
		l.Provider = ch.Provider
		l.UpstreamModel = ch.ModelName
	}
	if upstreamModel != "" {
		l.UpstreamModel = upstreamModel // resolved id (aliases / multi-model)
	}
	l.PromptTokens, l.CompletionTokens, l.TotalTokens = usage.Prompt, usage.Completion, usage.Total
	l.CacheReadTokens, l.CacheCreationTokens = usage.CacheRead, usage.CacheCreation
	if err := s.st.InsertRequestLog(l); err != nil {
		s.log.Error("insert request log", "err", err)
		return
	}
	// 会话标题关联（异步，不阻塞响应返回）：
	//   1. 标题生成请求（调用方自动发起）→ 提取标题，登记待关联并匹配；
	//   2. 常规请求 → 与待关联标题比对，命中即关联（覆盖标题先到的时序）。
	if tok != nil && l.ID > 0 {
		if texts, ok := store.ParseTitleRequest([]byte(reqBody)); ok {
			title := store.ExtractTitle(entry, respBody)
			if title != "" {
				go func() {
					s.st.MarkTitleRequestRow(l.ID, store.TitleRequestLabel(title))
					s.st.ProcessTitleRequest(l.ID, tok.ID, sessIDOf(sess), texts, title)
				}()
			}
		} else if sess != nil && sess.ID != "" {
			s.st.NotifyRequestLogged(tok.ID, sess.ID, reqBody)
		}
	}
}

// sessIDOf 提取会话 id（nil 安全）。
func sessIDOf(sess *sessionExtract) string {
	if sess == nil {
		return ""
	}
	return sess.ID
}

func newRequestID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "req-" + hex.EncodeToString(b)
}
