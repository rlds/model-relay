package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/store"
)

// ---- channels ----

func (s *Server) listChannels(w http.ResponseWriter, r *http.Request) {
	var (
		chs []*store.Channel
		err error
	)
	if poolID, ok := parsePoolQuery(r); ok {
		chs, err = s.st.ListChannelsByPool(poolID)
	} else {
		chs, err = s.st.ListChannels()
	}
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	if chs == nil {
		chs = []*store.Channel{}
	}
	writeJSON(w, 200, map[string]any{"channels": chs})
}

func (s *Server) createChannel(w http.ResponseWriter, r *http.Request) {
	raw, err := parseBody(r)
	if err != nil {
		writeError(w, 400, "openai", "failed to read body: "+err.Error())
		return
	}
	var ch store.Channel
	if err := json.Unmarshal(raw, &ch); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	// omitted "enabled" defaults to true
	var probe map[string]any
	_ = json.Unmarshal(raw, &probe)
	if _, ok := probe["enabled"]; !ok {
		ch.Enabled = true
	}
	if ch.Weight == 0 {
		ch.Weight = 1
	}
	if err := validateChannel(&ch, true); err != "" {
		writeError(w, 400, "openai", err)
		return
	}
	if poolID, msg := s.resolveRequestPool(ch.PoolID, true); msg != "" {
		writeError(w, 400, "openai", msg)
		return
	} else {
		ch.PoolID = poolID
	}
	if dup, derr := s.st.FindChannelByAPIKey(ch.APIKey, 0); derr == nil && dup != nil {
		writeError(w, 409, "openai", fmt.Sprintf(
			"接口密钥与已有模型配置「%s」(#%d) 相同：同一密钥只应保留一份配置", dup.Name, dup.ID))
		return
	}
	ch.ID = 0
	out, err := s.st.CreateChannel(&ch)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 201, out)
}

func (s *Server) getChannel(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelFromPath(w, r)
	if !ok {
		return
	}
	writeJSON(w, 200, ch)
}

func (s *Server) updateChannel(w http.ResponseWriter, r *http.Request) {
	existing, ok := s.channelFromPath(w, r)
	if !ok {
		return
	}
	full, err := s.st.GetChannelRaw(existing.ID)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	var body struct {
		Name      *string   `json:"name"`
		Provider  *string   `json:"provider"`
		ModelName *string   `json:"model_name"`
		Models    *[]string `json:"models"`
		Aliases   *[]string `json:"aliases"`
		// ModelPriorities 模型→优先级；空对象 {} = 清空
		ModelPriorities *map[string]int        `json:"model_priorities"`
		ModelCapacities *store.ModelCapacities `json:"model_capacities"`
		Endpoint        *string                `json:"endpoint"`
		APIKey          *string                `json:"api_key"`
		Priority        *int                   `json:"priority"`
		Weight          *int                   `json:"weight"`
		MaxTokens       *int                   `json:"max_tokens"`
		ContextWindow   *int                   `json:"context_window"`
		TimeoutSec      *int                   `json:"timeout_sec"`
		// TPMLimit 渠道×模型每分钟请求数上限：nil = 未触碰（保留现状），
		// 0 = 用全局 DefaultTPM 兜底，>0 = 按渠道实际容量单独设置。
		TPMLimit *int  `json:"tpm_limit"`
		Enabled  *bool `json:"enabled"`
		// PoolID 渠道归属池；nil = 保留现状，0 = 默认池，>0 = 指定池。
		PoolID *int64 `json:"pool_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	if body.Name != nil {
		full.Name = *body.Name
	}
	if body.Provider != nil {
		full.Provider = *body.Provider
	}
	if body.ModelName != nil {
		full.ModelName = *body.ModelName
	}
	if body.Aliases != nil {
		full.Aliases = store.StringList(*body.Aliases)
	}
	if body.Models != nil {
		full.Models = store.StringList(*body.Models)
		// 模型列表是唯一来源：显式提交列表时 model_name 跟随列表首个模型，
		// 不再保留旧的"主模型"值（否则删除旧主模型后会被重新加回）
		full.ModelName = ""
	}
	if body.ModelCapacities != nil {
		if len(*body.ModelCapacities) == 0 {
			full.ModelCapacities = nil
		} else {
			full.ModelCapacities = *body.ModelCapacities
		}
	}
	if body.ModelPriorities != nil {
		if len(*body.ModelPriorities) == 0 {
			full.ModelPriorities = nil
		} else {
			full.ModelPriorities = store.ModelPriorities(*body.ModelPriorities)
		}
	}
	if body.Endpoint != nil {
		full.Endpoint = *body.Endpoint
	}
	if body.APIKey != nil {
		// api_key semantics on update: omitted keeps the stored key;
		// the special value "-" clears it; anything else replaces it.
		if *body.APIKey == "-" {
			full.APIKey = ""
		} else if *body.APIKey != "" {
			full.APIKey = *body.APIKey
		}
	}
	if body.Priority != nil {
		full.Priority = *body.Priority
	}
	if body.Weight != nil {
		full.Weight = *body.Weight
	}
	if body.MaxTokens != nil {
		full.MaxTokens = *body.MaxTokens
	}
	if body.ContextWindow != nil {
		full.ContextWindow = *body.ContextWindow
	}
	if body.TimeoutSec != nil {
		full.TimeoutSec = *body.TimeoutSec
	}
	if body.TPMLimit != nil {
		if *body.TPMLimit < 0 {
			writeError(w, 400, "openai", "tpm_limit must be >= 0 (0 = server default_tpm)")
			return
		}
		full.TPMLimit = *body.TPMLimit
	}
	if body.Enabled != nil {
		full.Enabled = *body.Enabled
	}
	if body.PoolID != nil {
		poolID, msg := s.resolveRequestPool(*body.PoolID, true)
		if msg != "" {
			writeError(w, 400, "openai", msg)
			return
		}
		full.PoolID = poolID
	}
	if err := validateChannel(full, false); err != "" {
		writeError(w, 400, "openai", err)
		return
	}
	if body.APIKey != nil && strings.TrimSpace(*body.APIKey) != "" && *body.APIKey != "-" &&
		full.APIKey != existing.APIKey {
		if dup, derr := s.st.FindChannelByAPIKey(full.APIKey, existing.ID); derr == nil && dup != nil {
			writeError(w, 409, "openai", fmt.Sprintf(
				"接口密钥与已有模型配置「%s」(#%d) 相同：同一密钥只应保留一份配置", dup.Name, dup.ID))
			return
		}
	}
	out, err := s.st.UpdateChannel(full)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	s.gw.Breaker.Forget(full.ID)
	s.gw.Sched.Forget(full.ID)
	writeJSON(w, 200, out)
}

func (s *Server) deleteChannel(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelFromPath(w, r)
	if !ok {
		return
	}
	if err := s.st.DeleteChannel(ch.ID); err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	s.gw.Breaker.Forget(ch.ID)
	s.gw.Sched.Forget(ch.ID)
	writeJSON(w, 200, map[string]any{"deleted": ch.ID})
}

// testChannel fires a tiny chat request at the channel to verify
// credentials/connectivity (health check on demand).
// listChannelModels GET /admin/channels/{id}/models —— 渠道多模型记录列表。
func (s *Server) listChannelModels(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "openai", "invalid id")
		return
	}
	ms, err := s.st.ListChannelModels(id)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	if ms == nil {
		ms = []store.ChannelModel{}
	}
	writeJSON(w, 200, map[string]any{"models": ms})
}

// addChannelModel POST /admin/channels/{id}/models —— 添加一行模型记录
// （body: {model, priority}；已存在则更新优先级）。
func (s *Server) addChannelModel(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "openai", "invalid id")
		return
	}
	var body struct {
		Model    string `json:"model"`
		Priority int    `json:"priority"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	body.Model = strings.TrimSpace(body.Model)
	if body.Model == "" {
		writeError(w, 400, "openai", "model is required")
		return
	}
	m := store.ChannelModel{ChannelID: id, Model: body.Model, Priority: body.Priority}
	if err := s.st.AddChannelModel(&m); err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "model": m})
}

// deleteChannelModel DELETE /admin/channels/{id}/models/{model} —— 删除一行。
func (s *Server) deleteChannelModel(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "openai", "invalid id")
		return
	}
	model, err := url.PathUnescape(r.PathValue("model"))
	if err != nil || model == "" {
		writeError(w, 400, "openai", "invalid model")
		return
	}
	if err := s.st.DeleteChannelModel(id, model); err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) testChannel(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelFromPath(w, r)
	if !ok {
		return
	}
	// Reload with the API key intact.
	full, err := s.st.GetChannelRaw(ch.ID)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	start := time.Now()
	ar := s.gw.TestChannel(r.Context(), full)
	dur := time.Since(start).Milliseconds()
	if ar.FailureKind != "" {
		writeJSON(w, 200, map[string]any{
			"ok": false, "kind": ar.FailureKind, "detail": errString(ar.FailureErr), "duration_ms": dur,
		})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "http_status": ar.HTTPStatus, "duration_ms": dur})
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Server) channelFromPath(w http.ResponseWriter, r *http.Request) (*store.Channel, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "openai", "invalid channel id")
		return nil, false
	}
	ch, err := s.st.GetChannel(id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, 404, "openai", "channel not found")
		return nil, false
	}
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return nil, false
	}
	return ch, true
}

func validateChannel(ch *store.Channel, create bool) string {
	if ch.Name == "" {
		return "name is required"
	}
	switch ch.Provider {
	case "openai", "custom", "local", "anthropic":
	default:
		return "provider must be one of: openai, custom, local, anthropic"
	}
	ch.Aliases = ch.Aliases.Normalize()
	ch.Models = ch.Models.Normalize()
	// 模型列表是唯一事实来源：至少配置一个模型；model_name 由 store 层
	// 归一为列表首个模型（兼容字段，不再是独立的"上游模型"概念）。
	if len(ch.Models) == 0 && ch.ModelName == "" {
		return "至少需要配置一个模型（models）"
	}
	if len(ch.Models) == 0 {
		ch.Models = store.StringList{ch.ModelName}
	}
	if create && ch.Endpoint == "" && ch.Provider != "openai" && ch.Provider != "anthropic" {
		return "endpoint is required for provider " + ch.Provider
	}
	return ""
}

// ---- tokens ----

func (s *Server) listTokens(w http.ResponseWriter, r *http.Request) {
	var (
		toks []*store.Token
		err  error
	)
	if poolID, ok := parsePoolQuery(r); ok {
		toks, err = s.st.ListTokensByPool(poolID)
	} else {
		toks, err = s.st.ListTokens()
	}
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	if toks == nil {
		toks = []*store.Token{}
	}
	writeJSON(w, 200, map[string]any{"tokens": toks})
}

// normalizeRouteMode 校验令牌切换方式，"" 视作 auto。
func normalizeRouteMode(m string) (string, bool) {
	switch m {
	case "", "auto", "failover", "any":
		if m == "" {
			return "auto", true
		}
		return m, true
	}
	return "", false
}

func (s *Server) createToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name          string   `json:"name"`
		AllowedModels []string `json:"allowed_models"`
		RouteMode     string   `json:"route_mode"`
		ExpiresAt     string   `json:"expires_at"`
		Secret        string   `json:"secret"` // optional import of an existing key
		PoolID        int64    `json:"pool_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	if body.Name == "" {
		writeError(w, 400, "openai", "name is required")
		return
	}
	if body.ExpiresAt != "" {
		if _, err := time.Parse(time.RFC3339, body.ExpiresAt); err != nil {
			writeError(w, 400, "openai", "expires_at must be RFC3339, e.g. 2027-01-01T00:00:00Z")
			return
		}
	}
	routeMode, ok := normalizeRouteMode(body.RouteMode)
	if !ok {
		writeError(w, 400, "openai", `route_mode must be one of: auto, failover, any`)
		return
	}
	poolID, msg := s.resolveRequestPool(body.PoolID, true)
	if msg != "" {
		writeError(w, 400, "openai", msg)
		return
	}
	tok, secret, err := s.st.CreateTokenInPool(body.Name, store.StringList(body.AllowedModels).Normalize(), routeMode, body.ExpiresAt, body.Secret, poolID)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	// The secret is returned exactly once.
	writeJSON(w, 201, map[string]any{
		"token":  tok,
		"secret": secret,
		"note":   "store this secret now; it is not retrievable later",
	})
}

func (s *Server) updateToken(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "openai", "invalid token id")
		return
	}
	existing, err := s.st.GetToken(id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, 404, "openai", "token not found")
		return
	}
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	var body struct {
		Name          *string   `json:"name"`
		AllowedModels *[]string `json:"allowed_models"`
		RouteMode     *string   `json:"route_mode"`
		ExpiresAt     *string   `json:"expires_at"`
		Enabled       *bool     `json:"enabled"`
		PoolID        *int64    `json:"pool_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	if body.Name != nil {
		existing.Name = *body.Name
	}
	if body.AllowedModels != nil {
		existing.AllowedModels = store.StringList(*body.AllowedModels).Normalize()
	}
	if body.RouteMode != nil {
		rm, ok := normalizeRouteMode(*body.RouteMode)
		if !ok {
			writeError(w, 400, "openai", `route_mode must be one of: auto, failover, any`)
			return
		}
		existing.RouteMode = rm
	}
	if body.ExpiresAt != nil {
		existing.ExpiresAt = *body.ExpiresAt
	}
	if body.Enabled != nil {
		existing.Enabled = *body.Enabled
	}
	if body.PoolID != nil {
		poolID, msg := s.resolveRequestPool(*body.PoolID, true)
		if msg != "" {
			writeError(w, 400, "openai", msg)
			return
		}
		existing.PoolID = poolID
	}
	out, err := s.st.UpdateToken(existing)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, out)
}

func (s *Server) deleteToken(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, 400, "openai", "invalid token id")
		return
	}
	if err := s.st.DeleteToken(id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, 404, "openai", "token not found")
			return
		}
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"deleted": id})
}

// ---- logs & stats ----

// getRequestLogDetail serves GET /admin/logs/requests/{id} with the
// complete stored request/response content.
func (s *Server) getRequestLogDetail(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, 400, "openai", "invalid log id")
		return
	}
	l, err := s.st.GetRequestLog(id)
	if err != nil {
		writeError(w, 404, "openai", "log not found")
		return
	}
	writeJSON(w, 200, l)
}

func (s *Server) listRequestLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	var tokenID int64
	if v, err := strconv.ParseInt(q.Get("token_id"), 10, 64); err == nil {
		tokenID = v
	}
	offset, _ := strconv.ParseInt(q.Get("offset"), 10, 64)
	filter := store.RequestLogFilter{
		Model:         q.Get("model"),
		Status:        q.Get("status"),
		TokenID:       tokenID,
		SessionID:     q.Get("session_id"),
		Date:          q.Get("date"),
		AgentNickname: q.Get("agent_nickname"),
	}
	total, err := s.st.CountRequestLogs(filter)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	logs, err := s.st.ListRequestLogs(limit, filter, offset)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	if logs == nil {
		logs = []*store.RequestLog{}
	}
	writeJSON(w, 200, map[string]any{"logs": logs, "total": total})
}

func (s *Server) listFailureLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	var channelID int64
	if v, err := strconv.ParseInt(q.Get("channel_id"), 10, 64); err == nil {
		channelID = v
	}
	offset, _ := strconv.ParseInt(q.Get("offset"), 10, 64)
	total, err := s.st.CountFailureLogs(channelID)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	logs, err := s.st.ListFailureLogs(limit, channelID, offset)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	if logs == nil {
		logs = []*store.FailureLog{}
	}
	writeJSON(w, 200, map[string]any{"failures": logs, "total": total})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	poolID, hasPool := parsePoolQuery(r)
	key := "stats:" + strconv.Itoa(hoursOrDefault(hours)) + ":" + strconv.FormatInt(poolID, 10) + ":" + strconv.FormatBool(hasPool)
	// 24h 渠道聚合会扫描 request_logs；状态页 10s 刷新时缓存 15s，避免重复重查询。
	s.cachedJSON(w, key, 15*time.Second, func() (any, error) {
		var rows []*store.StatsRow
		var err error
		if hasPool {
			rows, err = s.st.ChannelStatsByPool(hours, poolID)
		} else {
			rows, err = s.st.ChannelStats(hours)
		}
		if err != nil {
			return nil, err
		}
		if rows == nil {
			rows = []*store.StatsRow{}
		}
		if failures, ferr := s.st.RecentChannelFailureCounts(hoursOrDefault(hours)); ferr == nil {
			seen := map[int64]bool{}
			for _, row := range rows {
				seen[row.ChannelID] = true
				if f := failures[row.ChannelID]; f != nil {
					row.Failures = f.FailureCount
					row.Requests = row.Successes + row.Failures
				}
			}
			for channelID, f := range failures {
				if seen[channelID] {
					continue
				}
				rows = append(rows, &store.StatsRow{
					ChannelID: f.ChannelID, ChannelName: f.ChannelName,
					PoolID: f.PoolID, PoolName: f.PoolName,
					Requests: f.FailureCount, Failures: f.FailureCount,
				})
			}
		}
		return map[string]any{"hours": hoursOrDefault(hours), "stats": rows}, nil
	})
}

func hoursOrDefault(h int) int {
	if h <= 0 {
		return 24
	}
	return h
}

// tokenStats GET /admin/stats/tokens —— 用量统计（令牌 / 渠道 / 模型 三维）。
//
// 查询参数：date=YYYY-MM-DD（单日）或 from/to（区间，含端点）；token_id /
// channel_id / model 过滤。响应：
//   - by_model：按模型汇总（跨令牌/渠道）——「总模型量」
//   - by_token_model：按令牌 × 模型（渠道合并）
//   - by_channel_model：按渠道 × 模型（令牌合并）
//   - detail：按令牌 × 渠道 × 模型（最细粒度）
//   - daily：每天合计（按日统计）
//   - totals：当前区间的合计
//   - grand：历史总量（有史以来，忽略日期条件）
//
// 所有分组均含 请求数/成功/失败/输入/输出/总 token/缓存命中/缓存写入。
func (s *Server) tokenStats(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var tokenID, channelID int64
	if v, err := strconv.ParseInt(q.Get("token_id"), 10, 64); err == nil {
		tokenID = v
	}
	if v, err := strconv.ParseInt(q.Get("channel_id"), 10, 64); err == nil {
		channelID = v
	}
	date, from, to, model := q.Get("date"), q.Get("from"), q.Get("to"), q.Get("model")
	var poolFilter []int64
	if poolID, ok := parsePoolQuery(r); ok {
		poolFilter = []int64{poolID}
	}

	byModel, err := s.st.UsageByModel(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	byPool, err := s.st.UsageByPool(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	byTokenModel, err := s.st.UsageByTokenModel(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	byChannelModel, err := s.st.UsageByChannelModel(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	detail, err := s.st.UsageByTokenModelChannel(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	byDayModel, err := s.st.UsageByDayModel(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	daily, err := s.st.UsageDailyTotals(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	totals, err := s.st.UsageTotals(date, from, to, tokenID, channelID, model, poolFilter...)
	if err != nil {
		writeError(w, 400, "openai", err.Error())
		return
	}
	grand, err := s.st.UsageGrandTotals()
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	// 空切片而非 null（前端直接 .map）
	notNil := func(rows []*store.UsageStat) []*store.UsageStat {
		if rows == nil {
			return []*store.UsageStat{}
		}
		return rows
	}
	writeJSON(w, 200, map[string]any{
		"by_model":         notNil(byModel),
		"by_pool":          notNil(byPool),
		"by_token_model":   notNil(byTokenModel),
		"by_channel_model": notNil(byChannelModel),
		"by_day_model":     notNil(byDayModel),
		"detail":           notNil(detail),
		"daily":            notNil(daily),
		"totals":           totals,
		"grand":            grand,
		"date":             date,
	})
}

// storageStats GET /admin/stats/storage —— 请求内容存储去重指标。
// 全量聚合较重，不在请求内同步执行：返回上次快照，后台增量/定期全量刷新。
func (s *Server) storageStats(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	storageStatsState.Lock()
	snapshot := storageStatsState.stats
	loading := storageStatsState.loading
	needRefresh := snapshot == nil || now.Sub(storageStatsState.loadedAt) > 5*time.Second
	// 仅首次/无快照时全量；之后全部增量估算（无需精确、不考虑删除）。
	full := snapshot == nil
	if needRefresh && !loading {
		storageStatsState.loading = true
		loading = true
		go refreshStorageStats(s.st, full)
	}
	var out store.StorageStats
	if snapshot != nil {
		out = *snapshot
	}
	out.Loading = loading
	storageStatsState.Unlock()
	writeJSON(w, 200, &out)
}

func (s *Server) breakers(w http.ResponseWriter, r *http.Request) {
	items := s.gw.Breaker.Snapshot()
	// 只返回“有状态”的条目不便于管理台判断配置是否健康；补齐所有已配置
	// 渠道×模型的 closed 行，使熔断器页始终有完整配置视图。
	seen := map[string]bool{}
	for _, item := range items {
		seen[strconv.FormatInt(item.ChannelID, 10)+"|"+item.Model] = true
	}
	if channels, err := s.st.ListChannels(); err == nil {
		for _, ch := range channels {
			if !ch.Enabled {
				continue
			}
			for _, model := range configuredChannelModels(ch) {
				key := strconv.FormatInt(ch.ID, 10) + "|" + model
				if seen[key] {
					continue
				}
				seen[key] = true
				items = append(items, gateway.BreakerStatus{
					ChannelID: ch.ID, Model: model, State: "closed",
				})
			}
		}
	}
	writeJSON(w, 200, map[string]any{"breakers": items})
}

// scheduler 渠道×模型并发调度快照：每槽位在途/上限/状态/学习统计 + 排队数。
func (s *Server) scheduler(w http.ResponseWriter, r *http.Request) {
	// 只展示「最近被请求过」的 渠道×模型 槽位：调度器仅有流量的渠道会建槽，
	// 这里再按最近使用时间过滤（长期无请求的不占位）；处于有负载（在途>0）、
	// 冷却或 TPM 等待中的槽位无论多久都保留，避免漏看异常状态。
	all := s.slotSnapshot(r.Context())
	// 调度器槽位按需创建；重启后/无流量时 Snapshot 为空。
	// 用已启用渠道的模型配置补齐 idle 槽位，保证并发调度页始终可查看配置容量。
	existing := map[string]struct{}{}
	for _, st := range all {
		existing[strconv.FormatInt(st.ChannelID, 10)+"|"+st.Model] = struct{}{}
	}
	if channels, err := s.st.ListChannels(); err == nil {
		for _, ch := range channels {
			if !ch.Enabled {
				continue
			}
			for _, model := range configuredChannelModels(ch) {
				key := strconv.FormatInt(ch.ID, 10) + "|" + model
				if _, ok := existing[key]; ok {
					continue
				}
				existing[key] = struct{}{}
				autoTPM := ch.TPMLimit <= 0
				tpm := ch.TPMLimit
				if autoTPM {
					// 与 SetAutoTPM 的真实槽位一致：自动 TPM 硬上限为 max_concurrency*4。
					tpm = s.cfg.MaxConcurrency * 4
				}
				all = append(all, gateway.SlotStatus{
					ChannelID: ch.ID, Model: model, State: "idle",
					Limit: s.cfg.InitialConcurrency, TPM: tpm,
					AutoTPM: autoTPM, LearnedRPM: s.cfg.DefaultTPM,
				})
			}
		}
	}
	if recent, err := s.st.RecentSlotCounts(24); err == nil {
		for i := range all {
			key := strconv.FormatInt(all[i].ChannelID, 10) + "|" + all[i].Model
			if item := recent[key]; item != nil {
				all[i].RecentSuccesses = item.Successes
				all[i].RecentFailures = item.Failures
				all[i].RecentRateLimited = item.RateLimited
				// 进程重启后内存调度槽位的 lastUsed 会丢失，但日志仍有最近请求时间；
				// 用较新的那个回填，保证「最近请求」列反映真实最近一次请求。
				if item.LastUsedAt != "" && (all[i].LastUsedAt == "" || item.LastUsedAt > all[i].LastUsedAt) {
					all[i].LastUsedAt = item.LastUsedAt
					if t, parseErr := time.Parse(time.RFC3339, item.LastUsedAt); parseErr == nil {
						ago := time.Since(t).Milliseconds()
						if ago < 0 {
							ago = 0
						}
						all[i].LastUsedAgoMS = ago
					}
				}
				if item.LastFailureAt != "" && (all[i].LastFailureAt == "" || item.LastFailureAt > all[i].LastFailureAt) {
					all[i].LastFailureAt = item.LastFailureAt
					if t, parseErr := time.Parse(time.RFC3339, item.LastFailureAt); parseErr == nil {
						ago := time.Since(t).Milliseconds()
						if ago < 0 {
							ago = 0
						}
						all[i].LastFailureAgoMS = ago
					}
				}
			}
		}
	} else if err != nil && s.log != nil {
		s.log.Warn("recent slot counts failed", "error", err.Error())
	}
	within := s.cfg.SchedulerRecentSec
	if v, err := strconv.Atoi(r.URL.Query().Get("within_sec")); err == nil && v >= 0 {
		within = v
	}
	recent := make([]gateway.SlotStatus, 0, len(all))
	for _, st := range all {
		keep := st.InFlight > 0 || st.State == "cooling" || st.State == "tpm_wait"
		if !keep && st.LastUsedAt == "" {
			// 未使用过的配置槽位也展示；否则重启后并发调度页为空。
			keep = true
		}
		if !keep && within > 0 {
			keep = st.LastUsedAgoMS <= int64(within)*1000
		}
		if keep {
			recent = append(recent, st)
		}
	}
	all = recent
	sort.SliceStable(all, func(i, j int) bool {
		rank := func(st gateway.SlotStatus) int {
			switch st.State {
			case "busy":
				return 0
			case "active":
				return 1
			case "cooling":
				return 2
			case "tpm_wait":
				return 3
			default:
				return 4
			}
		}
		if ri, rj := rank(all[i]), rank(all[j]); ri != rj {
			return ri < rj
		}
		usedI, usedJ := all[i].LastUsedAt != "", all[j].LastUsedAt != ""
		if usedI != usedJ {
			return usedI
		}
		if usedI && all[i].LastUsedAgoMS != all[j].LastUsedAgoMS {
			return all[i].LastUsedAgoMS < all[j].LastUsedAgoMS
		}
		if all[i].ChannelID != all[j].ChannelID {
			return all[i].ChannelID < all[j].ChannelID
		}
		return all[i].Model < all[j].Model
	})
	writeJSON(w, 200, map[string]any{
		"slots":   all,
		"waiting": s.gw.Sched.Waiting(),
		"config": map[string]any{
			"initial_concurrency":     s.cfg.InitialConcurrency,
			"max_concurrency":         s.cfg.MaxConcurrency,
			"queue_wait_sec":          s.cfg.QueueWaitSec,
			"rate_limit_cooldown_sec": s.cfg.RateLimitCooldownSec,
			"default_tpm":             s.cfg.DefaultTPM,
			"scheduler_recent_sec":    within,
		},
	})
}

// clearRequestLogs 清空全部请求日志记录。
func (s *Server) clearRequestLogs(w http.ResponseWriter, r *http.Request) {
	if err := s.st.ClearRequestLogs(); err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"cleared": "request_logs", "also_cleared": "token_model_daily_stats"})
}

// clearFailureLogs 清空全部故障日志记录。
func (s *Server) clearFailureLogs(w http.ResponseWriter, r *http.Request) {
	if err := s.st.ClearFailureLogs(); err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"cleared": "failure_logs"})
}
