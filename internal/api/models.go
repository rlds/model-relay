package api

import (
	"fmt"
	"net/http"
	"strings"

	"model-relay/internal/store"
)

// ---- Codex 直连所需的 Responses 协议配套端点 ----

// handleResponsesUpgrade 处理 GET /v1/responses。
// Codex 会先尝试 WebSocket 版 Responses；这里立即 405 + Connection: close，
// 让它直接回落 HTTPS，避免 5 轮重试（实测约 10s 启动延迟）。
func (s *Server) handleResponsesUpgrade(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Connection", "close")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusMethodNotAllowed)
	_, _ = w.Write([]byte(`{"error":{"message":"WebSocket transport is not supported; use HTTPS POST /v1/responses","type":"invalid_request_error","code":"unsupported_transport"}}`))
}

// handleGetModel 处理 GET /v1/models/{model}：返回 Codex 启动时探测的
// 模型元数据。未知模型返回 404（绝不返回 400/422，否则 Codex 直接退出）。
func (s *Server) handleGetModel(w http.ResponseWriter, r *http.Request) {
	model := strings.TrimSpace(r.PathValue("model"))
	if model == "" {
		writeError(w, http.StatusNotFound, "openai", "model is required")
		return
	}
	if s.st == nil {
		writeError(w, http.StatusServiceUnavailable, "openai", "model relay disabled")
		return
	}
	channels, err := s.st.ListChannels()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "openai", err.Error())
		return
	}
	meta, ok := modelMetadata(channels, model)
	if !ok {
		writeError(w, http.StatusNotFound, "openai", fmt.Sprintf("model %q not found", model))
		return
	}
	writeJSON(w, http.StatusOK, meta)
}

// 默认模型元数据：宁可给保守默认（128k 上下文 / 8k 输出）也不要 4xx。
const (
	defaultContextWindow = 128000
	defaultMaxOutput     = 8192
)

// modelMetadata 按已启用渠道构造单模型元数据；未知模型 ok=false。
// 上下文/输出上限优先取渠道登记的 model_capacities[model]，其次渠道级
// context_window / max_tokens。
func modelMetadata(channels []*store.Channel, model string) (map[string]any, bool) {
	if model == "auto" {
		return metadataDefaults(model, defaultContextWindow, defaultMaxOutput), true
	}
	ctx, maxOut := 0, 0
	found := false
	for _, c := range channels {
		if !c.Enabled {
			continue
		}
		if c.ModelName != model && !c.Models.Contains(model) && !c.Aliases.Contains(model) {
			continue
		}
		found = true
		if capacity, ok := c.ModelCapacities[model]; ok {
			ctx, maxOut = capacity.ContextWindow, capacity.MaxTokens
		} else if capacity, ok := c.ModelCapacities[c.ModelName]; ok {
			ctx, maxOut = capacity.ContextWindow, capacity.MaxTokens
		}
		if ctx <= 0 {
			ctx = c.ContextWindow
		}
		if maxOut <= 0 {
			maxOut = c.MaxTokens
		}
		break
	}
	if !found {
		return nil, false
	}
	return metadataDefaults(model, ctx, maxOut), true
}

// metadataDefaults 填充保守缺省值并返回 Codex 期望的字段结构。
func metadataDefaults(model string, ctx, maxOut int) map[string]any {
	if ctx <= 0 {
		ctx = defaultContextWindow
	}
	if maxOut <= 0 {
		maxOut = defaultMaxOutput
	}
	if maxOut > ctx {
		maxOut = ctx
	}
	return map[string]any{
		"id":                           model,
		"object":                       "model",
		"owned_by":                     "model-relay",
		"context_window":               ctx,
		"max_output_tokens":            maxOut,
		"auto_compact_token_limit":     ctx * 3 / 4,
		"supports_parallel_tool_calls": true,
		"apply_patch_tool_type":        "function",
		"shell_type":                   "local",
		"reasoning_effort":             "medium",
	}
}
