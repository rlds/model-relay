// Package api exposes the HTTP surface: OpenAI chat / Anthropic messages /
// OpenAI Responses (Codex direct) compatible public endpoints and the admin
// REST API.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/gateway"
	"github.com/rlds/model-relay/state"
	"github.com/rlds/model-relay/store"
	"github.com/rlds/model-relay/wire"
)

// webuiHandler 返回内嵌管理台 handler；单机版由 cmd/relay 通过
// SetWebUIHandler 注入，server 内嵌形态不注入（由主站前端承载）。
var webuiHandler = func() http.Handler { return nil }

// claudeImportEnabled 标记是否注册 ~/.claude 导入路由；仅单机版通过
// EnableClaudeImport 打开（server 内嵌形态不注册）。
var claudeImportEnabled bool

// SetWebUIHandler 安装内嵌管理台 handler（未构建 dist 时保持 nil）。
func SetWebUIHandler(h http.Handler) {
	if h != nil {
		webuiHandler = func() http.Handler { return h }
	}
}

// EnableClaudeImport 打开 ~/.claude 配置导入路由（单机版专用）。
func EnableClaudeImport() { claudeImportEnabled = true }

// Server wires dependencies into HTTP handlers.
type Server struct {
	cfg *config.Config
	st  *store.Store
	gw  *gateway.Gateway
	log *slog.Logger
	// sharedSnapshot 是多实例共享状态快照源；nil = 纯本地（单机版）。
	sharedSnapshot state.Snapshotter
}

// SetSharedSnapshot 注入全局共享槽位快照源（server 多实例模式）。
// 注入后管理面“并发调度/池状态”的实时字段以共享表为准，避免只显示本实例。
func (s *Server) SetSharedSnapshot(snap state.Snapshotter) { s.sharedSnapshot = snap }

// NewServer creates the HTTP server.
func NewServer(cfg *config.Config, st *store.Store, gw *gateway.Gateway, log *slog.Logger) *Server {
	s := &Server{cfg: cfg, st: st, gw: gw, log: log}
	// 存储去重全表聚合较重，后台预热；不阻塞数据面/状态页启动。
	warmStorageCache(st)
	return s
}

// Handler builds the route table.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Public data plane (chat / messages / Responses).
	mux.HandleFunc("POST /v1/chat/completions", s.handlePublic("openai"))
	mux.HandleFunc("POST /v1/messages", s.handlePublic("anthropic"))
	mux.HandleFunc("POST /v1/responses", s.handlePublic("responses"))
	// GET /v1/responses 只可能是 Codex 的 WebSocket 升级探测：立即 405，
	// 让它回落 HTTPS（不注册的话 Codex 会重试多轮）。
	mux.HandleFunc("GET /v1/responses", s.handleResponsesUpgrade)
	mux.HandleFunc("GET /v1/models", s.handleListModels)
	mux.HandleFunc("GET /v1/models/{model...}", s.handleGetModel)

	// Health.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"status": "ok", "time": time.Now().UTC().Format(time.RFC3339)})
	})

	// Admin plane.
	mux.HandleFunc("GET /admin/pools", s.admin(s.listPools))
	mux.HandleFunc("POST /admin/pools", s.admin(s.createPool))
	mux.HandleFunc("GET /admin/pools/{id}", s.admin(s.getPool))
	mux.HandleFunc("PUT /admin/pools/{id}", s.admin(s.updatePool))
	mux.HandleFunc("DELETE /admin/pools/{id}", s.admin(s.deletePool))

	mux.HandleFunc("GET /admin/channels", s.admin(s.listChannels))
	mux.HandleFunc("POST /admin/channels", s.admin(s.createChannel))
	mux.HandleFunc("GET /admin/channels/{id}", s.admin(s.getChannel))
	mux.HandleFunc("PUT /admin/channels/{id}", s.admin(s.updateChannel))
	mux.HandleFunc("DELETE /admin/channels/{id}", s.admin(s.deleteChannel))
	mux.HandleFunc("POST /admin/channels/{id}/test", s.admin(s.testChannel))
	mux.HandleFunc("GET /admin/channels/{id}/models", s.admin(s.listChannelModels))
	mux.HandleFunc("POST /admin/channels/{id}/models", s.admin(s.addChannelModel))
	mux.HandleFunc("DELETE /admin/channels/{id}/models/{model}", s.admin(s.deleteChannelModel))

	mux.HandleFunc("GET /admin/tokens", s.admin(s.listTokens))
	mux.HandleFunc("POST /admin/tokens", s.admin(s.createToken))
	mux.HandleFunc("PUT /admin/tokens/{id}", s.admin(s.updateToken))
	mux.HandleFunc("DELETE /admin/tokens/{id}", s.admin(s.deleteToken))

	mux.HandleFunc("GET /admin/logs/requests", s.admin(s.listRequestLogs))
	mux.HandleFunc("GET /admin/logs/requests/{id}", s.admin(s.getRequestLogDetail))
	mux.HandleFunc("DELETE /admin/logs/requests", s.admin(s.clearRequestLogs))
	mux.HandleFunc("DELETE /admin/logs/failures", s.admin(s.clearFailureLogs))
	mux.HandleFunc("GET /admin/logs/failures", s.admin(s.listFailureLogs))
	mux.HandleFunc("GET /admin/stats", s.admin(s.stats))
	mux.HandleFunc("GET /admin/stats/tokens", s.admin(s.tokenStats))
	mux.HandleFunc("GET /admin/stats/storage", s.admin(s.storageStats))
	mux.HandleFunc("GET /admin/stats/timeseries", s.admin(s.timeSeries))
	mux.HandleFunc("GET /admin/pools/status", s.admin(s.poolStatus))
	mux.HandleFunc("GET /admin/breakers", s.admin(s.breakers))
	mux.HandleFunc("GET /admin/scheduler", s.admin(s.scheduler))
	if claudeImportEnabled {
		mux.HandleFunc("POST /admin/import/claude", s.admin(s.handleImportClaude))
	}

	// 内嵌管理台（静态资源；数据接口仍要求 admin key）。
	if claudeImportEnabled {
		if ui := webuiHandler(); ui != nil {
			mux.Handle("GET /admin/ui", ui)
			mux.Handle("GET /admin/ui/", ui)
		}
	}

	return s.logMiddleware(mux)
}

// ---- middlewares ----

func (s *Server) logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		if r.URL.Path == "/healthz" {
			return
		}
		s.log.Info("http", "method", r.Method, "path", r.URL.Path,
			"remote", r.RemoteAddr, "duration_ms", time.Since(start).Milliseconds())
	})
}

// admin guards the management API with the admin bearer key.
func (s *Server) admin(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := bearerToken(r)
		if key == "" || subtle.ConstantTimeCompare([]byte(key), []byte(s.cfg.AdminKey)) != 1 {
			writeError(w, http.StatusUnauthorized, "openai", "invalid admin key")
			return
		}
		fn(w, r)
	}
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if strings.HasPrefix(h, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
	}
	return ""
}

// presentedSecret extracts the caller's API key from either dialect.
func presentedSecret(r *http.Request) string {
	if k := bearerToken(r); k != "" {
		return k
	}
	return strings.TrimSpace(r.Header.Get("x-api-key"))
}

// ---- helpers ----

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

// writeError speaks both error dialects.
func writeError(w http.ResponseWriter, status int, proto string, msg string) {
	if proto == "anthropic" {
		writeJSON(w, status, map[string]any{
			"type":  "error",
			"error": map[string]any{"type": "api_error", "message": msg},
		})
		return
	}
	writeJSON(w, status, map[string]any{
		"error": map[string]any{"message": msg, "type": "model_relay_error", "code": status},
	})
}

// writeResponsesError 输出 Codex 可识别的 OpenAI 风格结构化错误体。
func writeResponsesError(w http.ResponseWriter, e *wire.ResponsesError) {
	if e == nil {
		writeError(w, http.StatusBadRequest, "responses", "invalid request")
		return
	}
	status := e.Status
	if status == 0 {
		status = http.StatusBadRequest
	}
	errObj := map[string]any{"message": e.Message}
	if e.Type != "" {
		errObj["type"] = e.Type
	}
	if e.Param != "" {
		errObj["param"] = e.Param
	}
	if e.Code != "" {
		errObj["code"] = e.Code
	}
	writeJSON(w, status, map[string]any{"error": errObj})
}

// parseBody decodes a JSON body of at most 32MB.
func parseBody(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	return io.ReadAll(io.LimitReader(r.Body, 32*1024*1024))
}
