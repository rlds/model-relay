package api

// T-U3 / SRV-009：模型转发对外 5xx 不回显内部错误细节（上游地址、密钥名、网络错误等）。

import (
	"log/slog"
	"net/http"
)

// modelRelayInternalMessage 是模型转发 5xx 对外统一文案。
const modelRelayInternalMessage = "服务器内部错误，请稍后重试"

// writeInternalError 记录真实错误并返回通用 500。
func writeInternalError(w http.ResponseWriter, err error) {
	if err != nil {
		slog.Error("[model-relay-internal-error]", "error", err)
	}
	writeError(w, http.StatusInternalServerError, "openai", modelRelayInternalMessage)
}
