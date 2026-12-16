// Command relay 是 model-relay 单机版服务：SQLite 单进程、本地调度、
// 内嵌管理台。与 server 内嵌版共用同一个统一代码包（relay/store/gateway/api）。
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rlds/model-relay/config"
	"github.com/rlds/model-relay/relay"
	"github.com/rlds/model-relay/store"
	"github.com/rlds/model-relay/store/sqlite"
	"github.com/rlds/model-relay/webui"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load(os.Args[1:])
	if err != nil {
		logger.Error("config", "err", err)
		os.Exit(1)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		logger.Error("data dir", "err", err)
		os.Exit(1)
	}

	// Admin key：已提供 → 使用；否则读取磁盘；再否则生成并持久化。
	if cfg.AdminKey == "" {
		if raw, err := os.ReadFile(cfg.AdminKeyPath()); err == nil && len(raw) >= 16 {
			cfg.AdminKey = trimSpace(string(raw))
		} else {
			cfg.AdminKey = generateSecret("relay-admin-")
			if err := os.WriteFile(cfg.AdminKeyPath(), []byte(cfg.AdminKey), 0o600); err != nil {
				logger.Error("persist admin key", "err", err)
				os.Exit(1)
			}
			logger.Info("generated admin key", "file", cfg.AdminKeyPath())
		}
	}

	svc := relay.NewService(relay.Options{
		Settings:  relay.StaticProvider{S: relay.SettingsFromConfig(cfg)},
		OpenStore: func(context.Context) (*store.Store, error) { return sqlite.Open(cfg.DBPath()) },
		StateMode: relay.StateLocal,
		Version:   "standalone",
		Logger:    logger,
	})
	if err := svc.Init(context.Background()); err != nil {
		logger.Error("init relay", "err", err)
		os.Exit(1)
	}
	defer func() { _ = svc.Close() }()

	// 单机版专属：内嵌管理台 + ~/.claude 导入。
	relay.EnableClaudeImport()
	relay.SetWebUIHandler(webui.Handler("/admin/ui/"))
	if cfg.AutoImportClaude {
		if dir := cfg.ResolvedClaudeDir(); dir != "" {
			if rep, err := svc.ImportFromClaude(dir); err == nil {
				logger.Info("claude config import",
					"dir", dir, "scanned", rep.Scanned,
					"created", len(rep.Created), "updated", len(rep.Updated))
			} else {
				logger.Warn("claude config import skipped", "dir", dir, "err", err)
			}
		}
	}

	httpServer := &http.Server{
		Addr:              cfg.Listen,
		Handler:           svc.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		logger.Info("model-relay listening",
			"addr", cfg.Listen,
			"data_dir", cfg.DataDir,
			"admin_key_file", cfg.AdminKeyPath(),
			"max_attempts", cfg.MaxAttempts,
			"breaker", cfg.BreakerThreshold,
			"ttfb_timeout_sec", cfg.UpstreamTimeoutSec,
			"idle_timeout_sec", cfg.UpstreamIdleTimeoutSec,
			"state_mode", "local",
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("shutting down…")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
}

func generateSecret(prefix string) string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}

func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\n' || s[start] == '\r' || s[start] == '\t') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\n' || s[end-1] == '\r' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}
