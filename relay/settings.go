// Package modelrelay embeds the model-relay core into server.
package relay

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/rlds/model-relay/config"
)

// Settings 是 model-relay 的运行配置。
// 配置来源是 MySQL system_configs（model_relay.*），不是 server YAML。
type Settings struct {
	Enabled bool
	// AdminKey 管理面密钥；单机版来自 config.json/启动参数，server 内嵌形态
	// 不使用（由主站 JWT + 内部 key 承担）。
	AdminKey               string
	PublicBaseURL          string
	TokenEncryptionKey     string
	TokenKeyID             string
	MaxAttempts            int
	BreakerThreshold       int
	BreakerCooldownSec     int
	UpstreamTimeoutSec     int
	UpstreamIdleTimeoutSec int
	InitialConcurrency     int
	MaxConcurrency         int
	QueueWaitSec           int
	RateLimitCooldownSec   int
	SpendLimitCooldownSec  int
	DefaultTPM             int
	LogRetentionDays       int
	SchedulerRecentSec     int
	StateRetryMax          int
	StateQueuePollMS       int
	StateLeaseSec          int
	StreamLeaseRenewSec    int
}

const SettingsPrefix = "model_relay."

// SettingsProvider 由系统设置适配器实现；不得读取 YAML 中的 model_relay 配置。
type SettingsProvider interface {
	RelaySettings(ctx context.Context) (Settings, error)
}

// DefaultSettings 用于系统设置缺省值和测试。
func DefaultSettings() Settings {
	return Settings{
		Enabled:                false,
		TokenKeyID:             "v1",
		MaxAttempts:            3,
		BreakerThreshold:       3,
		BreakerCooldownSec:     30,
		UpstreamTimeoutSec:     120,
		UpstreamIdleTimeoutSec: 30,
		InitialConcurrency:     2,
		MaxConcurrency:         16,
		// 全部候选满载/TPM 配额用尽/冷却时排队等待槽位释放或 1s 片轮询
		// 窗口滑出，最长 65s（覆盖分钟级配额窗口）。0 会让并发任务的
		// 超出部分立即拿到 429 congested——多连接并行时会批量失败。
		QueueWaitSec:         65,
		RateLimitCooldownSec: 5,
		// 402/420 多为当日额度限制，10s 后会反复命中同一耗尽源；冷却 2 分钟。
		SpendLimitCooldownSec: 120,
		DefaultTPM:            3,
		LogRetentionDays:      30,
		SchedulerRecentSec:    3600,
		StateRetryMax:         3,
		StateQueuePollMS:      100,
		StateLeaseSec:         300,
		StreamLeaseRenewSec:   5,
	}
}

// Validate 校验启用 relay 时通用的配置边界（数据面参数）。
// 与 server 集成相关的字段（public_base_url / token_encryption_key）由
// ValidateIntegration 单独校验，单机版不需要。
func (s Settings) Validate() error {
	if !s.Enabled {
		return nil
	}
	if s.MaxConcurrency < s.InitialConcurrency || s.InitialConcurrency < 1 {
		return fmt.Errorf("并发配置无效: max_concurrency 必须 >= initial_concurrency >= 1")
	}
	if s.QueueWaitSec < 0 {
		return fmt.Errorf("model_relay.queue_wait_sec 不能为负数")
	}
	for name, v := range map[string]int{
		"max_attempts":              s.MaxAttempts,
		"breaker_threshold":         s.BreakerThreshold,
		"breaker_cooldown_sec":      s.BreakerCooldownSec,
		"upstream_timeout_sec":      s.UpstreamTimeoutSec,
		"upstream_idle_timeout_sec": s.UpstreamIdleTimeoutSec,
		"rate_limit_cooldown_sec":   s.RateLimitCooldownSec,
	} {
		if v <= 0 {
			return fmt.Errorf("model_relay.%s 必须大于 0", name)
		}
	}
	return nil
}

// ValidateIntegration 校验 server 集成字段（单机版不调用）。
func (s Settings) ValidateIntegration() error {
	if !s.Enabled {
		return nil
	}
	if strings.TrimSpace(s.PublicBaseURL) == "" {
		return fmt.Errorf("model_relay.public_base_url 未配置")
	}
	u, err := url.Parse(s.PublicBaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("model_relay.public_base_url 不是有效 HTTP(S) URL")
	}
	if len(strings.TrimSpace(s.TokenEncryptionKey)) < 16 {
		return fmt.Errorf("model_relay.token_encryption_key 未配置或过短")
	}
	return nil
}

// StaticProvider 是固定配置的 SettingsProvider（单机版 config.json 场景）。
type StaticProvider struct{ S Settings }

// RelaySettings 实现 SettingsProvider。
func (p StaticProvider) RelaySettings(context.Context) (Settings, error) { return p.S, nil }

// SettingsFromConfig 把单机版 config.Config 映射为统一 Settings。
func SettingsFromConfig(c *config.Config) Settings {
	if c == nil {
		return DefaultSettings()
	}
	return Settings{
		Enabled:                true,
		AdminKey:               c.AdminKey,
		MaxAttempts:            c.MaxAttempts,
		BreakerThreshold:       c.BreakerThreshold,
		BreakerCooldownSec:     c.BreakerCooldownSec,
		UpstreamTimeoutSec:     c.UpstreamTimeoutSec,
		UpstreamIdleTimeoutSec: c.UpstreamIdleTimeoutSec,
		InitialConcurrency:     c.InitialConcurrency,
		MaxConcurrency:         c.MaxConcurrency,
		QueueWaitSec:           c.QueueWaitSec,
		RateLimitCooldownSec:   c.RateLimitCooldownSec,
		SpendLimitCooldownSec:  c.SpendLimitCooldownSec,
		DefaultTPM:             c.DefaultTPM,
		LogRetentionDays:       c.LogRetentionDays,
		SchedulerRecentSec:     c.SchedulerRecentSec,
	}
}
