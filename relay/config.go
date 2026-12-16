package relay

import relayconfig "github.com/rlds/model-relay/config"

// configFromSettings 把系统设置（SettingsProvider 来源，见 settings.go）映射为
// relay 内部运行配置。这里只映射数据面/维护任务真正消费的字段：
//   - 监听地址、DataDir、独立 admin key、Claude 导入等 relay 单进程配置
//     在 server 内嵌形态下不使用（配置来源固定为 system_configs）；
//   - PublicBaseURL/token 密钥等集成字段由上层（Agent 配置注入、
//     系统设置页）直接使用，不进入 gateway。
//
// 该函数是 gateway 重建/热更新的唯一配置映射点：Reload 用它比较运行参数是否
// 变化，避免无关设置（日志保留期/密钥版本等）触发熔断/调度状态重置。
func configFromSettings(s Settings) *relayconfig.Config {
	return &relayconfig.Config{
		Listen:                 "",
		DataDir:                "",
		AdminKey:               s.AdminKey,
		MaxAttempts:            s.MaxAttempts,
		BreakerThreshold:       s.BreakerThreshold,
		BreakerCooldownSec:     s.BreakerCooldownSec,
		LogRetentionDays:       s.LogRetentionDays,
		UpstreamTimeoutSec:     s.UpstreamTimeoutSec,
		UpstreamIdleTimeoutSec: s.UpstreamIdleTimeoutSec,
		InitialConcurrency:     s.InitialConcurrency,
		MaxConcurrency:         s.MaxConcurrency,
		QueueWaitSec:           s.QueueWaitSec,
		RateLimitCooldownSec:   s.RateLimitCooldownSec,
		SpendLimitCooldownSec:  s.SpendLimitCooldownSec,
		SchedulerRecentSec:     s.SchedulerRecentSec,
		DefaultTPM:             s.DefaultTPM,
		AutoImportClaude:       false,
	}
}
