package store

// BootstrapSQLite 执行 SQLite 打开后的初始化：装载待关联会话标题并异步
// 跑历史数据自愈/回填（全部幂等，不阻塞启动）。仅单机版调用。
func (s *Store) BootstrapSQLite() {
	s.loadPendingTitles()
	go func() {
		s.BackfillUsageStats()
		// 用量日期口径由 UTC 日切换为本地日：一次性从日志重建聚合（幂等）。
		_ = s.RebuildUsageStatsLocal()
		// 会话标题跨令牌回填（标题属于会话，不随令牌变化）。
		s.BackfillSessionTitlesCrossToken()
		// 修复被 <goal_round>/<task_round>/<runtime_context> 等注入标签污染
		// 的会话名（按新标签清单重推导；幂等）。
		s.RepairInjectedSessionNames()
		s.RepairChagentMemorySessionNames()
		// 模型列表归一：把存量 model_name 补入 channel_models。
		s.BackfillPeerModels()
	}()
}
