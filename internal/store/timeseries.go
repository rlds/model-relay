package store

import "time"

// TimePoint 请求日志按小时聚合曲线点；pool_id 维度用于状态/请求曲线。
type TimePoint struct {
	Bucket      string `json:"bucket"` // YYYY-MM-DDTHH（UTC 小时）
	PoolID      int64  `json:"pool_id"`
	PoolName    string `json:"pool_name"`
	Requests    int64  `json:"requests"`
	Successes   int64  `json:"successes"`
	Failures    int64  `json:"failures"`
	AvgMS       int64  `json:"avg_ms"`
	TotalTokens int64  `json:"total_tokens"`
}

// RequestTimeseries 按小时聚合请求日志；poolID<=0 返回所有池。
// 使用 SUBSTR(ts,1,13) 按小时聚合（SQLite 语法）。
func (s *Store) RequestTimeseries(hours int, poolID int64) ([]*TimePoint, error) {
	if hours <= 0 {
		hours = 24
	}
	def := s.DefaultPoolID()
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour).UTC().Format(time.RFC3339)
	filter := ""
	args := []any{def, def, cutoff}
	if poolID > 0 {
		filter = ` AND COALESCE(NULLIF(c.pool_id,0), ?) = ?`
		args = append(args, def, poolID)
	}
	rows, err := s.db.Query(`
		SELECT SUBSTR(r.ts,1,13) AS bucket,
		       COALESCE(NULLIF(c.pool_id,0), ?) AS pool_scope,
		       COALESCE(p.name,'') AS pool_label,
		       COUNT(*) AS requests,
		       SUM(CASE WHEN r.status='success' THEN 1 ELSE 0 END) AS successes,
		       SUM(CASE WHEN r.status='error' THEN 1 ELSE 0 END) AS failures,
		       CAST(AVG(r.duration_ms) AS INTEGER) AS avg_ms,
		       SUM(r.total_tokens) AS total_tokens
		FROM request_logs r
		LEFT JOIN channels c ON c.id = r.channel_id
		LEFT JOIN pools p ON p.id = COALESCE(NULLIF(c.pool_id,0), ?)
		WHERE r.ts >= ?`+filter+`
		GROUP BY bucket, pool_scope, pool_label
		ORDER BY bucket ASC, pool_scope ASC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*TimePoint
	for rows.Next() {
		var p TimePoint
		if err := rows.Scan(&p.Bucket, &p.PoolID, &p.PoolName, &p.Requests, &p.Successes,
			&p.Failures, &p.AvgMS, &p.TotalTokens); err != nil {
			return nil, err
		}
		out = append(out, &p)
	}
	return out, rows.Err()
}
