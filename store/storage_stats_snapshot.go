package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

const storageStatsSnapshotKey = "model_relay.storage_stats_snapshot"

type storageStatsEnvelope struct {
	Value *StorageStats `json:"value"`
}

// LoadStorageStatsSnapshot 读取上次持久化的存储统计；不存在时返回 nil。
func (s *Store) LoadStorageStatsSnapshot() (*StorageStats, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("store unavailable")
	}
	var raw string
	query := `SELECT value FROM system_configs WHERE key = ?`
	if !s.db.mysql {
		query = `SELECT value FROM schema_meta WHERE key = ?`
	}
	err := s.db.QueryRow(query, storageStatsSnapshotKey).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var env storageStatsEnvelope
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		return nil, err
	}
	return env.Value, nil
}

// SaveStorageStatsSnapshot 持久化统计快照；system_configs 不存在/无权限时由调用方忽略。
func (s *Store) SaveStorageStatsSnapshot(stats *StorageStats) error {
	if s == nil || s.db == nil || stats == nil {
		return errors.New("store unavailable")
	}
	copyStats := *stats
	copyStats.Loading = false
	body, err := json.Marshal(storageStatsEnvelope{Value: &copyStats})
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if !s.db.mysql {
		_, err = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES(?,?)
			ON CONFLICT(key) DO UPDATE SET value=excluded.value`,
			storageStatsSnapshotKey, string(body))
		return err
	}
	id := "model-relay-storage-stats"
	query := "INSERT INTO system_configs (id, created_at, updated_at, `key`, value, description) VALUES (?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE value = VALUES(value), updated_at = VALUES(updated_at)"
	_, err = s.db.Exec(query, id, now, now, storageStatsSnapshotKey, string(body), "model relay 存储去重统计快照（增量统计用）")
	return err
}
