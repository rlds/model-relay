package store

import (
	"database/sql"
	"encoding/json"
	"errors"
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
	err := s.db.QueryRow(`SELECT value FROM schema_meta WHERE key = ?`, storageStatsSnapshotKey).Scan(&raw)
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

// SaveStorageStatsSnapshot 持久化统计快照；schema_meta 不可用时由调用方忽略。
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
	// SQLite 使用 schema_meta 持久化快照（server 版为 MySQL system_configs）。
	_, err = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, storageStatsSnapshotKey, string(body))
	return err
}
