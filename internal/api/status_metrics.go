package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"model-relay/internal/store"
)

// PoolStatus 池维度运行状态：实时调度 + 最近请求统计。
type PoolStatus struct {
	PoolID         int64  `json:"pool_id"`
	PoolName       string `json:"pool_name"`
	IsDefault      bool   `json:"is_default"`
	ChannelCount   int    `json:"channel_count"`
	ActiveChannels int    `json:"active_channels"`
	InFlight       int    `json:"in_flight"`
	Capacity       int    `json:"capacity"`
	Waiting        int    `json:"waiting"`
	Slots          int    `json:"slots"`
	Successes      int64  `json:"successes"`
	Failures       int64  `json:"failures"`
	Requests       int64  `json:"requests"`
	RecentSuccess  int64  `json:"recent_successes"`
	RecentFailures int64  `json:"recent_failures"`
	AvgMS          int64  `json:"avg_ms"`
}

type cacheEntry struct {
	expires time.Time
	body    []byte
}

var statusCache = struct {
	sync.Mutex
	m map[string]cacheEntry
}{m: map[string]cacheEntry{}}

func (s *Server) cachedJSON(w http.ResponseWriter, key string, ttl time.Duration, fn func() (any, error)) {
	now := time.Now()
	statusCache.Lock()
	if e, ok := statusCache.m[key]; ok && now.Before(e.expires) {
		statusCache.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(e.body)
		return
	}
	statusCache.Unlock()
	v, err := fn()
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	body, _ := json.Marshal(v)
	statusCache.Lock()
	statusCache.m[key] = cacheEntry{expires: now.Add(ttl), body: body}
	statusCache.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

// configuredChannelModels 返回渠道配置的上游模型集合（去重、去空）。
func configuredChannelModels(ch *store.Channel) []string {
	if ch == nil {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, 1+len(ch.Models))
	add := func(model string) {
		model = strings.TrimSpace(model)
		if model == "" {
			return
		}
		if _, ok := seen[model]; ok {
			return
		}
		seen[model] = struct{}{}
		out = append(out, model)
	}
	add(ch.ModelName)
	for _, model := range ch.Models {
		add(model)
	}
	return out
}

// poolStatus 汇总池实时状态；按请求任务书只读展示，不改变调度状态。
func (s *Server) poolStatus(w http.ResponseWriter, r *http.Request) {
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	if hours <= 0 {
		hours = 24
	}
	s.cachedJSON(w, "pool-status:"+strconv.Itoa(hours), 1*time.Second, func() (any, error) {
		pools, err := s.st.ListPools()
		if err != nil {
			return nil, err
		}
		channels, err := s.st.ListChannels()
		if err != nil {
			return nil, err
		}
		stats, err := s.st.ChannelStats(hours)
		if err != nil {
			return nil, err
		}
		channelPool := map[int64]int64{}
		for _, ch := range channels {
			channelPool[ch.ID] = ch.PoolID
			if ch.PoolID == 0 {
				def, _ := s.st.DefaultPool()
				if def != nil {
					channelPool[ch.ID] = def.ID
				}
			}
		}
		byPool := map[int64]*PoolStatus{}
		for _, p := range pools {
			// 调度器只有全局排队计数，没有池级队列；不能把全局值复制到每个池。
			byPool[p.ID] = &PoolStatus{PoolID: p.ID, PoolName: p.Name, IsDefault: p.IsDefault}
		}
		// 无渠道的池也保留，缺口数据为 0。
		configuredKeys := map[string]struct{}{}
		for _, ch := range channels {
			pid := channelPool[ch.ID]
			ps := byPool[pid]
			if ps == nil {
				continue
			}
			ps.ChannelCount++
			if !ch.Enabled {
				continue
			}
			models := configuredChannelModels(ch)
			for _, model := range models {
				key := strconv.FormatInt(ch.ID, 10) + "|" + model
				if _, ok := configuredKeys[key]; ok {
					continue
				}
				configuredKeys[key] = struct{}{}
				// 调度器槽位只在首次请求时创建；无流量时也要展示配置槽位与容量，
				// 否则重启后池状态全是 0，无法判断池容量。
				ps.Slots++
				ps.Capacity += s.cfg.InitialConcurrency
			}
		}
		for _, st := range s.gw.Sched.Snapshot() {
			pid := channelPool[st.ChannelID]
			ps := byPool[pid]
			if ps == nil {
				continue
			}
			key := strconv.FormatInt(st.ChannelID, 10) + "|" + st.Model
			if _, configured := configuredKeys[key]; configured {
				// 配置槽位已计入初始容量；用运行时实际上限替换初始值。
				ps.Capacity += st.Limit - s.cfg.InitialConcurrency
			} else {
				ps.Slots++
				ps.Capacity += st.Limit
			}
			ps.InFlight += st.InFlight
			ps.Successes += st.Successes
			ps.Failures += st.Failures
			if st.InFlight > 0 || st.State == "busy" || st.State == "active" {
				ps.ActiveChannels++
			}
		}
		for _, row := range stats {
			pid := row.PoolID
			ps := byPool[pid]
			if ps == nil {
				continue
			}
			ps.Requests += row.Requests
			ps.RecentSuccess += row.Successes
			ps.RecentFailures += row.Failures
			if row.Requests > 0 {
				ps.AvgMS += row.AvgMS * row.Requests
			}
		}
		out := make([]*PoolStatus, 0, len(pools))
		if failureCounts, err := s.st.RecentRequestFailureCountsByPool(hours); err == nil {
			for poolID, count := range failureCounts {
				if ps := byPool[poolID]; ps != nil {
					ps.RecentFailures = count
					ps.Failures = count
				}
			}
		} else if err != nil && s.log != nil {
			s.log.Warn("recent pool failure counts failed", "error", err.Error())
		}
		for _, p := range pools {
			ps := byPool[p.ID]
			// 进程重启后调度器累计值小于近 24h 请求量；池状态列统一使用
			// 近 24h 成功/失败口径，避免展示矛盾。
			if ps.RecentSuccess+ps.RecentFailures >= ps.Requests {
				ps.Successes = ps.RecentSuccess
				ps.Failures = ps.RecentFailures
			}
			if ps.Capacity < 0 {
				ps.Capacity = 0
			}
			if ps.Requests > 0 {
				ps.AvgMS = ps.AvgMS / ps.Requests
			}
			out = append(out, ps)
		}
		return map[string]any{"pools": out, "waiting": s.gw.Sched.Waiting()}, nil
	})
}

// timeSeries GET /admin/stats/timeseries?hours=24&pool_id=
func (s *Server) timeSeries(w http.ResponseWriter, r *http.Request) {
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	if hours <= 0 {
		hours = 24
	}
	var poolID int64
	if v, err := strconv.ParseInt(r.URL.Query().Get("pool_id"), 10, 64); err == nil {
		poolID = v
	}
	key := "timeseries:" + strconv.Itoa(hours) + ":" + strconv.FormatInt(poolID, 10)
	s.cachedJSON(w, key, 10*time.Second, func() (any, error) {
		points, err := s.st.RequestTimeseries(hours, poolID)
		if err != nil {
			return nil, err
		}
		if points == nil {
			points = []*store.TimePoint{}
		}
		return map[string]any{"hours": hours, "points": points}, nil
	})
}

var storageStatsState = struct {
	sync.Mutex
	stats    *store.StorageStats
	loadedAt time.Time
	loading  bool
}{}

// refreshStorageStats 后台刷新：首次全量，后续在上一份结果上增量估算。
func refreshStorageStats(st *store.Store, full bool) {
	if st == nil {
		return
	}
	storageStatsState.Lock()
	prev := storageStatsState.stats
	storageStatsState.loading = true
	storageStatsState.Unlock()

	var next *store.StorageStats
	var err error
	if !full && prev != nil {
		next, err = st.StorageStatsIncremental(prev)
	}
	if full || next == nil || err != nil {
		next, err = st.StorageStats()
	}
	now := time.Now()
	storageStatsState.Lock()
	if err == nil && next != nil {
		storageStatsState.stats = next
		storageStatsState.loadedAt = now
	}
	storageStatsState.loading = false
	storageStatsState.Unlock()
	if err == nil && next != nil {
		_ = st.SaveStorageStatsSnapshot(next)
	}
}

// warmStorageCache 启动时优先恢复上次快照，再后台增量刷新；无快照才全量。
func warmStorageCache(st *store.Store) {
	if st == nil {
		return
	}
	if snapshot, err := st.LoadStorageStatsSnapshot(); err == nil && snapshot != nil &&
		snapshot.LastRequestID > 0 && snapshot.LastSeqNodeID > 0 {
		snapshot.Loading = false
		storageStatsState.Lock()
		storageStatsState.stats = snapshot
		storageStatsState.loadedAt = time.Now()
		storageStatsState.Unlock()
		go refreshStorageStats(st, false)
		return
	}
	go refreshStorageStats(st, true)
}
