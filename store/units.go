package store

// 请求内容存储 v2（MySQL 移植）：数据单元（内容寻址 + zstd）+ 序列前缀树。
//
// 背景与语义保持 model-relay/internal/store/units.go：
//   - data_units：CDC 分块，SHA-256 内容寻址，重复单元全局只存一份；
//     codec/csize 记录 zstd 压缩结果（编码/阈值见 compress.go）。
//   - seq_nodes：单元序列前缀树，节点身份 = (parent_id, unit_hash)，
//     parent_id=0 为根；相同前置序列共享节点链，bytes 为根→节点累计
//     未压缩字节数。
//   - request_seqs：每请求每段一条头节点指针（head_id + nchunks），
//     segment 1..4 = 客户端请求/客户端响应/上游请求/上游响应。
//
// 读取：自 head 迭代回溯到根（避免 MySQL 递归 CTE 默认 1000 层深度限制），
// 按 data_units 解压拼接——字节级还原，不截断、不抽样。
// 回收：request_logs 删除后清 request_seqs 行，再回收前缀树孤儿节点与无
// 引用 data_units。MySQL 无 VACUUM/rowid/dbstat，回收逻辑见 gcSeqNodes/
// gcUnits（§4.6）。
//
// SQLite-only 存量迁移（MigrateRequestUnits / MigrateRequestBodies /
// MigrateUnitRowid / MigrateUnitCompression）已移除，不再调用：新库为空，
// 不导入旧 relay 数据（§4.4）：旧 relay 的 schema 与令牌体系已废弃，无兼容迁移路径。

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"time"
)

// 内容分块参数：min 2KB / 平均 8KB（2^13）/ 上限 64KB。保持原值，
// 分块边界由内容决定，跨进程/版本一致才能跨请求去重。
const (
	unitMinSize   = 2048
	unitAvgBits   = 13
	unitMaxSize   = 65536
	unitChunkMask = (1 << unitAvgBits) - 1
)

// 请求内容的 4 个 segment 编号（request_seqs.segment）。
const (
	segRequestBody  = 1 // 客户端请求体
	segResponseBody = 2 // 客户端响应体（流式=原样 SSE）
	segUpstreamReq  = 3 // 发往上游的请求体
	segUpstreamResp = 4 // 上游原始响应（流式=原样 SSE）
)

// gearTab Gear 滚动哈希表（splitmix64 生成，确定性）。
var gearTab [256]uint64

func init() {
	var x uint64 = 0x9E3779B97F4A7C15
	for i := range gearTab {
		x += 0x9E3779B97F4A7C15
		z := x
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		z ^= z >> 31
		gearTab[i] = z
	}
}

// chunkSlices 内容定义分块：返回 body 上的连续切片（视图，不拷贝）。
// 每个 chunk 的切点只取决于自身内容（跳过 min 区不参与哈希），相同内容
// 在任意偏移处切出的块一致——这是跨请求去重的前提。
func chunkSlices(b []byte) [][]byte {
	var out [][]byte
	n := len(b)
	for i := 0; i < n; {
		h := uint64(0)
		j := i
		end := min(i+unitMinSize, n)
		for j < end { // min 区：滚哈希但不判切点
			h = (h << 1) + gearTab[b[j]]
			j++
		}
		cut := min(i+unitMaxSize, n)
		for j < cut {
			h = (h << 1) + gearTab[b[j]]
			j++
			if h&unitChunkMask == 0 {
				break
			}
		}
		out = append(out, b[i:j])
		i = j
	}
	return out
}

// seqWriter 序列前缀树写入器：DAL 禁止 server prepared statements，事务内
// 直接 Exec/QueryRow（DSN 已开启 interpolateParams）。
type seqWriter struct {
	tx *dbTx
}

func newSeqWriter(tx *dbTx) (*seqWriter, error) {
	return &seqWriter{tx: tx}, nil
}

func (w *seqWriter) close() {}

// child 点查 (parent, hash) 是否已存在；存在时返回节点 id 与其累计字节。
func (w *seqWriter) child(parent int64, hash []byte) (id, bytes int64, found bool, err error) {
	query := `SELECT id, bytes FROM seq_nodes
		WHERE parent_id=? AND unit_hash=? FOR UPDATE`
	if !w.tx.mysql {
		query = `SELECT id, bytes FROM seq_nodes WHERE parent_id=? AND unit_hash=?`
	}
	err = w.tx.QueryRow(query, parent, hash).Scan(&id, &bytes)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	return id, bytes, true, nil
}

// addNode 新建节点并返回 id；并发相同内容用 INSERT IGNORE + 回查。
func (w *seqWriter) addNode(parent int64, hash []byte, cum int64) (int64, error) {
	if !w.tx.mysql {
		// SQLite：INSERT OR IGNORE 后按 RowsAffected 判断是否新建；
		// 不能依赖 LastInsertId（DO NOTHING 时会返回连接上一次的 rowid）。
		res, err := w.tx.Exec(`INSERT OR IGNORE INTO seq_nodes(parent_id,unit_hash,bytes)
			VALUES(?,?,?)`, parent, hash, cum)
		if err != nil {
			return 0, err
		}
		if n, aerr := res.RowsAffected(); aerr == nil && n > 0 {
			return res.LastInsertId()
		}
		var existing int64
		if err := w.tx.QueryRow(`SELECT id, bytes FROM seq_nodes WHERE parent_id=? AND unit_hash=?`,
			parent, hash).Scan(&existing, &cum); err != nil {
			return 0, err
		}
		return existing, nil
	}
	res, err := w.tx.Exec(`INSERT INTO seq_nodes(parent_id,unit_hash,bytes)
		VALUES(?,?,?) ON CONFLICT(parent_id, unit_hash) DO NOTHING`, parent, hash, cum)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil || id > 0 {
		return id, err
	}
	var existing int64
	if err := w.tx.QueryRow(`SELECT id, bytes FROM seq_nodes
		WHERE parent_id=? AND unit_hash=? FOR UPDATE`, parent, hash).Scan(&existing, &cum); err != nil {
		return 0, err
	}
	return existing, nil
}

// addSeq 写入某请求某段的头节点指针。
func (w *seqWriter) addSeq(requestID int64, seg int, head int64, n int) error {
	_, err := w.tx.Exec(`INSERT INTO request_seqs(request_id,segment,head_id,nchunks)
		VALUES(?,?,?,?)`, requestID, seg, head, n)
	return err
}

// storeRequestUnits 把 4 段请求内容切块入单元表并挂到前缀树上（单元 upsert
// + 节点复用/新建 + 段头指针）。必须在包含 request_logs 行插入的同一事务
// 内调用，保证原子（§4.2.3 写入一致性）。
func storeRequestUnits(tx *dbTx, requestID int64, segs [4][]byte) error {
	w, err := newSeqWriter(tx)
	if err != nil {
		return err
	}
	defer w.close()
	created := now()
	for seg, body := range segs {
		parent := int64(0)
		cum := int64(0)
		n := 0
		for _, c := range chunkSlices(body) {
			sum := sha256.Sum256(c)
			id, nodeBytes, found, err := w.child(parent, sum[:])
			if err != nil {
				return err
			}
			if found {
				// 前置序列命中：节点链已存在，单元也必然存在，无需再写。
				parent, cum = id, nodeBytes
				n++
				continue
			}
			codec, data := encodeUnit(c)
			if _, err := w.tx.Exec(`INSERT INTO data_units(hash,size,codec,csize,data,created_at)
				VALUES(?,?,?,?,?,?) ON CONFLICT(hash) DO NOTHING`, sum[:], len(c), codec, len(data), data, created); err != nil {
				return err
			}
			cum += int64(len(c))
			if parent, err = w.addNode(parent, sum[:], cum); err != nil {
				return err
			}
			n++
		}
		if n > 0 {
			if err := w.addSeq(requestID, seg+1, parent, n); err != nil {
				return err
			}
		}
	}
	return nil
}

// loadSeq 重组一个序列（head 链）：迭代回溯到根，按根→叶顺序拼接，
// 单元按 codec 透明解压。返回原始字节（字节级还原）。
//
// 不用 MySQL 递归 CTE：cte_max_recursion_depth 默认 1000，长流式响应
// （数万单元）会超限；迭代实现不受深度限制，连接池友好。
func (s *Store) loadSeq(headID int64) (string, error) {
	var chunks [][]byte
	id := headID
	for guard := 0; id > 0; guard++ {
		if guard > 50_000_000 {
			return "", errors.New("store: seq chain too deep (possible cycle)")
		}
		var (
			parentID int64
			codec    int
			data     []byte
		)
		err := s.db.QueryRow(`SELECT n.parent_id, du.codec, du.data
			FROM seq_nodes n JOIN data_units du ON du.hash = n.unit_hash
			WHERE n.id=?`, id).Scan(&parentID, &codec, &data)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return "", nil
			}
			return "", err
		}
		raw, err := decodeUnit(codec, data)
		if err != nil {
			return "", err
		}
		chunks = append(chunks, raw)
		id = parentID
	}
	// chunks 为叶→根，反转拼接。
	var sb strings.Builder
	for i := len(chunks) - 1; i >= 0; i-- {
		sb.Write(chunks[i])
	}
	return sb.String(), nil
}

// loadRequestContent 按前缀树重组 4 段内容（字节级还原）。
// ok=false 表示该请求无序列指针（新库不应出现；异常时上层返回空内容）。
func (s *Store) loadRequestContent(requestID int64) (segs [4]string, ok bool) {
	rows, err := s.db.Query(`SELECT segment, head_id FROM request_seqs WHERE request_id=?`, requestID)
	if err != nil {
		return [4]string{}, false
	}
	var heads [4]int64
	found := false
	for rows.Next() {
		var seg int
		var head int64
		if rows.Scan(&seg, &head) == nil && seg >= segRequestBody && seg <= segUpstreamResp && head > 0 {
			heads[seg-1] = head
			found = true
		}
	}
	rows.Close()
	if !found {
		return [4]string{}, false
	}
	for i, head := range heads {
		if head == 0 {
			continue
		}
		body, err := s.loadSeq(head)
		if err != nil {
			slog.Warn("load request seq", "request_id", requestID, "segment", i+1, "err", err)
			return [4]string{}, false
		}
		segs[i] = body
	}
	return segs, true
}

// gcSeqNodes 回收前缀树孤儿节点（MySQL 版）：
//   - 以 request_seqs.head_id 为起点，递归 CTE 求存活节点集合（祖先链）；
//   - 删除集合外且 id <= 快照 MAX(id) 的节点。
//
// 使用 pinned 连接 + GET_LOCK 串行化多实例 GC；SET SESSION
// cte_max_recursion_depth 避免长链被默认 1000 层限制截断。
//
// 并发边界：GC 与在线写入仍有极小窗口（新请求复用旧的孤儿链作为头节点）。
// R11 的维护调度必须单实例触发清理（或扩展为租约驱动）；当前 GET_LOCK
// 只保证 GC 之间互斥。TODO(R11): 将清理任务纳入 model_relay_scheduler_leases
// 维护租约，或为 request_seqs/seq_nodes 增加引用保护。
func (s *Store) gcSeqNodes() (int64, error) {
	if !s.db.mysql {
		return s.gcSeqNodesSQLite()
	}
	return s.withMaintenanceLock("model_relay_gc_seq_nodes", func(ctx context.Context, conn *sql.Conn) (int64, error) {
		if _, err := conn.ExecContext(ctx, "SET SESSION cte_max_recursion_depth = 1000000"); err != nil {
			return 0, err
		}
		var maxID int64
		if err := conn.QueryRowContext(ctx,
			"SELECT COALESCE(MAX(id),0) FROM model_relay_seq_nodes").Scan(&maxID); err != nil {
			return 0, err
		}
		if maxID == 0 {
			return 0, nil
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return 0, err
		}
		defer func() { _ = tx.Rollback() }()
		for _, q := range []string{
			"DROP TEMPORARY TABLE IF EXISTS model_relay_gc_live_nodes",
			"CREATE TEMPORARY TABLE model_relay_gc_live_nodes (id BIGINT UNSIGNED NOT NULL PRIMARY KEY) ENGINE=InnoDB",
			`INSERT IGNORE INTO model_relay_gc_live_nodes(id)
			 WITH RECURSIVE live(id) AS (
				SELECT head_id FROM model_relay_request_seqs
				UNION
				SELECT n.parent_id FROM model_relay_seq_nodes n JOIN live l ON n.id = l.id
				WHERE n.parent_id > 0
			 ) SELECT id FROM live`,
		} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				return 0, err
			}
		}
		res, err := tx.ExecContext(ctx, `DELETE n FROM model_relay_seq_nodes n
			LEFT JOIN model_relay_gc_live_nodes l ON l.id = n.id
			WHERE l.id IS NULL AND n.id <= ?`, maxID)
		if err != nil {
			return 0, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, "DROP TEMPORARY TABLE IF EXISTS model_relay_gc_live_nodes"); err != nil {
			return n, err
		}
		return n, tx.Commit()
	})
}

// gcUnits 回收孤儿单元：前缀树里已无任何节点引用的 data_units 行。
// 在请求日志删除（清空/按期清理）后调用；idx_hash 使 JOIN 为索引点查。
func (s *Store) gcUnits() (int64, error) {
	if !s.db.mysql {
		return s.gcUnitsSQLite()
	}
	return s.withMaintenanceLock("model_relay_gc_units", func(ctx context.Context, conn *sql.Conn) (int64, error) {
		res, err := conn.ExecContext(ctx, `DELETE du FROM model_relay_data_units du
			LEFT JOIN model_relay_seq_nodes n ON n.unit_hash = du.hash
			WHERE n.id IS NULL`)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	})
}

// withMaintenanceLock 在 pinned 连接上取 MySQL 命名锁执行维护操作。
// 拿不到锁（其他实例正在 GC）时跳过并返回 0，不阻塞请求路径。
func (s *Store) withMaintenanceLock(name string, fn func(context.Context, *sql.Conn) (int64, error)) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if !s.db.mysql {
		conn, err := sqliteConn(ctx, s.db.DB)
		if err != nil {
			return 0, err
		}
		defer conn.Close()
		return fn(ctx, conn)
	}
	conn, err := s.db.DB.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", name, 5).Scan(&got); err != nil {
		return 0, err
	}
	if !got.Valid || got.Int64 != 1 {
		slog.Warn("store: maintenance lock busy, skip", "lock", name)
		return 0, nil
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), "SELECT RELEASE_LOCK(?)", name) }()
	return fn(ctx, conn)
}

func (s *Store) countUnits() (int64, error) {
	var n int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM data_units`).Scan(&n)
	return n, err
}

// StorageStats 存储去重指标：全局内容寻址（sha256 分块）+ 单元压缩 +
// 前置序列共享（前缀树）。logical_bytes = 所有请求引用的未压缩字节之和；
// stored_bytes = data_units 实际占用（压缩后）。
type StorageStats struct {
	UniqueUnits  int64   `json:"unique_units"`
	StoredBytes  int64   `json:"stored_bytes"`
	ManifestRefs int64   `json:"manifest_refs"`
	LogicalBytes int64   `json:"logical_bytes"`
	DedupRatio   float64 `json:"dedup_ratio"` // logical/stored
	SavedPercent float64 `json:"saved_percent"`
	RequestLogs  int64   `json:"request_logs"`
	// LastRequestID 是本次统计覆盖到的最大 request_logs.id，用于增量统计。
	LastRequestID int64 `json:"last_request_id,omitempty"`
	// LastSeqNodeID 是本次统计覆盖到的最大 seq_nodes.id，用于估算新增唯一单元。
	LastSeqNodeID int64 `json:"last_seq_node_id,omitempty"`
	// Loading 表示后台正在刷新（前端可显示“统计中”）。
	Loading bool `json:"loading,omitempty"`
}

// StorageStatsIncremental 在上一份统计基础上增量累加请求日志、清单引用和
// 逻辑体积；唯一单元/实际字节仍沿用上次全量结果，由调用方定期全量校准。
func (s *Store) StorageStatsIncremental(prev *StorageStats) (*StorageStats, error) {
	if prev == nil || prev.LastRequestID <= 0 {
		return s.StorageStats()
	}
	next := *prev
	var newLogs, maxLogID int64
	if err := s.db.QueryRow(
		`SELECT COUNT(*), COALESCE(MAX(id), ?) FROM request_logs WHERE id > ?`,
		prev.LastRequestID, prev.LastRequestID,
	).Scan(&newLogs, &maxLogID); err != nil {
		return nil, err
	}
	if newLogs > 0 {
		var refs, logical int64
		if err := s.db.QueryRow(
			`SELECT COALESCE(SUM(nchunks),0) FROM request_seqs WHERE request_id > ?`,
			prev.LastRequestID,
		).Scan(&refs); err != nil {
			return nil, err
		}
		if err := s.db.QueryRow(
			`SELECT COALESCE(SUM(n.bytes),0)
			 FROM request_seqs rs JOIN seq_nodes n ON n.id = rs.head_id
			 WHERE rs.request_id > ?`, prev.LastRequestID,
		).Scan(&logical); err != nil {
			return nil, err
		}
		next.RequestLogs += newLogs
		next.ManifestRefs += refs
		next.LogicalBytes += logical
	}
	if maxLogID > next.LastRequestID {
		next.LastRequestID = maxLogID
	}
	// 无需精确且不考虑删除：用新增 seq_nodes 估算新增唯一单元与实际存储。
	// 不做全表 data_units 扫描，内容寻址的去重会带来一定高估。
	var newNodeCount, maxNodeID int64
	if err := s.db.QueryRow(
		`SELECT COUNT(*), COALESCE(MAX(id), ?) FROM seq_nodes WHERE id > ?`,
		prev.LastSeqNodeID, prev.LastSeqNodeID,
	).Scan(&newNodeCount, &maxNodeID); err != nil {
		return nil, err
	}
	if newNodeCount > 0 {
		avgStored := int64(0)
		if prev.UniqueUnits > 0 {
			avgStored = prev.StoredBytes / prev.UniqueUnits
		}
		next.UniqueUnits += newNodeCount
		next.StoredBytes += newNodeCount * avgStored
	}
	if maxNodeID > next.LastSeqNodeID {
		next.LastSeqNodeID = maxNodeID
	}
	if next.StoredBytes > 0 && next.LogicalBytes > 0 {
		next.DedupRatio = float64(next.LogicalBytes) / float64(next.StoredBytes)
		next.SavedPercent = (1 - float64(next.StoredBytes)/float64(next.LogicalBytes)) * 100
	}
	return &next, nil
}

// StorageStats 汇总当前存储去重情况（管理 API 用）。
func (s *Store) StorageStats() (*StorageStats, error) {
	st := &StorageStats{}
	if err := s.db.QueryRow(`SELECT COUNT(*),
		COALESCE(SUM(CASE WHEN csize>0 THEN csize ELSE length(data) END),0)
		FROM data_units`).Scan(&st.UniqueUnits, &st.StoredBytes); err != nil {
		return nil, err
	}
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(nchunks),0) FROM request_seqs`).Scan(&st.ManifestRefs); err != nil {
		return nil, err
	}
	// 段头节点冗余累计字节：逻辑体积一次 JOIN 聚合，无需逐链回溯。
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(n.bytes),0)
		FROM request_seqs rs JOIN seq_nodes n ON n.id = rs.head_id`).Scan(&st.LogicalBytes); err != nil {
		return nil, err
	}
	if err := s.db.QueryRow(`SELECT COUNT(*), COALESCE(MAX(id),0) FROM request_logs`).Scan(&st.RequestLogs, &st.LastRequestID); err != nil {
		return nil, err
	}
	if err := s.db.QueryRow(`SELECT COALESCE(MAX(id),0) FROM seq_nodes`).Scan(&st.LastSeqNodeID); err != nil {
		return nil, err
	}
	if st.StoredBytes > 0 && st.LogicalBytes > 0 {
		st.DedupRatio = float64(st.LogicalBytes) / float64(st.StoredBytes)
		st.SavedPercent = (1 - float64(st.StoredBytes)/float64(st.LogicalBytes)) * 100
	}
	return st, nil
}
