package store

// 请求内容存储 v2：数据单元（内容寻址 + 压缩）+ 序列前缀树（前置序列共享）。
//
// 背景：v1 已把请求 4 段内容按 CDC 分块、sha256 内容寻址存入 data_units，
// 重复单元全局只存一份；但每个请求仍保存完整的有序单元清单
// （request_units，951k 行 / 表 45.7MB + 索引 47.2MB）。同一会话连续请求
// 的请求体是「上一请求体 + 上一响应 + 新消息」的追加关系，实测 90.35% 的
// 清单引用是已有前置序列的重复——同一段前缀被逐请求重存。
//
// 结构：
//   - data_units：数据单元（CDC 分块，sha256 寻址，重复只存一份），v2 增加
//     codec/csize 列，按 zstd L3 压缩存储（实测 9.6x，见 compress.go）。
//   - seq_nodes：单元序列前缀树。节点身份 = (parent_id, unit_hash)，根节点
//     parent_id=0；"请求某段的单元序列" = 从根到终节点的一条链。相同前置
//     序列 → 相同节点链，全局只存一份；bytes 为根→节点的未压缩字节累计
//     （逻辑体积，统计免 JOIN）。实测 952,902 条引用 → 91,939 个节点（90.35%
//     复用）。
//   - request_seqs：每请求每段一条「头节点」指针（head_id + nchunks）。
//     "请求 = 基础单元的共享前缀链"。
//
// 读取：递归 CTE 自 head 回溯到根（depth DESC = 根→叶），按 data_units
// 解压拼接——字节级还原，详情接口/管理台展示逻辑零改动。
// 回收：request_logs 行删除后由调用方清理 request_seqs 行；gcSeqNodes 迭代
// 删除「非任何 request_seqs 头、且无子节点」的叶子节点直到收敛；gcUnits
// 再删除不再被任何节点引用的 data_units。
// 存量迁移：MigrateRequestUnits 把旧 request_units 清单转成前缀树（幂等、
// 断点续跑），完成后 DROP 旧表；MigrateUnitCompression 见 compress.go。
// VACUUM 由部署方在迁移完成后执行以回收磁盘。

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// 内容分块参数：min 2KB / 平均 8KB（2^13）/ 上限 64KB。
// 清单开销：v2 由前缀树承担（唯一节点 ≈ 新增内容块），远低于 v1 的
// 每请求全清单（≈40B/8KB）。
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

// gearTab Gear 滚动哈希表（splitmix64 生成，确定性：跨进程/版本一致，
// 否则新旧数据分块边界不一致会破坏去重）。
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

// seqWriter 序列前缀树写入器：复用预处理语句，在调用方事务内工作。
type seqWriter struct {
	selNode *sql.Stmt
	insNode *sql.Stmt
	insUnit *sql.Stmt
	insSeq  *sql.Stmt
}

func newSeqWriter(tx *sql.Tx) (*seqWriter, error) {
	w := &seqWriter{}
	var err error
	if w.selNode, err = tx.Prepare(`SELECT id, bytes FROM seq_nodes
		WHERE parent_id=? AND unit_hash=?`); err != nil {
		return nil, err
	}
	if w.insNode, err = tx.Prepare(`INSERT INTO seq_nodes(parent_id,unit_hash,bytes)
		VALUES(?,?,?)`); err != nil {
		w.close()
		return nil, err
	}
	if w.insUnit, err = tx.Prepare(`INSERT INTO data_units(hash,size,codec,csize,data,created_at)
		VALUES(?,?,?,?,?,?) ON CONFLICT(hash) DO NOTHING`); err != nil {
		w.close()
		return nil, err
	}
	if w.insSeq, err = tx.Prepare(`INSERT INTO request_seqs(request_id,segment,head_id,nchunks)
		VALUES(?,?,?,?)`); err != nil {
		w.close()
		return nil, err
	}
	return w, nil
}

func (w *seqWriter) close() {
	for _, st := range []*sql.Stmt{w.selNode, w.insNode, w.insUnit, w.insSeq} {
		if st != nil {
			_ = st.Close()
		}
	}
}

// child 点查 (parent, hash) 是否已存在；存在时返回节点 id 与其累计字节。
func (w *seqWriter) child(parent int64, hash []byte) (id, bytes int64, found bool, err error) {
	err = w.selNode.QueryRow(parent, hash).Scan(&id, &bytes)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	return id, bytes, true, nil
}

// addNode 新建节点并返回 id（同一事务内不会与其它写入者竞争）。
func (w *seqWriter) addNode(parent int64, hash []byte, cum int64) (int64, error) {
	res, err := w.insNode.Exec(parent, hash, cum)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// addSeq 写入某请求某段的头节点指针。
func (w *seqWriter) addSeq(requestID int64, seg int, head int64, n int) error {
	_, err := w.insSeq.Exec(requestID, seg, head, n)
	return err
}

// acquireWriteLock 在事务开头先取写锁再读：BEGIN DEFERRED 事务若先读后写，
// 期间其它连接提交过写事务会导致升级失败（SQLITE_BUSY_SNAPSHOT）。UPDATE
// schema_meta 是无副作用的极小写，仅用于立即升级为写事务，避免迁移事务与
// 在线写入竞争时整批失败。必须在任何 SELECT 之前调用。
func acquireWriteLock(tx *sql.Tx) error {
	_, err := tx.Exec(`UPDATE schema_meta SET value=value`)
	return err
}

// storeRequestUnits 把 4 段请求内容切块入单元表并挂到前缀树上（单元 upsert
// + 节点复用/新建 + 段头指针）。必须在包含 request_logs 行插入的同一事务
// 内调用，保证原子。
func storeRequestUnits(tx *sql.Tx, requestID int64, segs [4][]byte) error {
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
			if _, err := w.insUnit.Exec(sum[:], len(c), codec, len(data), data, created); err != nil {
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

// unitRef 迁移用：已有单元的哈希 + 未压缩字节数。
type unitRef struct {
	hash []byte
	size int64
}

// insertUnitSeq 用已有单元（不重新分块/压缩）为某请求某段建前缀链。
func insertUnitSeq(tx *sql.Tx, requestID int64, seg int, units []unitRef) error {
	if len(units) == 0 {
		return nil
	}
	w, err := newSeqWriter(tx)
	if err != nil {
		return err
	}
	defer w.close()
	parent := int64(0)
	cum := int64(0)
	for _, u := range units {
		id, nodeBytes, found, err := w.child(parent, u.hash)
		if err != nil {
			return err
		}
		if found {
			parent, cum = id, nodeBytes
			continue
		}
		cum += u.size
		if parent, err = w.addNode(parent, u.hash, cum); err != nil {
			return err
		}
	}
	return w.addSeq(requestID, seg, parent, len(units))
}

// loadSeq 重组一个序列（head 链）：CTE 回溯到根，按 depth DESC 拼接，
// 单元按 codec 透明解压。返回原始字节。
func (s *Store) loadSeq(headID int64) (string, error) {
	rows, err := s.db.Query(`WITH RECURSIVE chain(id,parent_id,unit_hash,depth) AS (
			SELECT id,parent_id,unit_hash,0 FROM seq_nodes WHERE id = ?
			UNION ALL
			SELECT n.id,n.parent_id,n.unit_hash,c.depth+1
			FROM seq_nodes n JOIN chain c ON n.id = c.parent_id
		)
		SELECT c.unit_hash, du.codec, du.data
		FROM chain c JOIN data_units du ON du.hash = c.unit_hash
		ORDER BY c.depth DESC`, headID)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var hash, data []byte
		var codec int
		if err := rows.Scan(&hash, &codec, &data); err != nil {
			return "", err
		}
		raw, err := decodeUnit(codec, data)
		if err != nil {
			return "", err
		}
		sb.Write(raw)
	}
	return sb.String(), rows.Err()
}

// loadRequestContent 按前缀树重组 4 段内容（字节级还原）。
// ok=false 表示该请求无序列指针（存量未迁移行），调用方回退 legacy 列。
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
		// 迁移窗口期兼容：旧清单尚未转成前缀树时按旧结构读。
		return s.loadLegacyRequestContent(requestID)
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

// loadLegacyRequestContent v1 清单读取（仅迁移窗口期/旧库回退用）。
func (s *Store) loadLegacyRequestContent(requestID int64) (segs [4]string, ok bool) {
	rows, err := s.db.Query(`SELECT ru.segment, du.codec, du.data
		FROM request_units ru JOIN data_units du ON du.hash = ru.unit_hash
		WHERE ru.request_id = ? ORDER BY ru.segment, ru.seq`, requestID)
	if err != nil {
		return [4]string{}, false
	}
	defer rows.Close()
	var buf [4]bytes.Buffer
	for rows.Next() {
		var seg, codec int
		var data []byte
		if err := rows.Scan(&seg, &codec, &data); err != nil {
			return [4]string{}, false
		}
		if seg < segRequestBody || seg > segUpstreamResp {
			continue
		}
		raw, err := decodeUnit(codec, data)
		if err != nil {
			return [4]string{}, false
		}
		buf[seg-1].Write(raw)
		ok = true
	}
	if err := rows.Err(); err != nil {
		return [4]string{}, false
	}
	for i := range buf {
		segs[i] = buf[i].String()
	}
	return segs, ok
}

// gcSeqNodes 回收前缀树孤儿节点：先自所有序列头节点回溯出「存活节点集合」
// （递归 CTE），再删除集合外的节点。
// 注意不能按「叶子迭代删除」：单条链可长达数百节点（超大请求），迭代次数
// 与链深成正比；一次 kept-set 递归 O(存活节点数) 更稳。
func (s *Store) gcSeqNodes() (int64, error) {
	res, err := s.db.Exec(`DELETE FROM seq_nodes WHERE id NOT IN (
		WITH RECURSIVE live(id) AS (
			SELECT head_id FROM request_seqs
			UNION
			SELECT n.parent_id FROM seq_nodes n JOIN live l ON n.id = l.id
			WHERE n.parent_id > 0
		)
		SELECT id FROM live)`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// gcUnits 回收孤儿单元：前缀树里已无任何节点引用的 data_units 行。
// 在请求日志删除（清空/按期清理）后调用；索引 idx_seq_nodes_hash 使逐单元
// EXISTS 探测为 B 树点查。
func (s *Store) gcUnits() (int64, error) {
	res, err := s.db.Exec(`DELETE FROM data_units WHERE NOT EXISTS
		(SELECT 1 FROM seq_nodes n WHERE n.unit_hash = data_units.hash)`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// bodyUnitsMarker 存量 body 迁移的断点标记（schema_meta）。
const bodyUnitsMarker = "body_units_v1"

// MigrateRequestBodies 存量迁移：把 request_logs 的 4 个 body 列切块入
// 单元表，成功后同事务清空原列。幂等 + 断点续跑（schema_meta 记录进度）；
// 结束后打日志提示 VACUUM。应在 BackfillDerivedSessions 完成后调用
// （回填读取的是 body 列，先回填后迁移避免竞争）。
func (s *Store) MigrateRequestBodies() {
	var done string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, bodyUnitsMarker).Scan(&done)
	if done == "done" {
		return
	}
	last, _ := strconv.ParseInt(done, 10, 64)
	var rowsDone int64
	start := time.Now()
	for {
		rows, err := s.db.Query(`SELECT id, request_body, response_body,
			upstream_request_body, upstream_response_body
			FROM request_logs WHERE id > ? ORDER BY id LIMIT 100`, last)
		if err != nil {
			slog.Warn("body units migrate query", "err", err)
			return
		}
		type row struct {
			id   int64
			body [4]string
		}
		var batch []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.id, &r.body[0], &r.body[1], &r.body[2], &r.body[3]); err == nil {
				batch = append(batch, r)
			}
		}
		rows.Close()
		if len(batch) == 0 {
			s.setMarker(bodyUnitsMarker, "done")
			slog.Info("body units migration done",
				"rows", rowsDone, "elapsed", time.Since(start).Round(time.Second),
				"hint", "可执行 sqlite3 data/relay.db 'VACUUM;' 回收磁盘空间")
			return
		}
		for _, r := range batch {
			last = r.id
			if r.body[0] == "" && r.body[1] == "" && r.body[2] == "" && r.body[3] == "" {
				continue // 已迁移（新结构行）或本就无内容
			}
			tx, err := s.db.Begin()
			if err != nil {
				slog.Warn("body units migrate tx", "err", err)
				return
			}
			if err := acquireWriteLock(tx); err != nil {
				_ = tx.Rollback()
				slog.Warn("body units migrate lock", "err", err)
				return
			}
			// 若该请求已有 v2 序列（清单迁移先行），内容已在单元表里，
			// 只清空 legacy 列，避免重复建链。
			var hasSeq int
			_ = tx.QueryRow(`SELECT COUNT(*) FROM request_seqs WHERE request_id=?`, r.id).Scan(&hasSeq)
			if hasSeq == 0 {
				bodies := [4][]byte{[]byte(r.body[0]), []byte(r.body[1]), []byte(r.body[2]), []byte(r.body[3])}
				if err := storeRequestUnits(tx, r.id, bodies); err == nil {
					_, err = tx.Exec(`UPDATE request_logs SET request_body='',
						response_body='', upstream_request_body='', upstream_response_body=''
						WHERE id=?`, r.id)
				}
			} else {
				_, err = tx.Exec(`UPDATE request_logs SET request_body='',
					response_body='', upstream_request_body='', upstream_response_body=''
					WHERE id=?`, r.id)
			}
			if err != nil {
				_ = tx.Rollback()
				slog.Warn("body units migrate row", "id", r.id, "err", err)
				return // 断点留在本批之前，下次续跑
			}
			if err := tx.Commit(); err != nil {
				slog.Warn("body units migrate commit", "err", err)
				return
			}
			rowsDone++
		}
		s.setMarker(bodyUnitsMarker, strconv.FormatInt(last, 10))
		if rowsDone > 0 && rowsDone%2000 == 0 {
			slog.Info("body units migration progress", "rows", rowsDone)
		}
		time.Sleep(25 * time.Millisecond) // 让路在线写入（busy_timeout 兜底）
	}
}

// requestUnitsMarker 清单结构 v2（前缀树）迁移标记。
const requestUnitsMarker = "seq_nodes_v1"

// MigrateRequestUnits 存量迁移：旧 request_units 清单 → seq_nodes 前缀树。
// 按 request_id 升序分批（每批一个事务：建链 + 删旧清单行），schema_meta
// 记录断点；完成后 DROP 旧表并写 done。幂等、可中断续跑。
func (s *Store) MigrateRequestUnits() {
	var marker string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, requestUnitsMarker).Scan(&marker)
	if marker == "done" {
		return
	}
	// 旧表不存在（全新库或已迁移完）→ 直接完成。
	var hasOld int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='request_units'`).Scan(&hasOld)
	if hasOld == 0 {
		s.setMarker(requestUnitsMarker, "done")
		return
	}
	last, _ := strconv.ParseInt(marker, 10, 64)
	start := time.Now()
	var migrated int64
	for {
		// 批小（50 请求）以缩短迁移事务持写锁的时间，让在线写入等待可控。
		ids, err := s.oldManifestBatch(last, 50)
		if err != nil {
			slog.Warn("request units migrate query", "err", err)
			return
		}
		if len(ids) == 0 {
			break
		}
		tx, err := s.db.Begin()
		if err != nil {
			slog.Warn("request units migrate tx", "err", err)
			return
		}
		if err := acquireWriteLock(tx); err != nil {
			_ = tx.Rollback()
			slog.Warn("request units migrate lock", "err", err)
			return
		}
		ok := true
		for _, id := range ids {
			last = id
			if err := s.migrateManifestRow(tx, id); err != nil {
				slog.Warn("request units migrate row", "id", id, "err", err)
				ok = false
				break
			}
			if _, err := tx.Exec(`DELETE FROM request_units WHERE request_id=?`, id); err != nil {
				slog.Warn("request units migrate del", "id", id, "err", err)
				ok = false
				break
			}
			migrated++
		}
		if !ok {
			_ = tx.Rollback()
			return // 断点停在本批之前，下次续跑
		}
		if err := tx.Commit(); err != nil {
			slog.Warn("request units migrate commit", "err", err)
			return
		}
		s.setMarker(requestUnitsMarker, strconv.FormatInt(last, 10))
		time.Sleep(10 * time.Millisecond) // 让路在线写入
	}
	// 全部旧清单行已迁移/删除 → 丢掉旧表与索引，回收其空间（VACUUM 后落盘）。
	if _, err := s.db.Exec(`DROP TABLE IF EXISTS request_units`); err != nil {
		slog.Warn("request units migrate drop old table", "err", err)
		return // 下次启动重试（此时旧表已空，重试只会再 DROP）
	}
	s.setMarker(requestUnitsMarker, "done")
	slog.Info("request units migration done",
		"requests", migrated, "elapsed", time.Since(start).Round(time.Second),
		"hint", "可执行 sqlite3 data/relay.db 'VACUUM;' 回收磁盘空间")
}

// unitRowidMarker data_units 表结构（WITHOUT ROWID → rowid）迁移标记。
const unitRowidMarker = "unit_rowid_v1"

// MigrateUnitRowid 把 data_units 从 WITHOUT ROWID 重建为普通 rowid 表。
//
// 原因：WITHOUT ROWID 表是索引型 B 树，单行本地 payload 上限约 1KB；压缩后
// 单元平均 ~2.8KB，几乎全部落到 overflow 页，实测 38,750 行 payload 109.1MB
// 却实占 170.8MB。rowid 表本地 payload 上限约 4KB，压缩行基本内联，实占
// ~124.8MB（+hash 唯一索引 1.5MB），净省 ~44MB 磁盘。
//
// 在压缩迁移之后执行（复制的是已压缩的更小行）。单事务 DDL 原子完成；
// 中途崩溃由 SQLite 回滚，重启重试。幂等：已是 rowid 表则只写 marker。
func (s *Store) MigrateUnitRowid() {
	var marker string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, unitRowidMarker).Scan(&marker)
	if marker == "done" {
		return
	}
	var ddl string
	if err := s.db.QueryRow(`SELECT COALESCE(sql,'') FROM sqlite_master
		WHERE type='table' AND name='data_units'`).Scan(&ddl); err != nil {
		return // 表不存在（异常状态）：下次启动重试
	}
	if !strings.Contains(strings.ToUpper(ddl), "WITHOUT ROWID") {
		s.setMarker(unitRowidMarker, "done")
		return
	}
	start := time.Now()
	tx, err := s.db.Begin()
	if err != nil {
		slog.Warn("data_units rowid rebuild tx", "err", err)
		return
	}
	stmts := []string{
		`DROP TABLE IF EXISTS data_units_rowid_tmp`,
		`CREATE TABLE data_units_rowid_tmp (
			hash       BLOB NOT NULL PRIMARY KEY,
			size       INTEGER NOT NULL,
			codec      INTEGER NOT NULL DEFAULT 0,
			csize      INTEGER NOT NULL DEFAULT 0,
			data       BLOB NOT NULL,
			created_at TEXT NOT NULL
		)`,
		`INSERT INTO data_units_rowid_tmp(hash,size,codec,csize,data,created_at)
			SELECT hash,size,codec,csize,data,created_at FROM data_units`,
		`DROP TABLE data_units`,
		`ALTER TABLE data_units_rowid_tmp RENAME TO data_units`,
	}
	for _, q := range stmts {
		if _, err := tx.Exec(q); err != nil {
			_ = tx.Rollback()
			slog.Warn("data_units rowid rebuild", "err", err)
			return // 事务回滚，下次启动重试
		}
	}
	if err := tx.Commit(); err != nil {
		slog.Warn("data_units rowid rebuild commit", "err", err)
		return
	}
	s.setMarker(unitRowidMarker, "done")
	slog.Info("data_units rowid rebuild done",
		"elapsed", time.Since(start).Round(time.Millisecond),
		"hint", "可执行 sqlite3 data/relay.db 'VACUUM;' 回收磁盘空间")
}

// oldManifestBatch 取下一批待迁移的请求 id（升序）。
func (s *Store) oldManifestBatch(after int64, limit int) ([]int64, error) {
	rows, err := s.db.Query(`SELECT DISTINCT request_id FROM request_units
		WHERE request_id > ? ORDER BY request_id LIMIT ?`, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

// migrateManifestRow 把一个旧请求的清单转成前缀树；无 request_logs 行的
// 孤儿清单只删不建。
func (s *Store) migrateManifestRow(tx *sql.Tx, requestID int64) error {
	var exists int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM request_logs WHERE id=?`, requestID).Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		return nil // 孤儿清单：只删
	}
	// 幂等：已建过 v2 序列则跳过建链。
	if err := tx.QueryRow(`SELECT COUNT(*) FROM request_seqs WHERE request_id=?`, requestID).Scan(&exists); err != nil {
		return err
	}
	if exists > 0 {
		return nil
	}
	rows, err := tx.Query(`SELECT ru.segment, ru.unit_hash, du.size
		FROM request_units ru JOIN data_units du ON du.hash = ru.unit_hash
		WHERE ru.request_id = ? ORDER BY ru.segment, ru.seq`, requestID)
	if err != nil {
		return err
	}
	var segs [4][]unitRef
	for rows.Next() {
		var seg int
		var hash []byte
		var size int64
		if err := rows.Scan(&seg, &hash, &size); err != nil {
			rows.Close()
			return err
		}
		if seg < segRequestBody || seg > segUpstreamResp {
			continue
		}
		segs[seg-1] = append(segs[seg-1], unitRef{hash: hash, size: size})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for i, units := range segs {
		if err := insertUnitSeq(tx, requestID, i+1, units); err != nil {
			return err
		}
	}
	return nil
}

// setMarker 写 schema_meta 标记。
func (s *Store) setMarker(key, value string) {
	_, _ = s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value)
}

func (s *Store) countUnits() (int64, error) {
	var n int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM data_units`).Scan(&n)
	return n, err
}

// StorageStats 存储去重指标：全局内容寻址（sha256 分块）+ 单元压缩 +
// 前置序列共享（前缀树），不区分令牌/用户/会话——相同文本只存一份。
// logical_bytes = 所有请求引用的未压缩字节之和；stored_bytes = data_units
// 实际占用（压缩后）。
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
// 与 server 版语义一致，仅保留 SQLite 语法。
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
