package store

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"os"
	"strings"
	"testing"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (no CGO)
)

// openUnitTestStore 直接构造 Store（不经 Open 的异步回填/迁移 goroutine，
// 保证测试确定性；迁移用例自行同步触发）。
func openUnitTestStore(t *testing.T) *Store {
	t.Helper()
	path := t.TempDir() + "/relay.db"
	if err := os.MkdirAll(t.TempDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return s
}

func randBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func countRows(t *testing.T, s *Store, table string, args ...any) int {
	t.Helper()
	var n int
	q := `SELECT COUNT(*) FROM ` + table
	if len(args) > 0 {
		q += ` WHERE request_id=?`
	}
	if err := s.db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

// TestChunkSlices CDC 分块基本性质：确定性、尺寸边界、内容偏移不变性
// （相同内容段无论出现在哪个偏移，切出的块一致——跨请求去重的前提）。
func TestChunkSlices(t *testing.T) {
	body := randBytes(t, 300*1024)
	cs := chunkSlices(body)
	if len(cs) == 0 {
		t.Fatal("no chunks")
	}
	var total int
	for i, c := range cs {
		if i < len(cs)-1 && len(c) < unitMinSize {
			t.Fatalf("non-final chunk below min: %d", len(c))
		}
		if len(c) > unitMaxSize {
			t.Fatalf("chunk exceeds max: %d", len(c))
		}
		total += len(c)
	}
	if total != len(body) {
		t.Fatalf("chunks cover %d bytes, body %d", total, len(body))
	}
	// 内容偏移不变性：取中间 100KB 平移 1KB 后重新分块，必须原样出现
	mid := body[50*1024 : 150*1024]
	shifted := append(append(randBytes(t, 1024), mid...), randBytes(t, 4096)...)
	set := map[string]bool{}
	for _, c := range cs {
		set[string(c)] = true
	}
	hits := 0
	for _, c := range chunkSlices(shifted) {
		if set[string(c)] {
			hits++
		}
	}
	if hits == 0 {
		t.Fatal("shifted mid content produced no identical chunks (CDC broken)")
	}
	// 确定性：同输入两次分块结果一致
	cs2 := chunkSlices(body)
	if len(cs) != len(cs2) {
		t.Fatal("chunking not deterministic")
	}
	for i := range cs {
		if !bytes.Equal(cs[i], cs2[i]) {
			t.Fatal("chunking not deterministic (content)")
		}
	}
}

// TestRequestUnitsDedupAndReassembly 两个请求共享大段内容：
// 各自重组后与原字节完全一致，重复单元全局只存一份。
func TestRequestUnitsDedupAndReassembly(t *testing.T) {
	s := openUnitTestStore(t)

	shared := randBytes(t, 64*1024) // 共享大段（模拟系统提示+历史消息）
	headA := randBytes(t, 3000)
	headB := randBytes(t, 5000)
	bodyA := append(append([]byte{}, headA...), shared...)
	bodyB := append(append([]byte{}, headB...), shared...)

	for i, body := range [][]byte{bodyA, bodyB} {
		l := &RequestLog{TS: now(), RequestID: "req-dedup", Entry: "anthropic",
			RequestedModel: "opus", Status: "success", RequestBody: string(body)}
		if err := s.InsertRequestLog(l); err != nil {
			t.Fatal(err)
		}
		got, err := s.GetRequestLog(l.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.RequestBody != string(body) {
			t.Fatalf("log %d: reassembly mismatch (%d vs %d bytes)", i, len(got.RequestBody), len(body))
		}
	}

	// 去重：单元表行数 == 两个 body 分块后的唯一块数
	want := map[string]bool{}
	for _, body := range [][]byte{bodyA, bodyB} {
		for _, c := range chunkSlices(body) {
			sum := sha256.Sum256(c)
			want[string(sum[:])] = true
		}
	}
	if units := countRows(t, s, "data_units"); units != len(want) {
		t.Fatalf("data_units=%d, want unique chunks %d (dedup broken)", units, len(want))
	}
	// 序列指针：每个请求每段一行（只有 segment 1 有内容）
	if seqs := countRows(t, s, "request_seqs", 1); seqs != 1 {
		t.Fatalf("request_seqs rows=%d, want 1", seqs)
	}
	var nchunks int
	if err := s.db.QueryRow(`SELECT nchunks FROM request_seqs WHERE request_id=? AND segment=1`, 1).Scan(&nchunks); err != nil {
		t.Fatal(err)
	}
	if nchunks != len(chunkSlices(bodyA)) {
		t.Fatalf("nchunks=%d, want %d", nchunks, len(chunkSlices(bodyA)))
	}
}

// TestSeqPrefixSharing 追加型请求（body2 = body1 + 新内容）：前缀链共享，
// 只为新增 chunk 建节点（前置序列只存一份）。
func TestSeqPrefixSharing(t *testing.T) {
	s := openUnitTestStore(t)
	// 高重复文本 → CDC 会产生多个块；body2 在 body1 之后追加。
	base := []byte(strings.Repeat(`{"role":"user","content":"turn message"},`, 8000))
	body2 := append(append([]byte{}, base...), []byte(strings.Repeat(`{"role":"assistant","content":"answer"},`, 4000))...)
	cs1 := chunkSlices(base)
	cs2 := chunkSlices(body2)
	if len(cs1) < 2 || len(cs2) <= len(cs1) {
		t.Fatalf("test body chunking unexpected: cs1=%d cs2=%d", len(cs1), len(cs2))
	}

	l1 := &RequestLog{TS: now(), RequestID: "req-p1", Entry: "anthropic", RequestedModel: "m", Status: "success", RequestBody: string(base)}
	if err := s.InsertRequestLog(l1); err != nil {
		t.Fatal(err)
	}
	n1 := countRows(t, s, "seq_nodes")

	l2 := &RequestLog{TS: now(), RequestID: "req-p2", Entry: "anthropic", RequestedModel: "m", Status: "success", RequestBody: string(body2)}
	if err := s.InsertRequestLog(l2); err != nil {
		t.Fatal(err)
	}
	n2 := countRows(t, s, "seq_nodes")

	// chunkSlices(body1+suffix) 的前 len(cs1)-1 个块与 cs1 完全相同
	// （最后一个块可能并入追加内容而改变），故新增节点数应为：
	//   len(cs2) - (len(cs1) - 1)
	wantNew := len(cs2) - (len(cs1) - 1)
	if got := n2 - n1; got != wantNew {
		t.Fatalf("prefix tree added %d nodes, want %d (prefix not shared)", got, wantNew)
	}
	// 内容仍逐字节还原
	for _, l := range []*RequestLog{l1, l2} {
		got, err := s.GetRequestLog(l.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.RequestBody != l.RequestBody {
			t.Fatal("reassembly mismatch after prefix sharing")
		}
	}
}

// TestGetRequestLogLegacyFallback 存量行（body 内联、无序列指针）读取回退。
func TestGetRequestLogLegacyFallback(t *testing.T) {
	s := openUnitTestStore(t)
	_, err := s.db.Exec(`INSERT INTO request_logs
		(ts,request_id,entry,requested_model,status,request_body,response_body)
		VALUES('2026-01-01T00:00:00Z','req-legacy','openai','m','success','legacy-req','legacy-resp')`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.GetRequestLog(1)
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestBody != "legacy-req" || got.ResponseBody != "legacy-resp" {
		t.Fatalf("legacy fallback broken: %q %q", got.RequestBody, got.ResponseBody)
	}
}

// TestClearRequestLogsWipesUnits 清空请求日志 → 序列指针/节点/单元一并清空。
func TestClearRequestLogsWipesUnits(t *testing.T) {
	s := openUnitTestStore(t)
	l := &RequestLog{TS: now(), RequestID: "req-x", Entry: "openai",
		RequestedModel: "m", Status: "success", RequestBody: string(randBytes(t, 10*1024))}
	if err := s.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
	if err := s.ClearRequestLogs(); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"request_logs", "request_seqs", "seq_nodes", "data_units"} {
		if n := countRows(t, s, table); n != 0 {
			t.Fatalf("%s not empty after clear: %d rows", table, n)
		}
	}
}

// TestPurgeOldLogsReclaimsUnits 按期清理：过期请求的前缀树独占节点与单元被
// 回收，共享前缀与存活请求内容不受影响。
func TestPurgeOldLogsReclaimsUnits(t *testing.T) {
	s := openUnitTestStore(t)
	// body-old 与 body-new 共享同一前缀，各自的尾部互不相同。
	prefix := strings.Repeat("prefix-shared-content-", 9000) // 强制多块
	oldBody := prefix + strings.Repeat("old-tail-", 12000)
	newBody := prefix + strings.Repeat("new-tail-", 12000)
	old := &RequestLog{TS: "2020-01-01T00:00:00Z", RequestID: "req-old", Entry: "openai",
		RequestedModel: "m", Status: "success", RequestBody: oldBody}
	fresh := &RequestLog{TS: now(), RequestID: "req-new", Entry: "openai",
		RequestedModel: "m", Status: "success", RequestBody: newBody}
	for _, l := range []*RequestLog{old, fresh} {
		if err := s.InsertRequestLog(l); err != nil {
			t.Fatal(err)
		}
	}
	nodesBefore := countRows(t, s, "seq_nodes")

	n, err := s.PurgeOldLogs(30)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("purged %d rows, want 1", n)
	}
	if left := countRows(t, s, "seq_nodes"); left >= nodesBefore {
		t.Fatalf("seq_nodes not reclaimed: %d -> %d", nodesBefore, left)
	}
	// 无孤儿节点/单元
	var orphanNodes, orphanUnits int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM seq_nodes n
		WHERE NOT EXISTS (SELECT 1 FROM request_seqs rs WHERE rs.head_id=n.id)
		  AND NOT EXISTS (SELECT 1 FROM seq_nodes c WHERE c.parent_id=n.id)`).Scan(&orphanNodes); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM data_units du WHERE NOT EXISTS
		(SELECT 1 FROM seq_nodes n WHERE n.unit_hash=du.hash)`).Scan(&orphanUnits); err != nil {
		t.Fatal(err)
	}
	if orphanNodes != 0 || orphanUnits != 0 {
		t.Fatalf("orphans after purge: nodes=%d units=%d", orphanNodes, orphanUnits)
	}
	got, err := s.GetRequestLog(fresh.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestBody != fresh.RequestBody {
		t.Fatal("survivor reassembly broken after purge")
	}
}

// TestListRequestLogsDateFilter 按天筛选：只返回当天记录，非法日期报错。
func TestListRequestLogsDateFilter(t *testing.T) {
	s := openUnitTestStore(t)
	for _, ts := range []string{"2026-01-01T00:00:00Z", now(), "2020-12-31T23:59:59Z"} {
		l := &RequestLog{TS: ts, RequestID: "req-d", Entry: "openai", RequestedModel: "m", Status: "success"}
		if err := s.InsertRequestLog(l); err != nil {
			t.Fatal(err)
		}
	}
	// 非法日期 → 报错
	if _, err := s.ListRequestLogs(10, RequestLogFilter{Date: "2026/01/01"}, 0); err == nil {
		t.Fatal("invalid date must error")
	}
	// 当天（now() 是 UTC RFC3339）→ 只 1 条
	day := now()[:10]
	logs, err := s.ListRequestLogs(10, RequestLogFilter{Date: day}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || logs[0].TS[:10] != day {
		t.Fatalf("date=%s got %d logs, want 1", day, len(logs))
	}
	// 2020-12-31 → 1 条
	logs, err = s.ListRequestLogs(10, RequestLogFilter{Date: "2020-12-31"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || logs[0].TS[:10] != "2020-12-31" {
		t.Fatalf("2020-12-31 got %d logs", len(logs))
	}
	// 空 = 不限 → 全部 3 条
	if logs, err = s.ListRequestLogs(10, RequestLogFilter{}, 0); err != nil || len(logs) != 3 {
		t.Fatalf("no filter: %d logs err=%v", len(logs), err)
	}
}

// TestMigrateRequestBodies 存量迁移：legacy 行切块入单元、清空原列、
// 读取重组一致；重复执行幂等（done 标记）。
func TestMigrateRequestBodies(t *testing.T) {
	s := openUnitTestStore(t)
	body := string(randBytes(t, 50*1024))
	_, err := s.db.Exec(`INSERT INTO request_logs
		(ts,request_id,entry,requested_model,status,request_body,upstream_request_body)
		VALUES('2026-01-01T00:00:00Z','req-mig','anthropic','m','success',?,?)`, body, body)
	if err != nil {
		t.Fatal(err)
	}
	// 重置标记并同步执行迁移
	_, _ = s.db.Exec(`UPDATE schema_meta SET value='0' WHERE key='body_units_v1'`)
	s.MigrateRequestBodies()

	got, err := s.GetRequestLog(1)
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestBody != body || got.UpstreamRequestBody != body {
		t.Fatal("migration reassembly mismatch")
	}
	var inline string
	if err := s.db.QueryRow(`SELECT request_body FROM request_logs WHERE id=1`).Scan(&inline); err != nil {
		t.Fatal(err)
	}
	if inline != "" {
		t.Fatalf("legacy column not cleared: %d bytes left", len(inline))
	}
	// 幂等：再跑一次无副作用（标记 done 直接返回）
	s.MigrateRequestBodies()
	// 去重生效：request_body 与 upstream_request_body 内容相同 → 单元只存一份
	want := len(chunkSlices([]byte(body)))
	if units := countRows(t, s, "data_units"); units != want {
		t.Fatalf("data_units=%d, want %d (segments identical must share units)", units, want)
	}
}

// TestMigrateRequestUnits 存量清单迁移：旧 request_units 清单 → 前缀树，
// 字节级还原一致；旧表迁移后被删除；重复执行幂等。
func TestMigrateRequestUnits(t *testing.T) {
	s := openUnitTestStore(t)
	// 构造旧结构：手工建 request_units 表（模拟 v1 库）。
	if _, err := s.db.Exec(`CREATE TABLE request_units (
		request_id INTEGER NOT NULL, segment INTEGER NOT NULL, seq INTEGER NOT NULL,
		unit_hash BLOB NOT NULL, size INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (request_id, segment, seq)) WITHOUT ROWID`); err != nil {
		t.Fatal(err)
	}
	body1 := strings.Repeat(`{"role":"user","content":"legacy message"},`, 6000)
	body2 := body1 + strings.Repeat(`{"role":"assistant","content":"legacy answer"},`, 4000)
	bodies := [][2]string{{body1, ""}, {body2, ""}}
	for i, b := range bodies {
		id := int64(i + 1)
		_, err := s.db.Exec(`INSERT INTO request_logs
			(id,ts,request_id,entry,requested_model,status) VALUES(?,?,?,?,?,?)`,
			id, "2026-01-01T00:00:00Z", "req-old", "anthropic", "m", "success")
		if err != nil {
			t.Fatal(err)
		}
		for seg, body := range [][2]string{b} {
			for seq, c := range chunkSlices([]byte(body[0])) {
				sum := sha256.Sum256(c)
				if _, err := s.db.Exec(`INSERT INTO data_units(hash,size,data,created_at)
					VALUES(?,?,?,?) ON CONFLICT(hash) DO NOTHING`, sum[:], len(c), c, now()); err != nil {
					t.Fatal(err)
				}
				if _, err := s.db.Exec(`INSERT INTO request_units(request_id,segment,seq,unit_hash,size)
					VALUES(?,?,?,?,?)`, id, seg+1, seq, sum[:], len(c)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	oldRefs := countRows(t, s, "request_units")

	s.MigrateRequestUnits()

	// 旧表已删除，标记 done
	var hasOld int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='request_units'`).Scan(&hasOld); err != nil {
		t.Fatal(err)
	}
	if hasOld != 0 {
		t.Fatal("old request_units table not dropped after migration")
	}
	var marker string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, requestUnitsMarker).Scan(&marker)
	if marker != "done" {
		t.Fatalf("migration marker=%q, want done", marker)
	}
	if nodes := countRows(t, s, "seq_nodes"); nodes >= oldRefs {
		t.Fatalf("prefix tree not shared: %d nodes vs %d old refs", nodes, oldRefs)
	}
	// 字节级还原
	for i, b := range bodies {
		got, err := s.GetRequestLog(int64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		if got.RequestBody != b[0] {
			t.Fatalf("request %d reassembly mismatch after manifest migration", i+1)
		}
	}
	// 幂等：再跑一次无副作用
	s.MigrateRequestUnits()
}

// TestMigrateUnitRowid data_units WITHOUT ROWID → rowid 表重建：数据/内容
// 不变，表结构变为 rowid（压缩单元不再落 overflow 页），迁移幂等。
func TestMigrateUnitRowid(t *testing.T) {
	s := openUnitTestStore(t)
	body := strings.Repeat(`{"role":"user","content":"rowid rebuild content"},`, 6000)
	l := &RequestLog{TS: now(), RequestID: "req-rowid", Entry: "anthropic",
		RequestedModel: "m", Status: "success", RequestBody: body}
	if err := s.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
	var rawBefore, storedBefore int64
	_ = s.db.QueryRow(`SELECT COALESCE(SUM(size),0), COALESCE(SUM(csize),0) FROM data_units`).Scan(&rawBefore, &storedBefore)

	// 模拟旧库：重建为 WITHOUT ROWID 表（保留 codec/csize/data 原样）。
	for _, q := range []string{
		`CREATE TABLE du_old (
			hash BLOB PRIMARY KEY, size INTEGER NOT NULL,
			codec INTEGER NOT NULL DEFAULT 0, csize INTEGER NOT NULL DEFAULT 0,
			data BLOB NOT NULL, created_at TEXT NOT NULL) WITHOUT ROWID`,
		`INSERT INTO du_old(hash,size,codec,csize,data,created_at)
			SELECT hash,size,codec,csize,data,created_at FROM data_units`,
		`DROP TABLE data_units`,
		`ALTER TABLE du_old RENAME TO data_units`,
		`DELETE FROM schema_meta WHERE key='unit_rowid_v1'`,
	} {
		if _, err := s.db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	s.MigrateUnitRowid()

	var ddl string
	if err := s.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='data_units'`).Scan(&ddl); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToUpper(ddl), "WITHOUT ROWID") {
		t.Fatal("data_units still WITHOUT ROWID after rebuild")
	}
	// 数据量一致 + 内容逐字节还原
	var rawAfter, storedAfter int64
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(size),0), COALESCE(SUM(csize),0) FROM data_units`).Scan(&rawAfter, &storedAfter); err != nil {
		t.Fatal(err)
	}
	if rawAfter != rawBefore || storedAfter != storedBefore {
		t.Fatalf("unit bytes changed: raw %d->%d stored %d->%d", rawBefore, rawAfter, storedBefore, storedAfter)
	}
	got, err := s.GetRequestLog(l.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestBody != body {
		t.Fatal("content mismatch after rowid rebuild")
	}
	// 重建后仍可正常写入（ON CONFLICT(hash) 依赖唯一索引）
	l2 := &RequestLog{TS: now(), RequestID: "req-rowid2", Entry: "anthropic",
		RequestedModel: "m", Status: "success", RequestBody: body + "-more"}
	if err := s.InsertRequestLog(l2); err != nil {
		t.Fatalf("insert after rebuild: %v", err)
	}
	// 幂等：再跑一次无副作用
	s.MigrateUnitRowid()
}

// TestUnitCompressionRoundtrip 单元按 zstd 压缩落盘（codec=1），读取透明
// 解压后逐字节一致，且实际存储小于原始字节。
func TestUnitCompressionRoundtrip(t *testing.T) {
	s := openUnitTestStore(t)
	body := strings.Repeat(`{"role":"user","content":"compressible repeated json text"},`, 12000)
	l := &RequestLog{TS: now(), RequestID: "req-comp", Entry: "anthropic",
		RequestedModel: "m", Status: "success", RequestBody: body}
	if err := s.InsertRequestLog(l); err != nil {
		t.Fatal(err)
	}
	var zstdUnits int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM data_units WHERE codec=1`).Scan(&zstdUnits); err != nil {
		t.Fatal(err)
	}
	if zstdUnits == 0 {
		t.Fatal("no zstd-compressed units (compression path not exercised)")
	}
	var raw, stored int64
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(size),0), COALESCE(SUM(csize),0) FROM data_units`).Scan(&raw, &stored); err != nil {
		t.Fatal(err)
	}
	if stored >= raw {
		t.Fatalf("stored=%d not smaller than raw=%d", stored, raw)
	}
	got, err := s.GetRequestLog(l.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestBody != body {
		t.Fatal("compressed unit roundtrip mismatch")
	}
}

// TestStorageStats 统计口径：唯一单元 / 引用次数 / 逻辑体积 / 实际存储。
func TestStorageStats(t *testing.T) {
	s := openUnitTestStore(t)
	body1 := strings.Repeat(`{"text":"first request body"},`, 4000)
	body2 := body1 + strings.Repeat(`{"text":"second appended body"},`, 2000)
	for i, body := range []string{body1, body2} {
		l := &RequestLog{TS: now(), RequestID: "req-stats", Entry: "anthropic",
			RequestedModel: "m", Status: "success", RequestBody: body}
		if err := s.InsertRequestLog(l); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	st, err := s.StorageStats()
	if err != nil {
		t.Fatal(err)
	}
	if st.RequestLogs != 2 {
		t.Fatalf("request_logs=%d, want 2", st.RequestLogs)
	}
	if st.UniqueUnits == 0 || st.ManifestRefs == 0 || st.LogicalBytes == 0 || st.StoredBytes == 0 {
		t.Fatalf("empty stats: %+v", st)
	}
	wantLogical := int64(len(body1) + len(body2))
	if st.LogicalBytes != wantLogical {
		t.Fatalf("logical_bytes=%d, want %d", st.LogicalBytes, wantLogical)
	}
	if st.ManifestRefs != int64(len(chunkSlices([]byte(body1)))+len(chunkSlices([]byte(body2)))) {
		t.Fatalf("manifest_refs=%d, want %d", st.ManifestRefs,
			len(chunkSlices([]byte(body1)))+len(chunkSlices([]byte(body2))))
	}
	if st.StoredBytes > st.LogicalBytes {
		t.Fatalf("stored=%d > logical=%d", st.StoredBytes, st.LogicalBytes)
	}
	if st.DedupRatio <= 1 {
		t.Fatalf("dedup_ratio=%f, want >1", st.DedupRatio)
	}
}

// TestUnitsDedupAcrossTokens：数据单元去重是全局内容寻址——不同令牌写入
// 完全相同的文本只存一份（不区分用户/令牌/会话），序列各自指向同一批节点。
func TestUnitsDedupAcrossTokens(t *testing.T) {
	st := openTestStore(t)
	body := `{"model":"m","messages":[{"role":"user","content":"` +
		strings.Repeat("跨令牌相同文本只存一份-", 300) + `"}]}`
	resp := `{"id":"x","choices":[{"message":{"content":"same answer"}}]}`

	ids := []int64{}
	for _, token := range []struct {
		id   int64
		name string
	}{{16, "tok-a"}, {136, "tok-b"}} {
		l := &RequestLog{
			TS: "2026-10-29T01:00:00Z", RequestID: "req-" + token.name,
			TokenID: token.id, TokenName: token.name,
			Entry: "openai", RequestedModel: "m", Status: "success", HTTPStatus: 200,
			RequestBody: body, ResponseBody: resp,
			UpstreamRequestBody: body, UpstreamResponseBody: resp,
		}
		if err := st.InsertRequestLog(l); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, l.ID)
	}

	// 两请求各段序列头必须完全相同（相同内容 → 相同前缀链）。
	heads := make([][4]int64, len(ids))
	for i, id := range ids {
		rows, err := st.db.Query(`SELECT segment, head_id FROM request_seqs WHERE request_id=?`, id)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var seg int
			var head int64
			if err := rows.Scan(&seg, &head); err != nil {
				t.Fatal(err)
			}
			heads[i][seg-1] = head
		}
		rows.Close()
	}
	if heads[0] != heads[1] {
		t.Fatalf("identical content must share sequence chain: %v vs %v", heads[0], heads[1])
	}
	// 单元总数：请求体 + 响应体两段不同文本（请求/上行相同 → 复用）
	wantUnits := len(chunkSlices([]byte(body))) + len(chunkSlices([]byte(resp)))
	var units int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM data_units`).Scan(&units); err != nil {
		t.Fatal(err)
	}
	if units != wantUnits {
		t.Fatalf("data_units=%d, want %d", units, wantUnits)
	}
	// 引用次数 > 唯一单元数（两请求共享）
	var refs int
	if err := st.db.QueryRow(`SELECT COALESCE(SUM(nchunks),0) FROM request_seqs`).Scan(&refs); err != nil {
		t.Fatal(err)
	}
	if refs <= units {
		t.Fatalf("manifest refs (%d) should exceed unique units (%d) due to dedup", refs, units)
	}
	// 内容还原逐字节一致（两个请求都可读取）
	for _, id := range ids {
		got, err := st.GetRequestLog(id)
		if err != nil {
			t.Fatal(err)
		}
		if got.RequestBody != body || got.ResponseBody != resp {
			t.Fatalf("reassembled content mismatch for request %d", id)
		}
	}
}
