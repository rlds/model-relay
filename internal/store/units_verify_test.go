package store

// 独立验证（v2 存储改造）。本文件只做「外部证据」断言，默认全部 t.Skip，
// 由验证者显式通过环境变量启用，不影响常规 `go test ./...`：
//
//	MR_VERIFY_DB=/tmp/mr-verify/new/data/relay.db \
//	MR_VERIFY_HASHES=/tmp/mr-verify/baseline-hashes.tsv \
//	go test ./internal/store -run 'TestVerify' -v
//
// - TestVerifyBaselineEquivalence：迁移后副本的 4 段内容与迁移前旧结构
//   导出的 SHA256+len 逐条全等（核心功能不变）。
// - TestVerifyMigratedStructure：v2 表结构/账目/引用完整性/索引断言。
// - TestVerifyGCNoOrphans：在一次性副本上跑 PurgeOldLogs / ClearRequestLogs，
//   断言不残留孤儿节点/单元（MR_VERIFY_GC_DB）。
//
// 基线数据由 /tmp/mr-verify/export_baseline.py 从生产库只读快照
// （request_units JOIN data_units，按 request_id,segment,seq 拼接）导出。

import (
	"bufio"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// verifyBaseline 读取基线 TSV：request_id \t segment \t sha256 \t len。
type verifyBaseline struct {
	hashes map[[2]int64][2]string // key{request_id,segment} -> {sha256,lenString}
	lens   map[[2]int64]int64
	reqs   map[int64]struct{}
	total  int64
}

func loadVerifyBaseline(t *testing.T, path string) *verifyBaseline {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open baseline hashes: %v", err)
	}
	defer f.Close()
	b := &verifyBaseline{
		hashes: make(map[[2]int64][2]string),
		lens:   make(map[[2]int64]int64),
		reqs:   make(map[int64]struct{}),
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	for sc.Scan() {
		line := sc.Text()
		if first {
			first = false
			if strings.HasPrefix(line, "request_id\t") {
				continue
			}
		}
		p := strings.Split(line, "\t")
		if len(p) != 4 {
			t.Fatalf("bad baseline line %q", line)
		}
		id, _ := strconv.ParseInt(p[0], 10, 64)
		seg, _ := strconv.ParseInt(p[1], 10, 64)
		n, _ := strconv.ParseInt(p[3], 10, 64)
		k := [2]int64{id, seg}
		b.hashes[k] = [2]string{p[2], p[3]}
		b.lens[k] = n
		b.reqs[id] = struct{}{}
		b.total += n
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan baseline: %v", err)
	}
	if len(b.hashes) == 0 {
		t.Fatalf("empty baseline")
	}
	return b
}

// waitStoreReady 等待异步存量迁移完成（marker done）且行数稳定。
func waitStoreReady(t *testing.T, s *Store, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var reqDone, unitDone, rowidDone int
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM schema_meta WHERE key='seq_nodes_v1' AND value='done'`).Scan(&reqDone)
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM schema_meta WHERE key='unit_zstd_v1' AND value='done'`).Scan(&unitDone)
		_ = s.db.QueryRow(`SELECT COUNT(*) FROM schema_meta WHERE key='unit_rowid_v1' AND value='done'`).Scan(&rowidDone)
		if reqDone == 1 && unitDone == 1 && rowidDone == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("migrations not done after %v (seq_nodes_v1=%d unit_zstd_v1=%d unit_rowid_v1=%d)",
				timeout, reqDone, unitDone, rowidDone)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func openVerifyStore(t *testing.T) *Store {
	t.Helper()
	dbPath := os.Getenv("MR_VERIFY_DB")
	if dbPath == "" {
		t.Skip("MR_VERIFY_DB not set: independent verification is opt-in")
	}
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	waitStoreReady(t, st, 5*time.Minute)
	return st
}

// TestVerifyBaselineEquivalence 全量请求 × 4 段：新读取路径重组结果与基线
// 逐字节一致（SHA256+长度），一条不许差。
func TestVerifyBaselineEquivalence(t *testing.T) {
	st := openVerifyStore(t)
	hashesPath := os.Getenv("MR_VERIFY_HASHES")
	if hashesPath == "" {
		hashesPath = "/tmp/mr-verify/baseline-hashes.tsv"
	}
	base := loadVerifyBaseline(t, hashesPath)

	rows, err := st.db.Query(`SELECT id FROM request_logs ORDER BY id`)
	if err != nil {
		t.Fatalf("query request ids: %v", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate ids: %v", err)
	}
	rows.Close()

	if len(ids) != len(base.reqs) {
		t.Fatalf("request count: db=%d baseline=%d", len(ids), len(base.reqs))
	}
	if len(base.hashes) != 4*len(base.reqs) {
		t.Fatalf("baseline rows=%d want 4*%d", len(base.hashes), len(base.reqs))
	}

	start := time.Now()
	var checked int
	var gotBytes int64
	var mismatches []string
	segNames := [4]string{"request_body", "response_body", "upstream_request_body", "upstream_response_body"}
	for i, id := range ids {
		lg, err := st.GetRequestLog(id)
		if err != nil {
			t.Fatalf("GetRequestLog(%d): %v", id, err)
		}
		bodies := [4]string{lg.RequestBody, lg.ResponseBody, lg.UpstreamRequestBody, lg.UpstreamResponseBody}
		for seg := 0; seg < 4; seg++ {
			sum := sha256.Sum256([]byte(bodies[seg]))
			gotHash := hex.EncodeToString(sum[:])
			gotLen := int64(len(bodies[seg]))
			gotBytes += gotLen
			want, ok := base.hashes[[2]int64{id, int64(seg + 1)}]
			if !ok {
				mismatches = append(mismatches, "missing baseline row "+strconv.FormatInt(id, 10)+"/"+strconv.Itoa(seg+1))
				continue
			}
			checked++
			if gotHash != want[0] || strconv.FormatInt(gotLen, 10) != want[1] {
				mismatches = append(mismatches,
					"request_id="+strconv.FormatInt(id, 10)+" segment="+strconv.Itoa(seg+1)+
						" field="+segNames[seg]+" want_sha="+want[0]+" want_len="+want[1]+
						" got_sha="+gotHash+" got_len="+strconv.FormatInt(gotLen, 10))
				if len(mismatches) >= 20 {
					t.Fatalf("too many mismatches; first 20:\n%s", strings.Join(mismatches, "\n"))
				}
			}
		}
		if (i+1)%1000 == 0 {
			t.Logf("checked %d/%d requests, logical_bytes=%d, elapsed=%v", i+1, len(ids), gotBytes, time.Since(start).Round(time.Second))
		}
	}
	if len(mismatches) > 0 {
		t.Fatalf("%d mismatches:\n%s", len(mismatches), strings.Join(mismatches, "\n"))
	}
	if checked != len(base.hashes) {
		t.Fatalf("checked=%d want=%d", checked, len(base.hashes))
	}
	if gotBytes != base.total {
		t.Fatalf("logical bytes: got=%d want=%d", gotBytes, base.total)
	}
	t.Logf("PASS: %d requests x 4 segments byte-identical, logical_bytes=%d, elapsed=%v",
		len(ids), gotBytes, time.Since(start).Round(time.Second))
}

// TestVerifyMigratedStructure 结构/账目/引用完整性断言（v2 schema）。
func TestVerifyMigratedStructure(t *testing.T) {
	st := openVerifyStore(t)
	hashesPath := os.Getenv("MR_VERIFY_HASHES")
	if hashesPath == "" {
		hashesPath = "/tmp/mr-verify/baseline-hashes.tsv"
	}
	// 期望值：基线 manifest 引用数 = 旧 request_units 行数（可由 env 覆盖）。
	wantRefs := int64(977305)
	if v := os.Getenv("MR_VERIFY_EXPECT_REFS"); v != "" {
		wantRefs, _ = strconv.ParseInt(v, 10, 64)
	}
	base := loadVerifyBaseline(t, hashesPath)
	wantLogical := base.total
	wantNonEmptySegs := int64(0)
	for _, n := range base.lens {
		if n > 0 {
			wantNonEmptySegs++
		}
	}

	var tbl int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='request_units'`).Scan(&tbl); err != nil {
		t.Fatal(err)
	}
	if tbl != 0 {
		t.Errorf("request_units NOT dropped")
	}
	var idx int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_request_units_hash'`).Scan(&idx); err != nil {
		t.Fatal(err)
	}
	if idx != 0 {
		t.Errorf("legacy index idx_request_units_hash still present")
	}
	for _, name := range []string{"idx_seq_nodes_hash", "idx_request_seqs_head"} {
		var n int
		_ = st.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?`, name).Scan(&n)
		if n != 1 {
			t.Errorf("missing index %s", name)
		}
	}

	var logs, seqs, nodes, refs, logical int64
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM request_logs`).Scan(&logs); err != nil {
		t.Fatal(err)
	}
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM request_seqs`).Scan(&seqs); err != nil {
		t.Fatal(err)
	}
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM seq_nodes`).Scan(&nodes); err != nil {
		t.Fatal(err)
	}
	if err := st.db.QueryRow(`SELECT COALESCE(SUM(nchunks),0) FROM request_seqs`).Scan(&refs); err != nil {
		t.Fatal(err)
	}
	if err := st.db.QueryRow(`SELECT COALESCE(SUM(n.bytes),0) FROM request_seqs rs JOIN seq_nodes n ON n.id=rs.head_id`).Scan(&logical); err != nil {
		t.Fatal(err)
	}
	t.Logf("request_logs=%d request_seqs=%d seq_nodes=%d refs=%d logical_bytes=%d", logs, seqs, nodes, refs, logical)
	if logs != int64(len(base.reqs)) {
		t.Errorf("request_logs=%d want %d", logs, len(base.reqs))
	}
	if seqs != wantNonEmptySegs {
		t.Errorf("request_seqs=%d want non-empty segments %d", seqs, wantNonEmptySegs)
	}
	if refs != wantRefs {
		t.Errorf("manifest refs SUM(nchunks)=%d want %d", refs, wantRefs)
	}
	if logical != wantLogical {
		t.Errorf("logical_bytes(seq_nodes.bytes)=%d want %d", logical, wantLogical)
	}
	if nodes <= 0 {
		t.Fatalf("seq_nodes empty")
	}
	reuse := 1 - float64(nodes)/float64(refs)
	if reuse < 0.90 {
		t.Errorf("seq node reuse %.2f%% < 90%% (nodes=%d refs=%d)", reuse*100, nodes, refs)
	}
	t.Logf("seq_nodes reuse=%.2f%%", reuse*100)

	// data_units：码率/压缩账目。
	var units, zstd, raw, sumSize, sumCsize, emptyCsize int64
	if err := st.db.QueryRow(`SELECT COUNT(*), COALESCE(SUM(codec=1),0), COALESCE(SUM(codec=0),0),
		COALESCE(SUM(size),0), COALESCE(SUM(csize),0), COALESCE(SUM(codec=0 AND csize<=0),0) FROM data_units`).
		Scan(&units, &zstd, &raw, &sumSize, &sumCsize, &emptyCsize); err != nil {
		t.Fatal(err)
	}
	t.Logf("data_units=%d codec=zstd:%d raw:%d size=%d csize=%d (%.1f MiB) ratio=%.2fx",
		units, zstd, raw, sumSize, sumCsize, float64(sumCsize)/1048576.0, float64(sumSize)/float64(verifyMax64(sumCsize, 1)))
	if sumSize != 1059231855 {
		t.Errorf("SUM(data_units.size)=%d, want baseline 1059231855", sumSize)
	}
	if zstd*100 < units*95 {
		t.Errorf("zstd units %d/%d < 95%%", zstd, units)
	}
	if sumCsize <= 0 || sumCsize >= sumSize/5 {
		t.Errorf("compressed size %d unreasonable (raw %d)", sumCsize, sumSize)
	}
	if emptyCsize != 0 {
		t.Errorf("%d units have codec=0 and csize<=0", emptyCsize)
	}

	// data_units 必须是普通 rowid 表（压缩 blob 不再落 overflow 页，节省空间）。
	var ddl string
	if err := st.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='data_units'`).Scan(&ddl); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToUpper(ddl), "WITHOUT ROWID") {
		t.Errorf("data_units still WITHOUT ROWID: %s", ddl)
	}
	var wr int
	if err := st.db.QueryRow(`SELECT COALESCE((SELECT wr FROM pragma_table_list WHERE name='data_units'),-1)`).Scan(&wr); err == nil {
		if wr != 0 {
			t.Errorf("pragma_table_list(data_units).wr=%d want 0 (rowid table)", wr)
		}
	} else {
		t.Logf("pragma_table_list unavailable: %v", err)
	}
	// data_units 实际占用页（rowid 表应 ≈ csize+少量索引开销；WITHOUT ROWID 会明显偏大）。
	var duPages int64
	if err := st.db.QueryRow(`SELECT COALESCE(SUM(pgsize),0) FROM dbstat WHERE name='data_units'`).Scan(&duPages); err == nil {
		t.Logf("data_units dbstat pages=%d (%.1f MiB), csize_sum=%.1f MiB", duPages, float64(duPages)/1048576.0, float64(sumCsize)/1048576.0)
		if duPages > 140*1024*1024 {
			t.Errorf("data_units page footprint %.1f MiB > 140 MiB (rowid rebuild ineffective?)", float64(duPages)/1048576.0)
		}
	} else {
		t.Logf("dbstat unavailable in driver: %v", err) // sqlite3 CLI 侧另测
	}

	// 引用完整性：无孤儿单元、无坏 head、无坏 parent、无 0 head。
	checks := []struct {
		name string
		q    string
	}{
		{"orphan data_units (no seq_node references)", `SELECT COUNT(*) FROM data_units du WHERE NOT EXISTS (SELECT 1 FROM seq_nodes n WHERE n.unit_hash=du.hash)`},
		{"request_seqs head missing in seq_nodes", `SELECT COUNT(*) FROM request_seqs rs WHERE NOT EXISTS (SELECT 1 FROM seq_nodes n WHERE n.id=rs.head_id)`},
		{"seq_nodes unit_hash missing in data_units", `SELECT COUNT(*) FROM seq_nodes n WHERE NOT EXISTS (SELECT 1 FROM data_units du WHERE du.hash=n.unit_hash)`},
		{"seq_nodes parent missing", `SELECT COUNT(*) FROM seq_nodes n WHERE n.parent_id<>0 AND NOT EXISTS (SELECT 1 FROM seq_nodes p WHERE p.id=n.parent_id)`},
		{"request_seqs head_id<=0", `SELECT COUNT(*) FROM request_seqs WHERE head_id<=0`},
		{"seq_nodes cycles/self-parent", `SELECT COUNT(*) FROM seq_nodes WHERE id=parent_id`},
	}
	for _, c := range checks {
		var n int64
		if err := st.db.QueryRow(c.q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if n != 0 {
			t.Errorf("%s: %d", c.name, n)
		}
	}

	// 每段 head 链长度必须等于 nchunks，且 bytes 单调等于累计未压缩字节。
	var badDepth int64
	err := st.db.QueryRow(`WITH RECURSIVE c(start_head,cur,depth) AS (
			SELECT head_id, head_id, 1 FROM request_seqs
			UNION ALL
			SELECT c.start_head, n.parent_id, c.depth+1
			FROM c JOIN seq_nodes n ON n.id=c.cur WHERE n.parent_id<>0)
		SELECT COUNT(*) FROM (SELECT start_head, MAX(depth) d FROM c GROUP BY start_head) x
		JOIN request_seqs rs ON rs.head_id=x.start_head WHERE x.d<>rs.nchunks`).Scan(&badDepth)
	if err != nil {
		t.Fatalf("depth check: %v", err)
	}
	if badDepth != 0 {
		t.Errorf("%d request_seqs rows have head chain depth != nchunks", badDepth)
	}

	// 存储统计 API 账目语义。
	stats, err := st.StorageStats()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("StorageStats: unique=%d stored=%d refs=%d logical=%d dedup=%.2f saved=%.2f%% logs=%d",
		stats.UniqueUnits, stats.StoredBytes, stats.ManifestRefs, stats.LogicalBytes,
		stats.DedupRatio, stats.SavedPercent, stats.RequestLogs)
	if stats.UniqueUnits != units || stats.ManifestRefs != refs || stats.LogicalBytes != logical || stats.RequestLogs != logs {
		t.Errorf("StorageStats mismatch with SQL: %+v", stats)
	}
	if stats.StoredBytes != sumCsize {
		t.Errorf("stored_bytes=%d want SUM(csize)=%d", stats.StoredBytes, sumCsize)
	}
}

func verifyMax64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// TestVerifyGCNoOrphans 一次性副本上验证回收：PurgeOldLogs 删除过期日志后
// 无孤儿节点/单元，未过期内容仍可字节级回读；ClearRequestLogs 四表归零。
// 会破坏数据，必须指向可丢弃副本（MR_VERIFY_GC_DB）。
func TestVerifyGCNoOrphans(t *testing.T) {
	dbPath := os.Getenv("MR_VERIFY_GC_DB")
	if dbPath == "" {
		t.Skip("MR_VERIFY_GC_DB not set: GC verification is opt-in and destructive")
	}
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	waitStoreReady(t, st, 5*time.Minute)

	count := func(q string) int64 {
		var n int64
		if err := st.db.QueryRow(q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	before := [4]int64{
		count(`SELECT COUNT(*) FROM request_logs`),
		count(`SELECT COUNT(*) FROM request_seqs`),
		count(`SELECT COUNT(*) FROM seq_nodes`),
		count(`SELECT COUNT(*) FROM data_units`),
	}
	t.Logf("before GC: logs=%d seqs=%d nodes=%d units=%d", before[0], before[1], before[2], before[3])

	// 1) 把较早的 4000 条日志标记为过期，再用真实公开方法 PurgeOldLogs(30)。
	aged, err := st.db.Exec(`UPDATE request_logs SET ts='2020-01-01T00:00:00Z'
		WHERE id IN (SELECT id FROM request_logs ORDER BY id LIMIT 4000)`)
	if err != nil {
		t.Fatalf("age logs: %v", err)
	}
	nAged, _ := aged.RowsAffected()
	freed, err := st.PurgeOldLogs(30)
	if err != nil {
		t.Fatalf("PurgeOldLogs: %v", err)
	}
	t.Logf("aged=%d PurgeOldLogs deleted=%d", nAged, freed)
	if freed != nAged {
		t.Errorf("PurgeOldLogs deleted %d rows, want %d aged", freed, nAged)
	}
	after := [4]int64{
		count(`SELECT COUNT(*) FROM request_logs`),
		count(`SELECT COUNT(*) FROM request_seqs`),
		count(`SELECT COUNT(*) FROM seq_nodes`),
		count(`SELECT COUNT(*) FROM data_units`),
	}
	t.Logf("after PurgeOldLogs: logs=%d seqs=%d nodes=%d units=%d", after[0], after[1], after[2], after[3])
	if after[0] != before[0]-nAged {
		t.Errorf("request_logs=%d want %d", after[0], before[0]-nAged)
	}
	if after[1] >= before[1] || after[2] >= before[2] || after[3] >= before[3] {
		t.Errorf("purge did not shrink seqs/nodes/units: before=%v after=%v", before, after)
	}
	if after[1] != count(`SELECT COUNT(*) FROM request_seqs rs JOIN request_logs rl ON rl.id=rs.request_id`) {
		t.Errorf("request_seqs has rows without request_logs")
	}
	for _, c := range []struct {
		name string
		q    string
	}{
		{"orphan data_units", `SELECT COUNT(*) FROM data_units du WHERE NOT EXISTS (SELECT 1 FROM seq_nodes n WHERE n.unit_hash=du.hash)`},
		{"seq_nodes unit missing", `SELECT COUNT(*) FROM seq_nodes n WHERE NOT EXISTS (SELECT 1 FROM data_units du WHERE du.hash=n.unit_hash)`},
		{"seq_nodes dangling parent", `SELECT COUNT(*) FROM seq_nodes n WHERE n.parent_id<>0 AND NOT EXISTS (SELECT 1 FROM seq_nodes p WHERE p.id=n.parent_id)`},
		{"non-head leaf nodes", `SELECT COUNT(*) FROM seq_nodes n WHERE NOT EXISTS (SELECT 1 FROM request_seqs rs WHERE rs.head_id=n.id) AND NOT EXISTS (SELECT 1 FROM seq_nodes c WHERE c.parent_id=n.id)`},
		{"request_seqs head missing", `SELECT COUNT(*) FROM request_seqs rs WHERE NOT EXISTS (SELECT 1 FROM seq_nodes n WHERE n.id=rs.head_id)`},
	} {
		if n := count(c.q); n != 0 {
			t.Errorf("%s: %d", c.name, n)
		}
	}

	// 2) 未过期内容仍必须字节级正确（抽查 300 条，与基线 SHA 比对）。
	if hp := os.Getenv("MR_VERIFY_HASHES"); hp != "" {
		base := loadVerifyBaseline(t, hp)
		rows, err := st.db.Query(`SELECT id FROM request_logs ORDER BY id LIMIT 300`)
		if err != nil {
			t.Fatalf("query ids: %v", err)
		}
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		rows.Close()
		bad := 0
		for _, id := range ids {
			lg, err := st.GetRequestLog(id)
			if err != nil {
				t.Fatalf("GetRequestLog(%d): %v", id, err)
			}
			bodies := [4]string{lg.RequestBody, lg.ResponseBody, lg.UpstreamRequestBody, lg.UpstreamResponseBody}
			for seg := 0; seg < 4; seg++ {
				sum := sha256.Sum256([]byte(bodies[seg]))
				want := base.hashes[[2]int64{id, int64(seg + 1)}]
				if hex.EncodeToString(sum[:]) != want[0] || strconv.FormatInt(int64(len(bodies[seg])), 10) != want[1] {
					bad++
					if bad <= 5 {
						t.Errorf("survivor content mismatch id=%d seg=%d", id, seg+1)
					}
				}
			}
		}
		if bad == 0 {
			t.Logf("survivors: %d requests x 4 segments still byte-identical after purge", len(ids))
		}
	}

	// 3) 全清：四表全空。
	if err := st.ClearRequestLogs(); err != nil {
		t.Fatalf("ClearRequestLogs: %v", err)
	}
	for _, q := range []string{
		`SELECT COUNT(*) FROM request_logs`,
		`SELECT COUNT(*) FROM request_seqs`,
		`SELECT COUNT(*) FROM seq_nodes`,
		`SELECT COUNT(*) FROM data_units`,
	} {
		if n := count(q); n != 0 {
			t.Errorf("after ClearRequestLogs, %s = %d, want 0", q, n)
		}
	}
	t.Logf("PASS: PurgeOldLogs leaves no orphans; survivors byte-identical; ClearRequestLogs empties all four tables")
}

// TestVerifyMigrationIdempotent 迁移幂等：对已迁移库再次调用迁移应无变化。
func TestVerifyMigrationIdempotent(t *testing.T) {
	st := openVerifyStore(t)
	count := func(q string) int64 {
		var n int64
		if err := st.db.QueryRow(q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	nodes := count(`SELECT COUNT(*) FROM seq_nodes`)
	seqs := count(`SELECT COUNT(*) FROM request_seqs`)
	units := count(`SELECT COUNT(*) FROM data_units`)
	start := time.Now()
	st.MigrateRequestUnits()
	st.MigrateUnitCompression()
	if got := count(`SELECT COUNT(*) FROM seq_nodes`); got != nodes {
		t.Errorf("seq_nodes changed by re-migration: %d -> %d", nodes, got)
	}
	if got := count(`SELECT COUNT(*) FROM request_seqs`); got != seqs {
		t.Errorf("request_seqs changed by re-migration: %d -> %d", seqs, got)
	}
	if got := count(`SELECT COUNT(*) FROM data_units`); got != units {
		t.Errorf("data_units changed by re-migration: %d -> %d", units, got)
	}
	var dirty int64
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM data_units WHERE codec=0 AND csize<=0`).Scan(&dirty)
	if dirty != 0 {
		t.Errorf("%d units still unprocessed after re-migration", dirty)
	}
	t.Logf("PASS: re-running migrations is a no-op (%v)", time.Since(start).Round(time.Millisecond))
}

var _ = sql.ErrNoRows
