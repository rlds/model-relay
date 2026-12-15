package store

// 真实数据回归（env 门控）：RELAY_REALDB=<relay.db 路径> 时执行。
// 从生产库只读抽样真实 v1 库：把抽样请求的旧清单（request_units）与单元
// 复制到临时 v2 库，走「旧清单 → 前缀树迁移 → 单元压缩 → 重组」完整链路，
// 逐字节比对 4 段内容并输出前缀共享/压缩统计。常规 go test 跳过。
//
//	RELAY_REALDB=data/relay.db go test ./internal/store/ -run TestRealDataMigration -v
//
// 注意：源库已被 v2 迁移（无 request_units 表）时自动跳过。

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"testing"
)

func TestRealDataMigration(t *testing.T) {
	src := os.Getenv("RELAY_REALDB")
	if src == "" {
		t.Skip("RELAY_REALDB not set")
	}
	rdb, err := sql.Open("sqlite", "file:"+src+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()

	var hasOld int
	if err := rdb.QueryRow(`SELECT COUNT(*) FROM sqlite_master
		WHERE type='table' AND name='request_units'`).Scan(&hasOld); err != nil || hasOld == 0 {
		t.Skip("source db has no v1 request_units table (already v2)")
	}

	// 抽样：清单行数最多的请求（覆盖长会话/大请求）
	rows, err := rdb.Query(`SELECT request_id, COUNT(*) c FROM request_units
		GROUP BY request_id ORDER BY c DESC LIMIT 40`)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		var c int
		if err := rows.Scan(&id, &c); err == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	if len(ids) == 0 {
		t.Skip("no manifest rows sampled")
	}

	// 旧结构重组基线：按 segment/seq 拼接单元原始字节。
	loadLegacy := func(id int64) ([4]string, error) {
		var out [4]string
		rows, err := rdb.Query(`SELECT segment, unit_hash FROM request_units
			WHERE request_id=? ORDER BY segment, seq`, id)
		if err != nil {
			return out, err
		}
		var hashes [4][][]byte
		for rows.Next() {
			var seg int
			var h []byte
			if err := rows.Scan(&seg, &h); err == nil && seg >= 1 && seg <= 4 {
				hashes[seg-1] = append(hashes[seg-1], h)
			}
		}
		rows.Close()
		for i := range hashes {
			var buf []byte
			for _, h := range hashes[i] {
				var data []byte
				if err := rdb.QueryRow(`SELECT data FROM data_units WHERE hash=?`, h).Scan(&data); err != nil {
					return out, err
				}
				buf = append(buf, data...)
			}
			out[i] = string(buf)
		}
		return out, nil
	}

	want := make(map[int64][4]string, len(ids))
	for _, id := range ids {
		b, err := loadLegacy(id)
		if err != nil {
			t.Fatalf("legacy load %d: %v", id, err)
		}
		want[id] = b
	}

	// 临时 v2 库：复制 request_logs 行 + 旧清单 + 单元，然后跑两个迁移。
	s := openUnitTestStore(t)
	if _, err := s.db.Exec(`CREATE TABLE request_units (
		request_id INTEGER NOT NULL, segment INTEGER NOT NULL, seq INTEGER NOT NULL,
		unit_hash BLOB NOT NULL, size INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (request_id, segment, seq)) WITHOUT ROWID`); err != nil {
		t.Fatal(err)
	}
	seenUnits := map[string]bool{}
	var oldRefs int
	for _, id := range ids {
		if _, err := s.db.Exec(`INSERT INTO request_logs
			(id,ts,request_id,entry,requested_model,status)
			VALUES(?,?,?,?,?,?)`, id, "2026-01-01T00:00:00Z",
			fmt.Sprintf("req-%d", id), "anthropic", "m", "success"); err != nil {
			t.Fatal(err)
		}
		rows, err := rdb.Query(`SELECT segment, seq, unit_hash, size FROM request_units
			WHERE request_id=? ORDER BY segment, seq`, id)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var seg, seq int
			var h []byte
			var size int64
			if err := rows.Scan(&seg, &seq, &h, &size); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if !seenUnits[string(h)] {
				var data []byte
				var dsize int64
				if err := rdb.QueryRow(`SELECT data, size FROM data_units WHERE hash=?`, h).Scan(&data, &dsize); err != nil {
					rows.Close()
					t.Fatalf("unit %x missing: %v", h, err)
				}
				if _, err := s.db.Exec(`INSERT INTO data_units(hash,size,data,created_at)
					VALUES(?,?,?,?)`, h, dsize, data, "2026-01-01T00:00:00Z"); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				seenUnits[string(h)] = true
			}
			if _, err := s.db.Exec(`INSERT INTO request_units(request_id,segment,seq,unit_hash,size)
				VALUES(?,?,?,?,?)`, id, seg, seq, h, size); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			oldRefs++
		}
		rows.Close()
	}

	// 迁移：旧清单 → 前缀树；单元 → zstd 压缩。
	s.MigrateRequestUnits()
	s.MigrateUnitCompression()

	// 全量字节比对 + 压缩/共享统计。
	var totalRaw, totalStored int64
	for _, id := range ids {
		got, err := s.GetRequestLog(id)
		if err != nil {
			t.Fatalf("row %d: %v", id, err)
		}
		got4 := [4]string{got.RequestBody, got.ResponseBody, got.UpstreamRequestBody, got.UpstreamResponseBody}
		for i := range got4 {
			if got4[i] != want[id][i] {
				seg := []string{"request_body", "response_body", "upstream_request_body", "upstream_response_body"}[i]
				t.Fatalf("row %d %s MISMATCH: got %d bytes, want %d bytes",
					id, seg, len(got4[i]), len(want[id][i]))
			}
		}
	}
	for _, b := range want {
		for _, seg := range b {
			totalRaw += int64(len(seg))
		}
	}
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(csize),0) FROM data_units`).Scan(&totalStored); err != nil {
		t.Fatal(err)
	}
	var nodes, units int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM seq_nodes`).Scan(&nodes)
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM data_units`).Scan(&units)
	var zstdUnits int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM data_units WHERE codec=1`).Scan(&zstdUnits)
	t.Logf("rows=%d old_refs=%d nodes=%d units=%d(zstd=%d) logical=%dMB stored=%dMB "+
		"manifest_reuse=%.1f%% unit_ratio=%.2fx",
		len(ids), oldRefs, nodes, units, zstdUnits,
		totalRaw/1024/1024, totalStored/1024/1024,
		100*(1-float64(nodes)/float64(oldRefs)),
		float64(totalRaw)/float64(max64(totalStored, 1)))
	_ = sha256.Sum256
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
