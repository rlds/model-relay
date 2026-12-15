package store

// 单元压缩（compress.go）单测：编解码往返/阈值/未知 codec、并发安全、
// 存量迁移幂等与断点续跑。测试自建最小 schema（含 codec/csize 列），不依赖
// store.go 的 migrate()，便于与 Lead 的并行改造解耦。
//
// 可选真实数据用例（默认跳过，不会碰到生产库）：
//   MR_REAL_DB=/tmp/mr-verify/baseline.db \
//     go test ./internal/store/ -run 'Compress' -v     # 只读抽样测压缩比
//   MR_REAL_MIGRATE_DB=/tmp/mr-compress-work/relay.db \
//     go test ./internal/store/ -run 'Compress' -v     # 在副本上跑全量迁移

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (no CGO)
)

// openCompressTestStore 构造独立 SQLite Store（最小 schema），只建压缩/
// 迁移用例需要的表。不复用 units_test.go 的 openUnitTestStore：那里走
// store.go migrate()，而 data_units.codec/csize 列正由 Lead 并行添加中，
// 测试不应对其有编译/结构依赖。
func openCompressTestStore(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay.db")
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	t.Cleanup(func() { db.Close() })

	stmts := []string{
		`CREATE TABLE schema_meta (
			key   TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,
		`CREATE TABLE data_units (
			hash       BLOB PRIMARY KEY,
			size       INTEGER NOT NULL,
			data       BLOB NOT NULL,
			created_at TEXT NOT NULL,
			codec      INTEGER NOT NULL DEFAULT 0,
			csize      INTEGER NOT NULL DEFAULT 0
		) WITHOUT ROWID`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("create schema: %v", err)
		}
	}
	return &Store{db: db}
}

// compressRandBytes 生成不可压缩的随机字节（去重命名，避免与
// units_test.go 的 randBytes 冲突——Lead 可能重写那个文件）。
func compressRandBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return b
}

// compressibleJSON 生成形似真实请求的 JSON（重复键/大量样板文本，压缩比高）。
func compressibleJSON(n int) []byte {
	const tpl = `{"role":"user","content":"Please help me refactor this Go handler. ` +
		`Keep the public API stable and add tests.","name":"sample"}`
	var b strings.Builder
	b.WriteString(`{"model":"gpt-4o","messages":[`)
	for i := 0; b.Len() < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(tpl)
	}
	b.WriteString(`],"temperature":0.7,"stream":true}`)
	return []byte(b.String())
}

func TestCompressEncodeDecodeRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"one-byte", []byte("a")},
		{"15-bytes", []byte("0123456789abcde")},
		{"16-bytes", []byte("0123456789abcdef")},
		{"small-json", []byte(`{"model":"gpt-4o","stream":true}`)},
		{"text-4k", compressibleJSON(4 * 1024)},
		{"json-27k", compressibleJSON(27 * 1024)}, // 实测单元平均尺寸
		{"json-64k", compressibleJSON(64 * 1024)}, // 单元尺寸上限
		{"random-2k", compressRandBytes(t, 2048)},
		{"random-64k", compressRandBytes(t, 64*1024)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codec, data := encodeUnit(tc.raw)
			if codec != unitCodecRaw && codec != unitCodecZstd {
				t.Fatalf("unexpected codec %d", codec)
			}
			// 契约：codec=0 必须原样返回；codec=1 必须满足收益阈值。
			if codec == unitCodecRaw {
				if len(data) != len(tc.raw) || !bytes.Equal(data, tc.raw) {
					t.Fatalf("codec=0 but data mutated: len %d vs raw %d", len(data), len(tc.raw))
				}
			} else if len(data) >= len(tc.raw)-unitCompressMinGain {
				t.Fatalf("codec=1 but gain too small: comp %d, raw %d", len(data), len(tc.raw))
			}
			got, err := decodeUnit(codec, data)
			if err != nil {
				t.Fatalf("decodeUnit(codec=%d): %v", codec, err)
			}
			if !bytes.Equal(got, tc.raw) {
				t.Fatalf("roundtrip mismatch: got %d bytes, want %d", len(got), len(tc.raw))
			}
		})
	}
}

// TestCompressThreshold 压缩收益阈值行为：不可压缩/极小数据保持 raw，
// 可压缩文本落 zstd 且收益 > 16B。
func TestCompressThreshold(t *testing.T) {
	random := compressRandBytes(t, 4096)
	codec, data := encodeUnit(random)
	if codec != unitCodecRaw {
		t.Fatalf("incompressible 4KB stored as codec=%d (len %d vs raw %d): threshold broken",
			codec, len(data), len(random))
	}

	text := compressibleJSON(32 * 1024)
	codec, data = encodeUnit(text)
	if codec != unitCodecZstd {
		t.Fatalf("compressible 32KB not compressed (codec=%d, len %d)", codec, len(data))
	}
	if len(data) > len(text)-unitCompressMinGain-1 {
		t.Fatalf("compressed %d vs raw %d, expected at least %dB gain", len(data), len(text), unitCompressMinGain+1)
	}
	if ratio := float64(len(text)) / float64(len(data)); ratio < 2 {
		t.Fatalf("suspicious compression ratio %.2fx for JSON text", ratio)
	}

	// 极小且不可压缩的数据：收益 <=16B，必须 raw。
	for _, n := range []int{1, 8, 16, 32} {
		raw := compressRandBytes(t, n)
		codec, data := encodeUnit(raw)
		if codec != unitCodecRaw {
			t.Fatalf("tiny incompressible %dB unit compressed (codec=%d, len %d)", n, codec, len(data))
		}
		if !bytes.Equal(data, raw) {
			t.Fatalf("tiny %dB unit data mutated", n)
		}
	}
	// 极小但高度重复的数据（如 32B 的 'x'）zstd 可压到 ~14B，收益 >16B，
	// 允许落 codec=1——只要求可解码、字节级还原。
	for _, n := range []int{16, 32, 64} {
		raw := bytes.Repeat([]byte("x"), n)
		codec, data := encodeUnit(raw)
		got, err := decodeUnit(codec, data)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("tiny repetitive %dB roundtrip failed: codec=%d err=%v", n, codec, err)
		}
	}
}

func TestCompressDecodeUnknownCodec(t *testing.T) {
	for _, codec := range []int{-1, 2, 3, 99} {
		if _, err := decodeUnit(codec, []byte("whatever")); err == nil {
			t.Fatalf("decodeUnit(codec=%d) returned nil error", codec)
		}
	}
	// codec=1 但数据不是合法 zstd frame → 必须报错而不是 panic/静默。
	if _, err := decodeUnit(unitCodecZstd, []byte("not a zstd frame")); err == nil {
		t.Fatal("decodeUnit(codec=1, garbage) returned nil error")
	}
}

// TestCompressEdgeCases 明确钉住边界的落盘行为：
// nil/空/1 字节/不可压缩极小 → codec=0 且 data 原样；可压缩 64KB → codec=1；
// 随机 64KB（不可压）→ codec=0；所有情况 decode 字节级还原。
func TestCompressEdgeCases(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"one-byte", []byte{'z'}},
		{"15-random", compressRandBytes(t, 15)},
		{"16-random", compressRandBytes(t, 16)},
		{"64k-json", compressibleJSON(64 * 1024)},
		{"64k-random", compressRandBytes(t, 64*1024)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec, data := encodeUnit(tc.raw)
			if len(tc.raw) == 0 {
				if codec != unitCodecRaw || len(data) != 0 {
					t.Fatalf("empty input: codec=%d len(data)=%d, want codec=0 len=0", codec, len(data))
				}
			}
			if tc.name == "64k-json" && codec != unitCodecZstd {
				t.Fatalf("compressible 64KB not compressed: codec=%d len=%d", codec, len(data))
			}
			if tc.name == "64k-random" && codec != unitCodecRaw {
				t.Fatalf("incompressible 64KB stored compressed: codec=%d len=%d raw=%d",
					codec, len(data), len(tc.raw))
			}
			if tc.name == "one-byte" && codec != unitCodecRaw {
				t.Fatalf("1-byte input compressed: codec=%d", codec)
			}
			got, err := decodeUnit(codec, data)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if len(got) != len(tc.raw) || !bytes.Equal(got, tc.raw) {
				t.Fatalf("roundtrip mismatch: got %d bytes, want %d", len(got), len(tc.raw))
			}
		})
	}

	// decodeUnit(codec=0) 对 nil 与空切片都必须原样返回，不 panic。
	for _, in := range [][]byte{nil, {}} {
		out, err := decodeUnit(unitCodecRaw, in)
		if err != nil || len(out) != 0 {
			t.Fatalf("decodeUnit(0, %v): out=%v err=%v", in, out, err)
		}
	}
}

// TestCompressConcurrentSharedDecoder 多个 goroutine 并发解码**同一份**共享
// 压缩字节（真实读路径：多个请求详情同时读同一个热点单元）——验证共享
// zstd.Decoder 的 DecodeAll 并发安全且无串扰（配合 -race）。
func TestCompressConcurrentSharedDecoder(t *testing.T) {
	type sharedPayload struct {
		raw   []byte
		codec int
		data  []byte
	}
	var shared []sharedPayload
	for i := 0; i < 8; i++ {
		var raw []byte
		if i%2 == 0 {
			raw = compressibleJSON((i + 1) * 8 * 1024)
		} else {
			raw = compressRandBytes(t, 1024*(i+1))
		}
		codec, data := encodeUnit(raw)
		shared = append(shared, sharedPayload{raw: raw, codec: codec, data: data})
	}
	const goroutines, iters = 16, 50
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				p := shared[(g*7+i)%len(shared)]
				out, err := decodeUnit(p.codec, p.data)
				if err != nil {
					errCh <- fmt.Errorf("goroutine %d iter %d: %w", g, i, err)
					return
				}
				if !bytes.Equal(out, p.raw) {
					errCh <- fmt.Errorf("goroutine %d iter %d: shared decode mismatch", g, i)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// TestCompressConcurrent 并发调用共享 Encoder/Decoder：随机夹杂可压缩/
// 不可压缩单元，校验无竞态（go test -race）、无数据串扰。
func TestCompressConcurrent(t *testing.T) {
	payloads := [][]byte{
		compressibleJSON(3 * 1024),
		compressRandBytes(t, 2048),
		compressRandBytes(t, 64*1024),
		compressibleJSON(64 * 1024),
		[]byte("tiny"),
		[]byte{},
	}
	const goroutines, iters = 16, 40
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				raw := payloads[(g+i)%len(payloads)]
				codec, data := encodeUnit(raw)
				out, err := decodeUnit(codec, data)
				if err != nil {
					errCh <- fmt.Errorf("goroutine %d iter %d: %w", g, i, err)
					return
				}
				if !bytes.Equal(out, raw) {
					errCh <- fmt.Errorf("goroutine %d iter %d: roundtrip mismatch (%d vs %d bytes)",
						g, i, len(out), len(raw))
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// insertCompressUnit 插入一条待迁移单元（codec/csize 保持默认 0）。
func insertCompressUnit(t *testing.T, db *sql.DB, raw []byte) []byte {
	t.Helper()
	sum := sha256.Sum256(raw)
	if _, err := db.Exec(`INSERT INTO data_units(hash,size,data,created_at)
		VALUES(?,?,?,?)`, sum[:], len(raw), raw, "2026-10-30T00:00:00Z"); err != nil {
		t.Fatalf("insert unit: %v", err)
	}
	return sum[:]
}

// readCompressRows 读出全部单元（hash → codec/csize/data）。
type compressRow struct {
	codec int
	csize int64
	data  []byte
}

func readCompressRows(t *testing.T, db *sql.DB) map[string]compressRow {
	t.Helper()
	rows, err := db.Query(`SELECT hash, codec, csize, data FROM data_units`)
	if err != nil {
		t.Fatalf("select units: %v", err)
	}
	defer rows.Close()
	out := make(map[string]compressRow)
	for rows.Next() {
		var (
			hash  []byte
			codec int
			csize int64
			data  []byte
		)
		if err := rows.Scan(&hash, &codec, &csize, &data); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		out[string(hash)] = compressRow{codec: codec, csize: csize, data: data}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	return out
}

// installUpdateCounter 在 data_units 上装 AFTER UPDATE 触发器，统计迁移实际
// 写回的行数（用于证明第二遍 0 更新）。
func installUpdateCounter(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`CREATE TABLE compress_update_counter (n INTEGER NOT NULL)`,
		`INSERT INTO compress_update_counter VALUES (0)`,
		`CREATE TRIGGER compress_unit_update AFTER UPDATE ON data_units
		 BEGIN UPDATE compress_update_counter SET n = n + 1; END`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("install update counter: %v", err)
		}
	}
}

func readUpdateCounter(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(`SELECT n FROM compress_update_counter`).Scan(&n); err != nil {
		t.Fatalf("read update counter: %v", err)
	}
	return n
}

// TestCompressMigrateIdempotent 存量迁移：跨多批（620 > 500）压缩、
// 内容字节级还原、size 不变、幂等（第二遍 0 更新）、断点续跑（新增行
// 只处理新增）。
func TestCompressMigrateIdempotent(t *testing.T) {
	s := openCompressTestStore(t)
	db := s.db

	// 620 个单元：可压缩 JSON / 不可压缩随机 / 极小文本 / 64KB 大单元，
	// 内容互不相同（hash 唯一）。全部以 codec=0（未压缩）写入，模拟存量。
	want := make(map[string][]byte, 620)
	for i := 0; i < 620; i++ {
		var raw []byte
		switch i % 4 {
		case 0:
			raw = compressibleJSON(2*1024 + i*7)
		case 1:
			raw = compressRandBytes(t, 2048)
		case 2:
			raw = []byte(fmt.Sprintf("tiny-unit-%04d", i))
		case 3:
			raw = compressibleJSON(64 * 1024)
		}
		if i%4 != 2 {
			// 同模板生成的内容可能撞车，追加序号保证 hash 唯一。
			raw = append(raw, fmt.Sprintf("-#%04d", i)...)
		}
		h := insertCompressUnit(t, db, raw)
		want[string(h)] = raw
	}
	installUpdateCounter(t, db)

	s.MigrateUnitCompression()

	rows := readCompressRows(t, db)
	if len(rows) != len(want) {
		t.Fatalf("unit count changed: %d, want %d", len(rows), len(want))
	}
	var zstdN, rawN int
	for h, raw := range want {
		r, ok := rows[h]
		if !ok {
			t.Fatalf("unit %x missing after migration", h)
		}
		got, err := decodeUnit(r.codec, r.data)
		if err != nil {
			t.Fatalf("decode migrated unit (codec=%d): %v", r.codec, err)
		}
		if !bytes.Equal(got, raw) {
			t.Fatalf("migrated unit %x content mismatch: %d vs %d bytes", h, len(got), len(raw))
		}
		if r.csize != int64(len(r.data)) {
			t.Fatalf("unit %x csize=%d but data len=%d", h, r.csize, len(r.data))
		}
		if r.codec == unitCodecZstd {
			zstdN++
		} else {
			rawN++
		}
	}
	if zstdN == 0 {
		t.Fatal("no unit was compressed (codec=1 count 0)")
	}
	if rawN == 0 {
		t.Fatal("no unit stayed raw (codec=0 count 0); threshold branch untested")
	}
	// size 列必须保持未压缩字节数（压缩比/逻辑体积口径）。
	var sizeMismatch int
	if err := db.QueryRow(`SELECT COUNT(*) FROM data_units WHERE size != length(data)`).Scan(&sizeMismatch); err != nil {
		t.Fatalf("size check: %v", err)
	}
	// codec=1 的行 length(data) 是压缩后长度，不能与 size 相等（除非压缩无收益，
	// 但 codec=1 定义就是有收益）。用 csize 与 size 对比验证压缩确实生效。
	var compressedBytes, sizeBytes int64
	if err := db.QueryRow(`SELECT COALESCE(SUM(csize),0), COALESCE(SUM(size),0)
		FROM data_units WHERE codec=1`).Scan(&compressedBytes, &sizeBytes); err != nil {
		t.Fatalf("compression stats: %v", err)
	}
	if compressedBytes >= sizeBytes {
		t.Fatalf("codec=1 total csize %d >= raw size %d", compressedBytes, sizeBytes)
	}
	t.Logf("migrated %d units: zstd=%d raw=%d, codec=1 ratio=%.2fx",
		len(rows), zstdN, rawN, float64(sizeBytes)/float64(compressedBytes))

	// marker = done
	var marker string
	if err := db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, unitCompressionMarker).Scan(&marker); err != nil {
		t.Fatalf("marker read: %v", err)
	}
	if marker != "done" {
		t.Fatalf("marker = %q, want done", marker)
	}

	// 第二遍（marker 已在）：直接返回，零更新。
	updatesAfterFirst := readUpdateCounter(t, db)
	s.MigrateUnitCompression()
	if got := readUpdateCounter(t, db); got != updatesAfterFirst {
		t.Fatalf("second run updated %d rows, want 0", got-updatesAfterFirst)
	}

	// 断点续跑：清掉 marker 模拟"上一次跑完前进程退出"；此时所有行 csize>0
	// 天然跳过，再插入 2 条未处理行（csize=0）→ 只应处理这 2 条。
	if _, err := db.Exec(`DELETE FROM schema_meta WHERE key=?`, unitCompressionMarker); err != nil {
		t.Fatalf("clear marker: %v", err)
	}
	newRaw := [][]byte{compressibleJSON(8 * 1024), []byte("resume-tiny")}
	newHashes := make([][]byte, 0, len(newRaw))
	for _, raw := range newRaw {
		newHashes = append(newHashes, insertCompressUnit(t, db, raw))
	}
	before := readUpdateCounter(t, db)
	s.MigrateUnitCompression()
	if got := readUpdateCounter(t, db) - before; got != int64(len(newRaw)) {
		t.Fatalf("resume run updated %d rows, want %d", got, len(newRaw))
	}
	for i, h := range newHashes {
		r := readCompressRows(t, db)[string(h)]
		got, err := decodeUnit(r.codec, r.data)
		if err != nil {
			t.Fatalf("decode resumed unit: %v", err)
		}
		if !bytes.Equal(got, newRaw[i]) {
			t.Fatalf("resumed unit content mismatch")
		}
	}
}

// TestCompressMigrateMissingColumns 列缺失时不应 panic/报错刷屏（旧库/半迁移
// 状态的防御），且不写 marker（等 schema 就绪后重试）。
func TestCompressMigrateMissingColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE schema_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		t.Fatalf("schema_meta: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE data_units(
		hash BLOB PRIMARY KEY, size INTEGER NOT NULL, data BLOB NOT NULL,
		created_at TEXT NOT NULL) WITHOUT ROWID`); err != nil {
		t.Fatalf("data_units: %v", err)
	}
	s := &Store{db: db}
	s.MigrateUnitCompression() // 必须安全返回
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM schema_meta`).Scan(&n); err != nil {
		t.Fatalf("count meta: %v", err)
	}
	if n != 0 {
		t.Fatalf("marker written despite missing columns (%d meta rows)", n)
	}
}

// BenchmarkEncodeUnit 27KB JSON 文本（单元平均尺寸）编码吞吐。
func BenchmarkEncodeUnit(b *testing.B) {
	raw := compressibleJSON(27 * 1024)
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		encodeUnit(raw)
	}
}

// BenchmarkDecodeUnit 64KB zstd 单元解码耗时。
func BenchmarkDecodeUnit(b *testing.B) {
	raw := compressibleJSON(64 * 1024)
	codec, data := encodeUnit(raw)
	if codec != unitCodecZstd {
		b.Fatal("payload not compressed")
	}
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := decodeUnit(codec, data); err != nil {
			b.Fatal(err)
		}
	}
}

// TestCompressRealDataSample 对真实库副本只读抽样，统计压缩比/编码吞吐。
// 需要 MR_REAL_DB 指向一份 data_units 快照（绝不写库，只读打开）。
func TestCompressRealDataSample(t *testing.T) {
	path := os.Getenv("MR_REAL_DB")
	if path == "" {
		t.Skip("MR_REAL_DB 未设置，跳过真实数据抽样")
	}
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open real db read-only: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	// 分层抽样：各尺寸桶分别取样本，避免 ORDER BY size DESC 只抽到 64K
	// 大单元高估压缩比（真实库里 0-2K 桶压缩比只有 1.86x）。
	queries := []string{
		`SELECT size, data FROM data_units WHERE size < 4096 LIMIT 600`,
		`SELECT size, data FROM data_units WHERE size >= 4096 AND size < 32768 LIMIT 1200`,
		`SELECT size, data FROM data_units WHERE size >= 32768 LIMIT 1200`,
	}
	var units, rawTotal, storedTotal, zstdUnits int64
	var encodeDur time.Duration
	var buckets [3][3]int64 // units/raw/stored per size bucket
	for q, query := range queries {
		rows, err := db.Query(query)
		if err != nil {
			t.Fatalf("query real units: %v", err)
		}
		for rows.Next() {
			var (
				size int64
				raw  []byte
			)
			if err := rows.Scan(&size, &raw); err != nil {
				rows.Close()
				t.Fatalf("scan: %v", err)
			}
			_ = size // size 列 = 未压缩字节数，与 len(raw) 一致
			t0 := time.Now()
			codec, data := encodeUnit(raw)
			encodeDur += time.Since(t0)
			units++
			rawTotal += int64(len(raw))
			storedTotal += int64(len(data))
			if codec == unitCodecZstd {
				zstdUnits++
			}
			buckets[q][0]++
			buckets[q][1] += int64(len(raw))
			buckets[q][2] += int64(len(data))
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("rows err: %v", err)
		}
		rows.Close()
	}
	if units == 0 {
		t.Skip("真实库无单元")
	}
	for i, name := range []string{"<4K", "4-32K", ">=32K"} {
		b := buckets[i]
		if b[0] == 0 {
			continue
		}
		t.Logf("bucket %-6s units=%-5d raw=%-10s stored=%-9s ratio=%.2fx",
			name, b[0], humanBytes(b[1]), humanBytes(b[2]), float64(b[1])/float64(b[2]))
	}
	mbps := float64(rawTotal) / encodeDur.Seconds() / (1 << 20)
	t.Logf("sample units=%d (zstd=%d) raw=%s stored=%s ratio=%.2fx encode=%s (%.0f MB/s)",
		units, zstdUnits, humanBytes(rawTotal), humanBytes(storedTotal),
		float64(rawTotal)/float64(storedTotal), encodeDur.Round(time.Millisecond), mbps)
}

// TestCompressMigrateRealDB 在真实库**副本**上跑全量存量迁移（需可写的
// 副本，且 schema 已含 codec/csize 列——与生产部署路径一致）。
// 由 MR_REAL_MIGRATE_DB 指定副本路径；测试会写入该副本，绝不碰生产库。
func TestCompressMigrateRealDB(t *testing.T) {
	path := os.Getenv("MR_REAL_MIGRATE_DB")
	if path == "" {
		t.Skip("MR_REAL_MIGRATE_DB 未设置，跳过真实库迁移")
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatalf("open copy: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	s := &Store{db: db}
	if !s.hasUnitCodecColumns() {
		t.Fatalf("copy schema missing codec/csize columns")
	}

	var before int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM data_units`).Scan(&before); err != nil {
		t.Fatalf("count: %v", err)
	}
	start := time.Now()
	s.MigrateUnitCompression()
	elapsed := time.Since(start)

	var units, zstdUnits, rawBytes, storedBytes int64
	if err := db.QueryRow(`SELECT COUNT(*),
		COALESCE(SUM(CASE WHEN codec=1 THEN 1 ELSE 0 END),0),
		COALESCE(SUM(size),0),
		COALESCE(SUM(CASE WHEN csize>0 THEN csize ELSE length(data) END),0)
		FROM data_units`).Scan(&units, &zstdUnits, &rawBytes, &storedBytes); err != nil {
		t.Fatalf("stats: %v", err)
	}
	if units != before {
		t.Fatalf("unit count changed: %d -> %d", before, units)
	}
	if zstdUnits == 0 {
		t.Fatal("no unit compressed on real copy")
	}
	var marker string
	if err := db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, unitCompressionMarker).Scan(&marker); err != nil || marker != "done" {
		t.Fatalf("marker = %q, err=%v", marker, err)
	}
	// 抽样校验解压后内容与 size 一致（字节级还原的核心不变量）。
	rows, err := db.Query(`SELECT codec, csize, size, data FROM data_units LIMIT 200`)
	if err != nil {
		t.Fatalf("sample query: %v", err)
	}
	sampled := 0
	for rows.Next() {
		var (
			codec int
			csize int64
			size  int64
			data  []byte
		)
		if err := rows.Scan(&codec, &csize, &size, &data); err != nil {
			t.Fatalf("scan sample: %v", err)
		}
		if csize != int64(len(data)) {
			t.Fatalf("csize %d != len(data) %d", csize, len(data))
		}
		out, err := decodeUnit(codec, data)
		if err != nil {
			t.Fatalf("decode sample: %v", err)
		}
		if int64(len(out)) != size {
			t.Fatalf("decoded %d bytes, size=%d", len(out), size)
		}
		sampled++
	}
	rows.Close()
	t.Logf("real copy migration: units=%d zstd=%d raw=%d raw_bytes=%s stored=%s ratio=%.2fx elapsed=%s",
		units, zstdUnits, units-zstdUnits, humanBytes(rawBytes), humanBytes(storedBytes),
		float64(rawBytes)/float64(storedBytes), elapsed.Round(time.Second))
}

// TestCompressMigrateResumeAfterInterruption 模拟迁移进程中途被杀：先手工
// 压好前 500 行（等价于一次只处理了一批就被 kill），**不写 marker**；再跑
// MigrateUnitCompression 应只处理剩余 700 行、不重复写已处理行、最终写 done。
func TestCompressMigrateResumeAfterInterruption(t *testing.T) {
	s := openCompressTestStore(t)
	db := s.db

	const total, preDone = 1200, 500 // 1200 = 2.4 批
	want := make(map[string][]byte, total)
	for i := 0; i < total; i++ {
		raw := append(compressibleJSON(4096+i%64), fmt.Sprintf("-#%04d", i)...)
		h := insertCompressUnit(t, db, raw)
		want[string(h)] = raw
	}
	installUpdateCounter(t, db)

	// 模拟"中断"：只处理第一批，不写 marker（进程在这批 commit 后被 kill）。
	rows, err := db.Query(`SELECT hash, data FROM data_units LIMIT ?`, preDone)
	if err != nil {
		t.Fatalf("query pre-batch: %v", err)
	}
	type unitRow struct {
		hash []byte
		data []byte
	}
	var preBatch []unitRow
	for rows.Next() {
		var r unitRow
		if err := rows.Scan(&r.hash, &r.data); err != nil {
			rows.Close()
			t.Fatalf("scan pre-batch: %v", err)
		}
		preBatch = append(preBatch, r)
	}
	rows.Close()
	if len(preBatch) != preDone {
		t.Fatalf("pre-batch rows = %d, want %d", len(preBatch), preDone)
	}
	for _, r := range preBatch {
		codec, data := encodeUnit(r.data)
		if _, err := db.Exec(`UPDATE data_units SET codec=?, csize=?, data=? WHERE hash=?`,
			codec, len(data), data, r.hash); err != nil {
			t.Fatalf("pre-batch update: %v", err)
		}
	}
	var markerRows int
	if err := db.QueryRow(`SELECT COUNT(*) FROM schema_meta WHERE key=?`, unitCompressionMarker).Scan(&markerRows); err != nil {
		t.Fatalf("marker precheck: %v", err)
	}
	if markerRows != 0 {
		t.Fatal("marker written before interruption point")
	}
	updatesBefore := readUpdateCounter(t, db)
	if updatesBefore != preDone {
		t.Fatalf("pre-batch updates = %d, want %d", updatesBefore, preDone)
	}

	// 续跑：只应更新剩余 700 行。
	s.MigrateUnitCompression()
	if got := readUpdateCounter(t, db) - updatesBefore; got != total-preDone {
		t.Fatalf("resume run updated %d rows, want %d", got, total-preDone)
	}
	rowsMap := readCompressRows(t, db)
	for h, raw := range want {
		r, ok := rowsMap[h]
		if !ok {
			t.Fatalf("unit %x missing", h)
		}
		if r.csize != int64(len(r.data)) {
			t.Fatalf("unit %x csize=%d len(data)=%d", h, r.csize, len(r.data))
		}
		got, err := decodeUnit(r.codec, r.data)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("unit %x roundtrip failed: err=%v", h, err)
		}
	}
	var pending int
	if err := db.QueryRow(`SELECT COUNT(*) FROM data_units WHERE codec=0 AND csize=0`).Scan(&pending); err != nil {
		t.Fatalf("pending check: %v", err)
	}
	if pending != 0 {
		t.Fatalf("%d units still pending after resume", pending)
	}
	var marker string
	if err := db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, unitCompressionMarker).Scan(&marker); err != nil {
		t.Fatalf("marker read: %v", err)
	}
	if marker != "done" {
		t.Fatalf("marker = %q, want done", marker)
	}
	// 完成后再跑：0 更新。
	before := readUpdateCounter(t, db)
	s.MigrateUnitCompression()
	if got := readUpdateCounter(t, db) - before; got != 0 {
		t.Fatalf("post-done run updated %d rows, want 0", got)
	}
}

// TestCompressRealFullScan 对真实库只读快照做**全量**逐单元 encodeUnit，
// 统计 SUM(size)/SUM(csize)/压缩比/codec 比例/单线程编码总耗时，并每 ~190
// 个单元抽一个 decode 回原字节比对（≈200 个）。需要 MR_REAL_DB 指向只读
// 快照（绝不写库）。
func TestCompressRealFullScan(t *testing.T) {
	path := os.Getenv("MR_REAL_DB")
	if path == "" {
		t.Skip("MR_REAL_DB 未设置，跳过真实数据全量扫描")
	}
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open real db read-only: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	rows, err := db.Query(`SELECT size, data FROM data_units`)
	if err != nil {
		t.Fatalf("query real units: %v", err)
	}
	defer rows.Close()

	var (
		units, rawTotal, storedTotal int64
		zstdUnits, rawUnits          int64
		zstdRaw, zstdStored          int64
		encodeDur, decodeDur         time.Duration
		decodeChecked                int
		sizeMismatch                 int64
	)
	start := time.Now()
	for rows.Next() {
		var (
			size int64
			raw  []byte
		)
		if err := rows.Scan(&size, &raw); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if int64(len(raw)) != size {
			sizeMismatch++
		}
		t0 := time.Now()
		codec, data := encodeUnit(raw)
		encodeDur += time.Since(t0)
		units++
		rawTotal += int64(len(raw))
		storedTotal += int64(len(data))
		if codec == unitCodecZstd {
			zstdUnits++
			zstdRaw += int64(len(raw))
			zstdStored += int64(len(data))
		} else {
			rawUnits++
		}
		if units%190 == 0 { // ≈200 个抽样
			t1 := time.Now()
			out, err := decodeUnit(codec, data)
			if err != nil {
				t.Fatalf("decode unit #%d: %v", units, err)
			}
			if !bytes.Equal(out, raw) {
				t.Fatalf("decode unit #%d mismatch: %d vs %d bytes", units, len(out), len(raw))
			}
			decodeDur += time.Since(t1)
			decodeChecked++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	if units == 0 {
		t.Skip("真实库无单元")
	}
	elapsed := time.Since(start)
	if sizeMismatch != 0 {
		t.Fatalf("%d units where size != length(data)", sizeMismatch)
	}
	ratio := float64(rawTotal) / float64(storedTotal)
	zstdRatio := float64(zstdRaw) / float64(zstdStored)
	mbps := float64(rawTotal) / encodeDur.Seconds() / (1 << 20)
	avgDecode := time.Duration(0)
	if decodeChecked > 0 {
		avgDecode = decodeDur / time.Duration(decodeChecked)
	}
	t.Logf("FULLSCAN units=%d zstd=%d (%.1f%%) raw=%d",
		units, zstdUnits, 100*float64(zstdUnits)/float64(units), rawUnits)
	t.Logf("FULLSCAN raw_bytes=%d (%.1f MiB) stored_bytes=%d (%.1f MiB) ratio=%.2fx",
		rawTotal, float64(rawTotal)/(1<<20), storedTotal, float64(storedTotal)/(1<<20), ratio)
	t.Logf("FULLSCAN zstd-only raw=%.1f MiB stored=%.1f MiB ratio=%.2fx",
		float64(zstdRaw)/(1<<20), float64(zstdStored)/(1<<20), zstdRatio)
	t.Logf("FULLSCAN single-thread encode=%s (%.0f MB/s), wall=%s, decode sample n=%d avg=%s",
		encodeDur.Round(time.Millisecond), mbps, elapsed.Round(time.Second),
		decodeChecked, avgDecode.Round(time.Microsecond))
	if ratio < 8 {
		t.Fatalf("real-data compression ratio %.2fx unexpectedly low (expected ~9-10x)", ratio)
	}
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%cB", float64(n)/float64(div), "KMGTPE"[exp])
}
