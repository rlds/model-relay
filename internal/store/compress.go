package store

// 单元压缩：data_units.data 列按需 zstd 压缩。
//
// 背景（见 DESIGN.md 1.2）：请求内容单元里主要是 JSON / SSE 文本，重复度
// 很高。对真实库 37,972 个单元（1.03GB）逐单元实测：zstd L3 压缩后
// 107.1MB，压缩比 9.64x，编码 ~811MB/s——是性价比拐点（L9 只多省 2.6MB
// 却慢 35%）。单元粒度压缩不跨单元共享字典，每个单元自带 frame 头，所以
// 对小单元（<2KB，实测压缩比仅 1.86x）额外设了收益阈值，避免"压了反而
// 更大"：只有压缩后比原文至少少 unitCompressMinGain 字节才落盘 codec=1。
//
// 编码/解码共用包级 Encoder/Decoder（各 1 个，WithEncoderConcurrency(1) /
// WithDecoderConcurrency(1) 控制内存；EncodeAll/DecodeAll 本身可并发调用）。
// 新增写入只压"新出现的单元"（每请求约 1-3 个，~0.1ms），存量由
// MigrateUnitCompression 异步回填。
//
// schema（由 store.go migrate 增加）：
//   data_units.codec  INTEGER NOT NULL DEFAULT 0 -- 0=raw 1=zstd
//   data_units.csize  INTEGER NOT NULL DEFAULT 0 -- data 列实际字节数；
//                                                 0 = 尚未回填，统计用 length(data) 兜底
// data_units.size 始终保持未压缩字节数（逻辑体积/压缩比口径）。

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

// 单元 codec 取值（data_units.codec）。
const (
	unitCodecRaw  = 0 // data 列 = 原始字节
	unitCodecZstd = 1 // data 列 = zstd frame
)

// unitCompressMinGain 压缩收益阈值：压缩后至少比原文少 17 字节（>16B）才
// 值得存压缩版。每个 zstd frame 头 ~9B，解压还有固定开销；小单元压了
// 可能反而变大（实测 0-2K 桶压缩比 1.86x，扣掉 frame 开销后收益微弱）。
const unitCompressMinGain = 16

// unitCompressBatch 存量迁移每批单元数：每批一个事务，兼顾吞吐与在线写入
// 的锁等待（WAL 下写事务短，busy_timeout 兜底）。
const unitCompressBatch = 500

// unitCompressionMarker 存量单元压缩迁移的断点标记（schema_meta）。
const unitCompressionMarker = "unit_zstd_v1"

// 包级共享编解码器。zstd 的 Encoder/Decoder 都持有可复用状态，复用能省掉
// 每次分配大块 window 的开销；EncodeAll/DecodeAll 文档保证可并发调用。
var (
	unitEncoderOnce sync.Once
	unitEncoder     *zstd.Encoder
	unitDecoderOnce sync.Once
	unitDecoder     *zstd.Decoder
)

// unitZstdEncoder 返回包级共享 zstd Encoder（L3 = SpeedDefault）。
// 只用于 EncodeAll（stateless）；WithEncoderConcurrency(1) 把内存控制在
// 单编码上下文（并发调用会串行排队，但每次调用只压几十 KB，可接受）。
func unitZstdEncoder() *zstd.Encoder {
	unitEncoderOnce.Do(func() {
		enc, err := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault), // L3
			zstd.WithEncoderConcurrency(1),
		)
		if err != nil {
			// 选项全部合法，构造失败只可能是内存耗尽这类致命错误。
			panic("store: create zstd encoder: " + err.Error())
		}
		unitEncoder = enc
	})
	return unitEncoder
}

// unitZstdDecoder 返回包级共享 zstd Decoder，用于 DecodeAll。
func unitZstdDecoder() *zstd.Decoder {
	unitDecoderOnce.Do(func() {
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderLowmem(true),
		)
		if err != nil {
			panic("store: create zstd decoder: " + err.Error())
		}
		unitDecoder = dec
	})
	return unitDecoder
}

// encodeUnit 压缩一个数据单元。
//
// 返回 codec=1 + zstd 字节（压缩收益 > 16B 时），或 codec=0 + raw 原样
// （压缩没有显著收益：压缩后字节数 >= len(raw)-16，含空/极小单元）。
// 调用方负责把 codec 与 data 一起写入 data_units（csize=len(data)）。
// data 可能与入参共享底层数组（codec=0 时代）。
func encodeUnit(raw []byte) (codec int, data []byte) {
	comp := unitZstdEncoder().EncodeAll(raw, nil)
	// 收益不足（含空输入：zstd 对空输入返回 0 字节，但 0 >= -16 仍判为
	// 无收益 → 保持 raw，语义最简单）时保持原样，避免小单元越压越大。
	if len(comp) >= len(raw)-unitCompressMinGain {
		return unitCodecRaw, raw
	}
	return unitCodecZstd, comp
}

// decodeUnit 解压一个数据单元，返回的字节与写入前完全一致。
// codec=0 原样返回（不拷贝）；codec=1 用包级共享 Decoder 的 DecodeAll。
func decodeUnit(codec int, data []byte) ([]byte, error) {
	switch codec {
	case unitCodecRaw:
		return data, nil
	case unitCodecZstd:
		out, err := unitZstdDecoder().DecodeAll(data, nil)
		if err != nil {
			return nil, fmt.Errorf("store: zstd decode unit: %w", err)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("store: unknown unit codec %d", codec)
	}
}

// hasUnitCodecColumns 探测 data_units 是否已有 codec/csize 列。
// schema 由 store.go migrate 增量添加；本函数只做防御（例如旧库/半迁移
// 状态），避免迁移查询直接报 SQL 错误刷屏。
func (s *Store) hasUnitCodecColumns() bool {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('data_units')
		WHERE name IN ('codec','csize')`).Scan(&n)
	return err == nil && n == 2
}

// MigrateUnitCompression 存量单元压缩迁移：把已有 data_units 行逐单元
// zstd 压缩，回填 codec/csize。
//
// 幂等 + 断点续跑：每批 500 行独立事务，处理过的行 csize>0 自然退出待办集
// （查询条件 codec=0 AND csize=0），进程中断后下次启动从剩余行继续。
// 全部处理完后写 schema_meta marker unit_zstd_v1=done，后续启动直接返回。
// 只压不删：size 列保持未压缩字节数；压缩比/统计口径由 store.go 计算。
//
// 注意：
//   - 空 data 单元没有压缩收益（csize 语义上就是 0），查询用 length(data)>0
//     排除，避免"处理完仍是 codec=0/csize=0"导致重复扫描。
//   - 编码在事务外做（压缩 CPU 不占写锁），事务内只做 UPDATE。
//   - 每批之间 sleep 10ms 让路在线写入（与 MigrateRequestBodies 一致）。
func (s *Store) MigrateUnitCompression() {
	var marker string
	_ = s.db.QueryRow(`SELECT value FROM schema_meta WHERE key=?`, unitCompressionMarker).Scan(&marker)
	if marker == "done" {
		return
	}
	if !s.hasUnitCodecColumns() {
		slog.Warn("unit compression migration skipped: data_units.codec/csize columns missing")
		return
	}

	start := time.Now()
	var (
		units       int64 // 已处理行数
		rawBytes    int64 // 未压缩字节合计
		storedBytes int64 // 落盘字节合计（压缩 + raw 兜底）
		zstdUnits   int64 // 落盘为 codec=1 的行数
		batches     int64
	)

	for {
		rows, err := s.db.Query(`SELECT hash, size, data FROM data_units
			WHERE codec=0 AND csize=0 AND length(data)>0
			LIMIT ?`, unitCompressBatch)
		if err != nil {
			slog.Warn("unit compression migration query", "err", err)
			return
		}
		type unitRow struct {
			hash []byte
			size int64
			data []byte
		}
		var batch []unitRow
		for rows.Next() {
			var r unitRow
			if err := rows.Scan(&r.hash, &r.size, &r.data); err != nil {
				slog.Warn("unit compression migration scan", "err", err)
				rows.Close()
				return
			}
			batch = append(batch, r)
		}
		if err := rows.Err(); err != nil {
			slog.Warn("unit compression migration rows", "err", err)
			rows.Close()
			return
		}
		rows.Close()
		if len(batch) == 0 {
			break
		}

		// 编码放在事务外：压缩是纯 CPU，不必持有写锁。
		type pendingUpdate struct {
			hash  []byte
			codec int
			csize int64
			data  []byte
		}
		updates := make([]pendingUpdate, 0, len(batch))
		for _, r := range batch {
			codec, enc := encodeUnit(r.data)
			updates = append(updates, pendingUpdate{
				hash: r.hash, codec: codec, csize: int64(len(enc)), data: enc,
			})
			rawBytes += int64(len(r.data))
			storedBytes += int64(len(enc))
			if codec == unitCodecZstd {
				zstdUnits++
			}
		}

		tx, err := s.db.Begin()
		if err != nil {
			slog.Warn("unit compression migration tx", "err", err)
			return
		}
		stmt, err := tx.Prepare(`UPDATE data_units SET codec=?, csize=?, data=? WHERE hash=?`)
		if err != nil {
			_ = tx.Rollback()
			slog.Warn("unit compression migration prepare", "err", err)
			return
		}
		var updated int64
		var execErr error
		for _, u := range updates {
			res, err := stmt.Exec(u.codec, u.csize, u.data, u.hash)
			if err != nil {
				execErr = err
				break
			}
			if n, err := res.RowsAffected(); err == nil {
				updated += n
			}
		}
		stmt.Close()
		if execErr != nil {
			_ = tx.Rollback()
			slog.Warn("unit compression migration update", "err", execErr)
			return // 本批未提交：断点留在本批之前，下次重试
		}
		if err := tx.Commit(); err != nil {
			slog.Warn("unit compression migration commit", "err", err)
			return
		}
		units += int64(len(batch))
		batches++
		if updated == 0 {
			// 理论上不会发生（csize 从 0 变成 len(data)>0）。防御死循环。
			slog.Warn("unit compression migration: batch made no progress",
				"batch_rows", len(batch))
			return
		}
		if batches%10 == 0 {
			slog.Info("unit compression migration progress",
				"units", units, "raw_bytes", rawBytes, "stored_bytes", storedBytes,
				"elapsed", time.Since(start).Round(time.Second))
		}
		time.Sleep(10 * time.Millisecond) // 让路在线写入
	}

	if _, err := s.db.Exec(`INSERT INTO schema_meta(key,value) VALUES(?, 'done')
		ON CONFLICT(key) DO UPDATE SET value='done'`, unitCompressionMarker); err != nil {
		slog.Warn("unit compression migration marker", "err", err)
		return // 下次启动重试（已处理行天然跳过）
	}
	ratio := 0.0
	if storedBytes > 0 {
		ratio = float64(rawBytes) / float64(storedBytes)
	}
	slog.Info("unit compression migration done",
		"units", units, "zstd_units", zstdUnits, "raw_units", units-zstdUnits,
		"raw_bytes", rawBytes, "stored_bytes", storedBytes,
		"ratio", fmt.Sprintf("%.2fx", ratio),
		"elapsed", time.Since(start).Round(time.Second),
		"hint", "可执行 sqlite3 data/relay.db 'VACUUM;' 回收磁盘空间")
}
