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
	"sync"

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

// 说明（MySQL 移植）：原 SQLite 的 MigrateUnitCompression 存量回填已移除。
// 新 relay 使用全新空库初始化（任务书 §4.4），所有写入单元在 storeRequestUnits
// 中即时压缩；不存在“旧行未压缩”的存量，不需要启动回填，也不执行 VACUUM
// /dbstat 等 SQLite 专有逻辑。历史 SQLite 数据不导入。
