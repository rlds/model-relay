package gateway

// T-17 回归：故障日志异步写入不得阻塞转发路径；队列有界、可冲刷、可关闭。

import (
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rlds/model-relay/store"
)

func newAsyncLogTestGateway(writer func(*store.FailureLog) error) *Gateway {
	g := &Gateway{
		log:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		failureLogCh:     make(chan *store.FailureLog, 8),
		failureLogStop:   make(chan struct{}),
		failureLogWriter: writer,
	}
	g.failureLogWG.Add(1)
	go g.failureLogWorker()
	return g
}

func TestAuditT17FailureLogWriteDoesNotBlock(t *testing.T) {
	var written atomic.Int64
	g := newAsyncLogTestGateway(func(*store.FailureLog) error {
		time.Sleep(50 * time.Millisecond) // 模拟慢 DB
		written.Add(1)
		return nil
	})
	defer g.Close()

	start := time.Now()
	for i := 0; i < 8; i++ {
		g.insertFailureLog(&store.FailureLog{RequestID: "r"})
	}
	elapsed := time.Since(start)
	if elapsed > 20*time.Millisecond {
		t.Fatalf("故障日志写入阻塞转发路径: 8 条耗时 %v（慢 writer 每条约 50ms）", elapsed)
	}
	if !g.FlushFailureLogs(3 * time.Second) {
		t.Fatalf("日志未在超时内冲刷完成，pending=%d", g.failureLogPending.Load())
	}
	if written.Load() != 8 {
		t.Fatalf("写入数量 = %d，期望 8", written.Load())
	}
}

func TestAuditT17FailureLogQueueBoundedAndDrops(t *testing.T) {
	release := make(chan struct{})
	g := newAsyncLogTestGateway(func(*store.FailureLog) error {
		<-release
		return nil
	})

	// 队列容量 8 + worker 占用 1：投递 200 条必须在队列满时丢弃而非阻塞。
	start := time.Now()
	for i := 0; i < 200; i++ {
		g.insertFailureLog(&store.FailureLog{RequestID: "r"})
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("队列满时投递阻塞: %v", elapsed)
	}
	if g.failureLogDropped.Load() == 0 {
		t.Fatal("队列满时应记录丢弃计数")
	}
	close(release)
	if !g.FlushFailureLogs(3 * time.Second) {
		t.Fatalf("冲刷超时，pending=%d", g.failureLogPending.Load())
	}
	g.Close()
}

func TestAuditT17CloseFlushesAndStops(t *testing.T) {
	var written atomic.Int64
	g := newAsyncLogTestGateway(func(*store.FailureLog) error {
		written.Add(1)
		return nil
	})
	for i := 0; i < 5; i++ {
		g.insertFailureLog(&store.FailureLog{})
	}
	g.Close()
	if written.Load() != 5 {
		t.Fatalf("Close 前应冲刷全部日志: written=%d", written.Load())
	}
	// Close 幂等
	g.Close()
}

// TestAuditT17InsertAfterCloseNoPanic 回归：热更新替换 gateway 时，旧 gateway
// 的 in-flight 请求可能仍记录失败日志；Close 后向已关闭 channel 发送会 panic。
func TestAuditT17InsertAfterCloseNoPanic(t *testing.T) {
	g := newAsyncLogTestGateway(func(*store.FailureLog) error { return nil })
	g.Close()
	// 必须安全丢弃，不能 panic。
	g.insertFailureLog(&store.FailureLog{RequestID: "after-close"})
	if g.failureLogPending.Load() != 0 {
		t.Fatalf("Close 后日志应被丢弃，pending=%d", g.failureLogPending.Load())
	}
}

// TestAuditT17ConcurrentInsertAndClose 并发 Close 与日志投递不能 panic / 数据竞争。
func TestAuditT17ConcurrentInsertAndClose(t *testing.T) {
	g := newAsyncLogTestGateway(func(*store.FailureLog) error { return nil })
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("insertFailureLog panic: %v", r)
				}
			}()
			for j := 0; j < 200; j++ {
				g.insertFailureLog(&store.FailureLog{RequestID: "race"})
			}
			done <- struct{}{}
		}()
	}
	// 等待部分投递后关闭，覆盖“投递与关闭并发”窗口。
	time.Sleep(2 * time.Millisecond)
	g.Close()
	for i := 0; i < 8; i++ {
		<-done
	}
	g.Close() // 幂等
}
