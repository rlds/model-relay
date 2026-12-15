// Package httpclient 提供 Server 侧统一的 HTTP 客户端/Transport 工厂（T-13 / SRV-401、SRV-403、SRV-411）。
//
// 背景：MCP 代理、连接池、健康检查、工具同步等链路各自 new &http.Client{} 与
// &http.Transport{}，超时/连接复用/代理设置不一致，容易出现：
//   - 忘记设置超时的请求永久挂起；
//   - 每个组件独立 Transport，连接无法复用、空闲连接不回收；
//   - SSE 长连接与普通请求混用超时配置。
//
// 现在统一从本包构造：普通请求用 New/Default，流式（SSE）用 Streaming，
// 自定义需要（代理、自定义检查、禁 keep-alive）走 Options。
package httpclient

import (
	"net"
	"net/http"
	"sync"
	"time"
)

// Options 描述构造客户端的可选参数。零值 Options 等价于 Default() 的传输配置。
type Options struct {
	// Timeout 整个请求（含读取响应体）的超时；0 表示不设超时（流式场景请用 Streaming）。
	Timeout time.Duration
	// Transport 自定义 RoundTripper；为 nil 时使用共享 Transport。
	Transport http.RoundTripper
	// CheckRedirect 重定向策略；为 nil 时使用 net/http 默认策略。
	CheckRedirect func(req *http.Request, via []*http.Request) error
	// ResponseHeaderTimeout 自定义等待响应头的超时（0 表示沿用共享 Transport 配置）。
	ResponseHeaderTimeout time.Duration
	// DisableResponseHeaderTimeout 显式关闭共享 Transport 的响应头超时（克隆配置后置 0）。
	// 适用于非流式长生成链路：上游要在模型生成完成后才返回响应头，固定 10s 头超时
	// 会误杀正常请求；这类链路应改用 context/业务超时（如 model relay 的 TTFB guard）控制。
	DisableResponseHeaderTimeout bool
	// DisableKeepAlives 是否禁用长连接（外部探测等场景）。
	DisableKeepAlives bool
	// TLSHandshakeTimeout 自定义 TLS 握手超时（0 表示沿用共享配置）。
	TLSHandshakeTimeout time.Duration
	// MaxIdleConnsPerHost 自定义每主机空闲连接数（0 表示沿用共享配置）。
	MaxIdleConnsPerHost int
}

var (
	sharedOnce      sync.Once
	sharedTransport *http.Transport
)

// NewTransport 返回根据 Options 定制的 Transport；未定制时返回共享 Transport。
func NewTransport(opts Options) *http.Transport {
	if opts.Transport != nil {
		if tr, ok := opts.Transport.(*http.Transport); ok {
			return tr
		}
		return nil
	}
	base := sharedTransportOrDefault().Clone()
	if opts.DisableResponseHeaderTimeout {
		base.ResponseHeaderTimeout = 0
	} else if opts.ResponseHeaderTimeout > 0 {
		base.ResponseHeaderTimeout = opts.ResponseHeaderTimeout
	}
	if opts.TLSHandshakeTimeout > 0 {
		base.TLSHandshakeTimeout = opts.TLSHandshakeTimeout
	}
	if opts.MaxIdleConnsPerHost > 0 {
		base.MaxIdleConnsPerHost = opts.MaxIdleConnsPerHost
	}
	if opts.DisableKeepAlives {
		base.DisableKeepAlives = true
	}
	return base
}

// New 构造 HTTP 客户端（统一连接复用与超时口径）。
// 未定制传输参数时直接复用共享 Transport，保证跨组件连接池复用（T-13）。
func New(opts Options) *http.Client {
	client := &http.Client{Timeout: opts.Timeout}
	switch {
	case opts.Transport != nil:
		client.Transport = opts.Transport
	case opts.needsTransportClone():
		client.Transport = NewTransport(opts)
	default:
		client.Transport = sharedTransportOrDefault()
	}
	if opts.CheckRedirect != nil {
		client.CheckRedirect = opts.CheckRedirect
	}
	return client
}

// needsTransportClone 判断是否需要基于共享配置克隆 Transport。
func (o Options) needsTransportClone() bool {
	return o.ResponseHeaderTimeout > 0 || o.DisableResponseHeaderTimeout ||
		o.TLSHandshakeTimeout > 0 || o.MaxIdleConnsPerHost > 0 || o.DisableKeepAlives
}

// Default 返回共享的普通请求客户端（30s 超时、共享连接池）。
func Default() *http.Client {
	return New(Options{Timeout: 30 * time.Second})
}

// Streaming 返回流式（SSE）客户端：不设整体超时，但同样使用共享连接池。
// 读取方必须自行用 context 控制生命周期。
func Streaming() *http.Client {
	return New(Options{Timeout: 0})
}

// sharedTransportOrDefault 懒初始化共享 Transport（连接复用 + 合理超时）。
func sharedTransportOrDefault() *http.Transport {
	sharedOnce.Do(func() {
		sharedTransport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ResponseHeaderTimeout: 10 * time.Second,
		}
	})
	return sharedTransport
}
