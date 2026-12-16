package relay

import (
	"fmt"
	"net/http"
	"time"

	relayapi "github.com/rlds/model-relay/api"
)

// DataHandler 返回数据面 http.Handler；每次请求实时读取初始化状态。
//
// relay 初始化可能在路由注册之后异步完成，因此不能把 active/api 固化成
// 静态 handler（否则注册时未启用会永久 503）。
func (s *Service) DataHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.RLock()
		h := s.api
		active := s.active
		s.mu.RUnlock()
		if !active || h == nil {
			http.Error(w, "model relay disabled", http.StatusServiceUnavailable)
			return
		}
		h.Handler().ServeHTTP(w, r)
	})
}

// AdminHandler 返回管理面 handler；调用方必须已完成管理员鉴权。
func (s *Service) AdminHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.RLock()
		h := s.api
		active := s.active
		s.mu.RUnlock()
		if !active || h == nil {
			http.Error(w, "model relay admin disabled", http.StatusServiceUnavailable)
			return
		}
		h.Handler().ServeHTTP(w, r)
	})
}

// ServeAdmin 供 Gin AdminOnly 路由调用；调用方已完成管理员鉴权。
// 这里注入内部 relay admin key 并改写为 relay /admin/* 路径。
func (s *Service) ServeAdmin(w http.ResponseWriter, r *http.Request, subPath string) {
	s.mu.RLock()
	h := s.api
	active := s.active
	key := s.adminKey
	s.mu.RUnlock()
	if !active || h == nil {
		http.Error(w, "model relay admin disabled", http.StatusServiceUnavailable)
		return
	}
	path := "/admin" + subPath
	if subPath == "" || subPath == "/" {
		path = "/admin"
	}
	r2 := r.Clone(r.Context())
	r2.URL.Path = path
	r2.RequestURI = path
	r2.Header.Set("Authorization", "Bearer "+key)
	h.Handler().ServeHTTP(w, r2)
}

// Close 停止后台任务、冲刷故障日志并释放 store（仅关闭本 Service 打开的连接池）。
func (s *Service) Close() error {
	s.Stop()
	s.mu.Lock()
	gw := s.gw
	s.mu.Unlock()
	if gw != nil {
		gw.FlushFailureLogs(2 * time.Second)
		gw.Close()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st != nil {
		err := s.st.Close()
		s.st = nil
		s.gw = nil
		s.api = nil
		s.active = false
		return err
	}
	return nil
}

// Handler 返回数据面 + 管理面合并后的 handler（单机版使用；server 分别挂载
// DataHandler/AdminHandler）。未初始化时返回 503。
func (s *Service) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.RLock()
		h := s.api
		active := s.active
		s.mu.RUnlock()
		if !active || h == nil {
			http.Error(w, "model relay disabled", http.StatusServiceUnavailable)
			return
		}
		h.Handler().ServeHTTP(w, r)
	})
}

// ImportFromClaude 执行 ~/.claude 配置导入（单机版专用；未初始化报错）。
func (s *Service) ImportFromClaude(dir string) (*relayapi.ImportReport, error) {
	s.mu.RLock()
	h := s.api
	s.mu.RUnlock()
	if h == nil {
		return nil, fmt.Errorf("relay 未初始化")
	}
	return h.ImportFromClaude(dir)
}

// EnableClaudeImport 打开 ~/.claude 导入路由（单机版专用）。
func EnableClaudeImport() { relayapi.EnableClaudeImport() }

// SetWebUIHandler 安装内嵌管理台静态资源（单机版专用）。
func SetWebUIHandler(h http.Handler) { relayapi.SetWebUIHandler(h) }
