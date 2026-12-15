// Package webui serves the embedded management UI (built from TypeScript
// sources in webui/ into dist/ by webui/build.mjs).
package webui

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed all:dist
var distFS embed.FS

// assetVersion 是资源内容指纹（app.js + style.css 的 sha256 前 12 位），
// 用作 index.html 中资源 URL 的 ?v= 参数：每次重新构建内容变化即换 URL，
// 彻底绕过浏览器对旧 app.js/style.css 的强缓存（否则会出现"更新了但页面
// 仍是旧样式"的假象）。
func assetVersion(sub fs.FS) string {
	h := sha256.New()
	for _, name := range []string{"app.js", "style.css"} {
		if b, err := fs.ReadFile(sub, name); err == nil {
			_, _ = h.Write(b)
		}
	}
	return hex.EncodeToString(h.Sum(nil))[:12]
}

// Handler serves the SPA under the given mount prefix (e.g. /admin/ui/).
// index.html is served for the bare prefix and as the fallback route so
// client-side routing works.
func Handler(prefix string) http.Handler {
	sub, err := fs.Sub(distFS, "dist")
	if err != nil {
		return http.NotFoundHandler()
	}
	version := assetVersion(sub)
	fileServer := http.StripPrefix(prefix, http.FileServer(http.FS(sub)))
	bare := strings.TrimSuffix(prefix, "/")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// /admin/ui → /admin/ui/ so relative asset URLs resolve correctly.
		if r.URL.Path == bare {
			http.Redirect(w, r, prefix, http.StatusPermanentRedirect)
			return
		}
		p := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, prefix), "/")
		if p == "" || p == "index.html" {
			serveIndex(w, r, sub, version)
			return
		}
		if _, err := fs.Stat(sub, p); err != nil {
			serveIndex(w, r, sub, version) // SPA fallback
			return
		}
		// 静态资源：no-store 强刷（管理台更新必须立即生效，避免旧资源缓存）
		w.Header().Set("Cache-Control", "no-store, max-age=0")
		fileServer.ServeHTTP(w, r)
	})
}

func serveIndex(w http.ResponseWriter, r *http.Request, sub fs.FS, version string) {
	data, err := fs.ReadFile(sub, "index.html")
	if err != nil {
		http.Error(w, "ui bundle missing (run webui/build.sh)", http.StatusNotFound)
		return
	}
	html := strings.ReplaceAll(string(data), "__ASSET_VER__", version)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store, max-age=0")
	_, _ = w.Write([]byte(html))
}
