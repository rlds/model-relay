package api

import "net/http"

// SetWebUIHandler installs the embedded management UI handler (called by
// main when internal/webui/dist has been built).
func SetWebUIHandler(h http.Handler) {
	webuiHandler = func() http.Handler { return h }
}
