// Package web serves the monitoring dashboard as a single embedded page.
// Auth is enforced by the hub's admin API (bearer token); the page collects
// the token via prompt() and stores it in sessionStorage.
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed index.html
var pages embed.FS

// Handler serves the dashboard at "/". Mount it on the hub's mux last; the
// API routes are more specific and win in ServeMux.
func Handler(adminToken string) http.Handler {
	fsys, err := fs.Sub(pages, ".")
	if err != nil {
		panic(err)
	}
	return http.FileServerFS(fsys)
}
