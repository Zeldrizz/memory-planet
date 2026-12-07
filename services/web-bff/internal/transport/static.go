package transport

import (
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
)

func (s *Server) static(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" || name == "verify" || name == "reset" || name == "admin" {
		name = "index.html"
	}
	if strings.Contains(name, "\\") || strings.HasPrefix(name, ".") || path.Clean(name) != name ||
		strings.Contains(name, "/.") {
		http.NotFound(w, r)
		return
	}
	if name != "index.html" && name != "planet.svg" && !strings.HasPrefix(name, "assets/") {
		http.NotFound(w, r)
		return
	}
	root, e := os.OpenRoot(s.Config.WebDir)
	if e != nil {
		http.NotFound(w, r)
		return
	}
	defer root.Close()
	f, e := root.Open(filepath.FromSlash(name))
	if e != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	info, e := f.Stat()
	if e != nil || !info.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	if strings.HasPrefix(name, "assets/") {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	}
	connect := []string{"'self'"}
	connect = append(connect, s.Config.ConnectOrigins...)
	w.Header().Set(
		"Content-Security-Policy",
		"default-src 'self'; "+
			"script-src 'self' 'wasm-unsafe-eval'; "+
			"style-src 'self' 'unsafe-inline'; "+
			"img-src 'self' data: blob:; font-src 'self'; "+
			"worker-src 'self' blob:; media-src 'self' blob:; "+
			"connect-src "+strings.Join(connect, " ")+"; "+
			"object-src 'none'; base-uri 'none'; "+
			"frame-ancestors 'none'; form-action 'self'",
	)
	http.ServeContent(w, r, name, info.ModTime(), f)
}
