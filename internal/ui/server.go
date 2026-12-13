package ui

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dnyoto/swarmfeed/internal/core"
)

const (
	DashboardVersion   = "0.4.0-dev"
	maxBlobPreviewSize = 256 * 1024 // 256 KB safe text preview cap (§6.3)
)

// ServerConfig configures the strictly read-only loopback dashboard server.
type ServerConfig struct {
	Port                int    // 0 = OS ephemeral free port (default)
	GlobalHome          string // defaults to core.GlobalHome()
	CwdDir              string
	ExtraSwarmPaths     []string
	ScanDirs            []string
	StaticDir           string // optional dev override; serves exact same CSP/auth/middleware
	TranscriptsEnabled  bool
	NativeMirrorEnabled bool
	ObserverOpts        ObserverOptions
	Token               string           // optional test override; random 256-bit base64url when empty
	Now                 func() time.Time // optional test clock
	OnFirstAuth         func()           // R4 hook: called once on first valid Bearer API request
}

// Server is the embedded read-only localhost HTTP server for `swarmctl ui`.
type Server struct {
	cfg           ServerConfig
	token         string
	cache         *SwarmCache
	staticFS      fs.FS
	httpServer    *http.Server
	listener      net.Listener
	boundAddr     string
	firstAuthMu   sync.Mutex
	firstAuthDone bool
	onFirstAuth   func()
}

func generateLaunchToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

// NewServer constructs a configured read-only dashboard server without starting its listener yet.
func NewServer(cfg ServerConfig) (*Server, error) {
	tok := strings.TrimSpace(cfg.Token)
	if tok == "" {
		var err error
		tok, err = generateLaunchToken()
		if err != nil {
			return nil, fmt.Errorf("generate launch token: %w", err)
		}
	}
	obsOpts := cfg.ObserverOpts
	obsOpts.TranscriptsEnabled = cfg.TranscriptsEnabled

	cache, err := NewSwarmCache(CacheConfig{
		GlobalHome:          cfg.GlobalHome,
		CwdDir:              cfg.CwdDir,
		ExtraSwarmPaths:     cfg.ExtraSwarmPaths,
		ScanDirs:            cfg.ScanDirs,
		NativeMirrorEnabled: cfg.NativeMirrorEnabled,
		ObserverOpts:        obsOpts,
		Now:                 cfg.Now,
	})
	if err != nil {
		return nil, err
	}

	var staticFS fs.FS
	if strings.TrimSpace(cfg.StaticDir) != "" {
		absDir, err := filepath.Abs(cfg.StaticDir)
		if err != nil {
			return nil, fmt.Errorf("resolve --static-dir: %w", err)
		}
		st, err := os.Stat(absDir)
		if err != nil || !st.IsDir() {
			return nil, fmt.Errorf("--static-dir %q is not an accessible directory", cfg.StaticDir)
		}
		staticFS = os.DirFS(absDir)
	} else {
		staticFS = defaultStaticFS()
	}

	s := &Server{
		cfg:         cfg,
		token:       tok,
		cache:       cache,
		staticFS:    staticFS,
		onFirstAuth: cfg.OnFirstAuth,
	}

	mux := http.NewServeMux()
	// Authenticated read-only JSON API routes (strictly GET + Authorization: Bearer + Cache-Control: no-store).
	mux.HandleFunc("/api/health", s.requireBearerAuth(s.handleHealth))
	mux.HandleFunc("/api/swarms", s.requireBearerAuth(s.handleSwarms))
	mux.HandleFunc("/api/swarms/", s.requireBearerAuth(s.handleSwarmSubroutes))
	mux.HandleFunc("/api/", s.requireBearerAuth(func(w http.ResponseWriter, r *http.Request) {
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "unknown API endpoint")
	}))

	// Public static SPA assets (contains zero swarm data and zero secrets — N1).
	mux.HandleFunc("/", s.handleStatic)

	s.httpServer = &http.Server{
		Handler:           s.securityMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return s, nil
}

// Start binds strictly to IPv4 loopback 127.0.0.1:<port> and starts serving in a goroutine.
func (s *Server) Start() error {
	addr := fmt.Sprintf("127.0.0.1:%d", s.cfg.Port)
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	s.listener = ln
	s.boundAddr = ln.Addr().String()
	go func() {
		_ = s.httpServer.Serve(ln)
	}()
	return nil
}

// Addr returns the exact bound host:port (e.g. 127.0.0.1:54321).
func (s *Server) Addr() string {
	return s.boundAddr
}

// LaunchURL returns the fragment-tokenized URL (fragment never sent over HTTP or Referer — N1).
func (s *Server) LaunchURL() string {
	return fmt.Sprintf("http://%s/#token=%s", s.boundAddr, s.token)
}

// Token returns the server's per-launch secret bearer token.
func (s *Server) Token() string {
	return s.token
}

// SetOnFirstAuth registers a callback invoked once upon the first authenticated API request (R4, Item 5).
// Thread-safe against concurrent HTTP requests; if the first auth already occurred, invokes fn immediately.
func (s *Server) SetOnFirstAuth(fn func()) {
	s.firstAuthMu.Lock()
	already := s.firstAuthDone
	s.onFirstAuth = fn
	s.firstAuthMu.Unlock()
	if already && fn != nil {
		fn()
	}
}

// Handler returns the root http.Handler (useful for httptest unit tests with explicit boundAddr).
func (s *Server) Handler(boundHostPort string) http.Handler {
	if boundHostPort != "" {
		s.boundAddr = boundHostPort
	}
	return s.httpServer.Handler
}

// Shutdown cleanly drains in-flight HTTP requests and closes the listener.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpServer == nil {
		return nil
	}
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) expectedHost() string {
	return s.boundAddr
}

func (s *Server) notifyFirstAuth() {
	s.firstAuthMu.Lock()
	if s.firstAuthDone {
		s.firstAuthMu.Unlock()
		return
	}
	s.firstAuthDone = true
	fn := s.onFirstAuth
	s.firstAuthMu.Unlock()
	if fn != nil {
		fn()
	}
}

// --- API Handlers ---

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	now := core.NowUTC()
	if s.cfg.Now != nil {
		now = s.cfg.Now()
	}
	writeJSON(w, r, http.StatusOK, map[string]any{
		"server_time":    core.FormatTime(now),
		"version":        DashboardVersion,
		"protocol":       "swarmfeed/0.3",
		"schema_version": core.SchemaVersion,
		"capabilities": map[string]any{
			"read_only":     true,
			"interactive":   false,
			"transcripts":   s.cfg.TranscriptsEnabled,
			"native_mirror": s.cfg.NativeMirrorEnabled,
		},
	})
}

func (s *Server) handleSwarms(w http.ResponseWriter, r *http.Request) {
	ov, etag := s.cache.GetOverview(r.Context())
	quoted := `"` + etag + `"`
	w.Header().Set("ETag", quoted)
	if etagMatches(r.Header.Get("If-None-Match"), quoted) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	writeJSON(w, r, http.StatusOK, ov)
}

func (s *Server) handleSwarmSubroutes(w http.ResponseWriter, r *http.Request) {
	// Path after /api/swarms/ -> {id}/<resource>[/...]
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/swarms/")
	parts := strings.Split(trimmed, "/")
	if len(parts) < 2 || !core.ValidSwarmIDRe.MatchString(parts[0]) {
		writeAPIError(w, http.StatusNotFound, "SWARM_NOT_FOUND", "invalid or unknown swarm id")
		return
	}
	swarmID := parts[0]
	resource := parts[1]

	switch {
	case resource == "snapshot" && len(parts) == 2:
		snap, etag, err := s.cache.GetSnapshot(r.Context(), swarmID)
		if err != nil {
			writeProtoOrInternalErr(w, err)
			return
		}
		quoted := `"` + etag + `"`
		w.Header().Set("ETag", quoted)
		if etagMatches(r.Header.Get("If-None-Match"), quoted) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		writeJSON(w, r, http.StatusOK, snap)

	case resource == "jobs" && len(parts) == 3:
		entry, ok := s.cache.ResolveEntry(swarmID)
		if !ok {
			writeAPIError(w, http.StatusNotFound, "SWARM_NOT_FOUND", swarmID)
			return
		}
		detail, err := core.ReadJobDetail(r.Context(), entry.DBPath, parts[2])
		if err != nil {
			writeProtoOrInternalErr(w, err)
			return
		}
		RedactJobDetail(detail)
		writeJSON(w, r, http.StatusOK, detail)

	case resource == "agents" && len(parts) == 4 && parts[3] == "inbox":
		entry, ok := s.cache.ResolveEntry(swarmID)
		if !ok {
			writeAPIError(w, http.StatusNotFound, "SWARM_NOT_FOUND", swarmID)
			return
		}
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		page, err := core.ReadAgentInbox(r.Context(), entry.DBPath, parts[2], q.Get("lane"), q.Get("cursor"), limit)
		if err != nil {
			writeProtoOrInternalErr(w, err)
			return
		}
		RedactInboxPage(page)
		writeJSON(w, r, http.StatusOK, page)

	case resource == "posts" && len(parts) == 2:
		entry, ok := s.cache.ResolveEntry(swarmID)
		if !ok {
			writeAPIError(w, http.StatusNotFound, "SWARM_NOT_FOUND", swarmID)
			return
		}
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		page, err := core.ReadPostsPage(r.Context(), entry.DBPath, q.Get("thread_id"), q.Get("job_id"), q.Get("kind"), q.Get("cursor"), limit)
		if err != nil {
			writeProtoOrInternalErr(w, err)
			return
		}
		RedactPostsPage(page)
		writeJSON(w, r, http.StatusOK, page)

	case resource == "blobs" && len(parts) == 3:
		s.handleBlob(w, r, swarmID, parts[2])

	case resource == "subagents" && len(parts) == 4 && parts[3] == "transcript":
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		page, err := s.cache.ReadTranscript(r.Context(), swarmID, parts[2], q.Get("cursor"), limit)
		if err != nil {
			writeProtoOrInternalErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, page)

	default:
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "unknown swarm resource")
	}
}

func (s *Server) handleBlob(w http.ResponseWriter, r *http.Request, swarmID, blobRef string) {
	entry, ok := s.cache.ResolveEntry(swarmID)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "SWARM_NOT_FOUND", swarmID)
		return
	}
	hashHex := strings.TrimPrefix(strings.TrimSpace(blobRef), "blob:sha256:")
	if len(hashHex) != 64 {
		writeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REF", "expected blob:sha256:<64-lowercase-hex>")
		return
	}
	for _, c := range hashHex {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			writeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REF", "invalid sha256 hex")
			return
		}
	}

	blobsRoot := filepath.Join(filepath.FromSlash(entry.SwarmHome), "blobs")
	blobPath := filepath.Join(blobsRoot, hashHex)
	if !isPathInsideRoot(blobPath, blobsRoot) {
		writeAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found: "+blobRef)
		return
	}
	f, err := os.Open(blobPath)
	if os.IsNotExist(err) {
		writeAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found: "+blobRef)
		return
	}
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "BLOB_READ_ERROR", err.Error())
		return
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "BLOB_READ_ERROR", err.Error())
		return
	}
	if st.IsDir() {
		writeAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found: "+blobRef)
		return
	}
	totalSize := st.Size()

	// Sole explicit redaction exemption: binary download (?download=1 -> application/octet-stream, streamed directly per R5/Item 2/H3).
	if r.URL.Query().Get("download") == "1" {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="blob-sha256-%s.bin"`, hashHex[:16]))
		w.Header().Set("X-Swarm-Blob-Size", strconv.FormatInt(totalSize, 10))
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, f)
		return
	}

	// Default safe preview: bounded read (<= 256 KB + 4 bytes, Item 2), strictly UTF-8 text/plain, redacted, NEVER HTML/SVG!
	previewBytes, err := io.ReadAll(io.LimitReader(f, maxBlobPreviewSize+4))
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "BLOB_READ_ERROR", err.Error())
		return
	}
	truncated := totalSize > maxBlobPreviewSize || len(previewBytes) > maxBlobPreviewSize
	if len(previewBytes) > maxBlobPreviewSize {
		previewBytes = previewBytes[:maxBlobPreviewSize]
		// Trim trailing incomplete UTF-8 sequence (at most 3 bytes) if sliced mid-rune.
		for trimmed := 0; trimmed < 3 && len(previewBytes) > 0 && !utf8.Valid(previewBytes); trimmed++ {
			previewBytes = previewBytes[:len(previewBytes)-1]
		}
	}
	if !utf8.Valid(previewBytes) || bytes.IndexByte(previewBytes, 0) >= 0 {
		writeAPIError(w, http.StatusUnsupportedMediaType, "BINARY_BLOB", "binary blob cannot be previewed as text; request with ?download=1")
		return
	}
	redText, wasRed := RedactText(string(previewBytes))
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Swarm-Blob-Size", strconv.FormatInt(totalSize, 10))
	w.Header().Set("X-Swarm-Truncated", strconv.FormatBool(truncated))
	w.Header().Set("X-Swarm-Redacted", strconv.FormatBool(wasRed))
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, redText)
}

func (s *Server) handleStatic(w http.ResponseWriter, r *http.Request) {
	clean := path.Clean("/" + r.URL.Path)
	if clean == "/" {
		clean = "/index.html"
	}
	rel := strings.TrimPrefix(clean, "/")
	if rel == "" || strings.Contains(rel, "..") {
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "asset not found")
		return
	}

	f, err := s.staticFS.Open(rel)
	if err != nil {
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "asset not found")
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.IsDir() {
		writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "asset not found")
		return
	}
	data, err := io.ReadAll(f)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "STATIC_READ_ERROR", "failed reading asset")
		return
	}

	switch strings.ToLower(path.Ext(rel)) {
	case ".html":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
	case ".js", ".mjs":
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
	case ".css":
		w.Header().Set("Content-Type", "text/css; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
	case ".svg":
		w.Header().Set("Content-Type", "image/svg+xml")
		w.Header().Set("Cache-Control", "no-cache")
	case ".json":
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
	default:
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func etagMatches(ifNoneMatch, currentQuoted string) bool {
	if strings.TrimSpace(ifNoneMatch) == "" {
		return false
	}
	for _, part := range strings.Split(ifNoneMatch, ",") {
		cand := strings.TrimSpace(part)
		cand = strings.TrimPrefix(cand, "W/")
		if cand == "*" || cand == currentQuoted {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "JSON_ENCODE_ERROR", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if len(raw) >= 1024 && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Add("Vary", "Accept-Encoding")
		w.WriteHeader(status)
		gz := gzip.NewWriter(w)
		_, _ = gz.Write(raw)
		_ = gz.Close()
		return
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeProtoOrInternalErr(w http.ResponseWriter, err error) {
	var pe *core.ProtocolError
	if errors.As(err, &pe) {
		code := pe.Code
		if code < 400 || code > 599 {
			code = http.StatusInternalServerError
		}
		writeAPIError(w, code, pe.Reason, pe.Message)
		return
	}
	writeAPIError(w, http.StatusInternalServerError, "INTERNAL_ERROR", err.Error())
}
