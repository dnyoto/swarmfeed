package ui

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func setupTestServer(t *testing.T, transcriptsEnabled bool, staticDir string, nowFn func() time.Time) (*Server, string, string, *core.Store) {
	t.Helper()
	ctx := context.Background()
	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")
	gHome := t.TempDir()

	st, err := core.Open(core.OpenOptions{SwarmHome: sh, AutoInit: true, Now: nowFn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := st.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "orch-1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
		Model: core.ModelInfo{Provider: "anthropic", Name: "opus"},
		Role:  &core.RoleSpec{Source: core.RoleHumanDefined, Title: "Backend sk-ant-secret1234567890123456", Tags: []string{"backend"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.BoardPost(ctx, core.BoardPostRequest{
		RequestID: "p-1", AuthorID: "orch-1", Kind: core.KindFinding,
		Summary: "Found <script>alert(1)</script>", Body: "Token Bearer abcdefghijklmnopqrstuvwxyz12345",
	}); err != nil {
		t.Fatal(err)
	}
	blobRes, err := st.BlobPut([]byte("<html><script>alert('xss')</script> key=sk-ant-blobsecret1234567890123456</html>"), "text/html")
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(ServerConfig{
		Port:                0,
		GlobalHome:          gHome,
		ExtraSwarmPaths:     []string{ws},
		StaticDir:           staticDir,
		TranscriptsEnabled:  transcriptsEnabled,
		NativeMirrorEnabled: true,
		Now:                 nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	swarmID := core.SwarmIDForDB(st.DBPath)
	return srv, swarmID, blobRes.BlobRef, st
}

func TestSecurity_Auth_Host_Origin_SecFetch_Methods_Headers_And_ZeroCookies(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	srv, swarmID, blobRef, _ := setupTestServer(t, true, "", func() time.Time { return t0 })

	var firstAuthCalls atomic.Int32
	srv.SetOnFirstAuth(func() { firstAuthCalls.Add(1) })
	hostPort := "127.0.0.1:54321"
	h := srv.Handler(hostPort)

	doReq := func(method, target, host, origin, sfs, auth, ifNoneMatch string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://"+host+target, nil)
		req.Host = host
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		if sfs != "" {
			req.Header.Set("Sec-Fetch-Site", sfs)
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if ifNoneMatch != "" {
			req.Header.Set("If-None-Match", ifNoneMatch)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Public static GET / works with strict CSP, nosniff, ZERO Set-Cookie, ZERO CORS.
	rStatic := doReq("GET", "/", hostPort, "", "none", "", "")
	if rStatic.Code != http.StatusOK {
		t.Fatalf("GET / expected 200, got %d", rStatic.Code)
	}
	if rStatic.Header().Get("Set-Cookie") != "" || rStatic.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("N1 violation: static response emitted Set-Cookie or ACAO header")
	}
	if rStatic.Header().Get("Content-Security-Policy") != dashboardCSP || rStatic.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing security headers on /: %+v", rStatic.Header())
	}

	// 2. Unauthenticated non-browser requests to EVERY /api/* route MUST return 401!
	for _, ep := range []string{
		"/api/health",
		"/api/swarms",
		"/api/swarms/" + swarmID + "/snapshot",
		"/api/swarms/" + swarmID + "/posts",
		"/api/swarms/" + swarmID + "/blobs/" + blobRef,
		"/api/swarms/" + swarmID + "/subagents/native:claude:abc/transcript",
	} {
		rec := doReq("GET", ep, hostPort, "", "", "", "")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("D1/N1 violation: unauthenticated GET %s returned %d (want 401)", ep, rec.Code)
		}
		if rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("R3 violation: missing Cache-Control: no-store on %s", ep)
		}
		if rec.Header().Get("Set-Cookie") != "" {
			t.Fatalf("N1 violation: Set-Cookie emitted on %s", ep)
		}
		var env apiErrorEnvelope
		if json.Unmarshal(rec.Body.Bytes(), &env) != nil || env.Error.Code != "UNAUTHORIZED" || env.ServerTime == "" {
			t.Fatalf("expected uniform error envelope with server_time on %s, got %s", ep, rec.Body.String())
		}
	}
	if firstAuthCalls.Load() != 0 {
		t.Fatalf("OnFirstAuth fired on unauthenticated requests!")
	}

	authHdr := "Bearer " + srv.Token()

	// 3. DNS rebinding spoofed Host header -> 403 FORBIDDEN_HOST!
	for _, badHost := range []string{"evil.com:54321", "localhost:54321", "127.0.0.1:9999"} {
		rec := doReq("GET", "/api/swarms", badHost, "", "", authHdr, "")
		if rec.Code != http.StatusForbidden {
			t.Fatalf("DNS rebinding: Host %q returned %d (want 403)", badHost, rec.Code)
		}
	}

	// 4. Cross-origin Origin or Sec-Fetch-Site -> 403!
	if rec := doReq("GET", "/api/swarms", hostPort, "http://evil.com", "cross-site", authHdr, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin Origin returned %d (want 403)", rec.Code)
	}
	if rec := doReq("GET", "/api/swarms", hostPort, "", "cross-site", authHdr, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("Sec-Fetch-Site: cross-site returned %d (want 403)", rec.Code)
	}

	// 4b. Top-level document navigation from file:// redirect (`swarmctl ui --open`) sends
	// Sec-Fetch-Site: cross-site + Sec-Fetch-Mode: navigate + Sec-Fetch-Dest: document.
	// Static GET / MUST succeed (200), while /api/* and iframe/script subresources MUST stay 403!
	doFetchNav := func(target, mode, dest, auth string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "http://"+hostPort+target, nil)
		req.Host = hostPort
		req.Header.Set("Sec-Fetch-Site", "cross-site")
		req.Header.Set("Sec-Fetch-Mode", mode)
		req.Header.Set("Sec-Fetch-Dest", dest)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if rec := doFetchNav("/", "navigate", "document", ""); rec.Code != http.StatusOK {
		t.Fatalf("--open file:// top-level navigation to / expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doFetchNav("/api/health", "navigate", "document", authHdr); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-site navigation to /api/health MUST stay 403, got %d", rec.Code)
	}
	if rec := doFetchNav("/", "navigate", "iframe", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-site iframe navigation to / MUST stay 403, got %d", rec.Code)
	}
	if rec := doFetchNav("/js/main.js", "no-cors", "script", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-site script load of /js/main.js MUST stay 403, got %d", rec.Code)
	}

	// 5. Write HTTP methods -> 405 METHOD_NOT_ALLOWED!
	for _, m := range []string{"POST", "PUT", "DELETE", "PATCH"} {
		if rec := doReq(m, "/api/swarms", hostPort, "", "same-origin", authHdr, ""); rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("method %s returned %d (want 405)", m, rec.Code)
		}
	}

	// 6. Authenticated GET /api/health fires OnFirstAuth ONCE, sets no-store, returns capabilities + server_time.
	rHealth := doReq("GET", "/api/health", hostPort, "http://"+hostPort, "same-origin", authHdr, "")
	if rHealth.Code != http.StatusOK || rHealth.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("GET /api/health failed: code=%d hdr=%+v", rHealth.Code, rHealth.Header())
	}
	if firstAuthCalls.Load() != 1 {
		t.Fatalf("R4: expected OnFirstAuth called once, got %d", firstAuthCalls.Load())
	}
	_ = doReq("GET", "/api/health", hostPort, "", "", authHdr, "")
	if firstAuthCalls.Load() != 1 {
		t.Fatalf("R4: expected OnFirstAuth still 1 after second call, got %d", firstAuthCalls.Load())
	}

	// 7. HTML XSS blob MUST be served as text/plain; charset=utf-8 + nosniff + redacted!
	rBlob := doReq("GET", "/api/swarms/"+swarmID+"/blobs/"+blobRef, hostPort, "", "same-origin", authHdr, "")
	if rBlob.Code != http.StatusOK || rBlob.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Fatalf("blob preview unsafe Content-Type: code=%d ct=%q", rBlob.Code, rBlob.Header().Get("Content-Type"))
	}
	if strings.Contains(rBlob.Body.String(), "sk-ant-blobsecret") || rBlob.Header().Get("X-Swarm-Redacted") != "true" {
		t.Fatalf("expected blob preview redacted, got hdr=%q body=%q", rBlob.Header().Get("X-Swarm-Redacted"), rBlob.Body.String())
	}
	// Download mode returns application/octet-stream + Content-Disposition: attachment (H3).
	rBlobDL := doReq("GET", "/api/swarms/"+swarmID+"/blobs/"+blobRef+"?download=1", hostPort, "", "same-origin", authHdr, "")
	if rBlobDL.Code != http.StatusOK || rBlobDL.Header().Get("Content-Type") != "application/octet-stream" ||
		!strings.HasPrefix(rBlobDL.Header().Get("Content-Disposition"), "attachment;") {
		t.Fatalf("blob download expected application/octet-stream + Content-Disposition: attachment, got code=%d ct=%q cd=%q",
			rBlobDL.Code, rBlobDL.Header().Get("Content-Type"), rBlobDL.Header().Get("Content-Disposition"))
	}
	// Path traversal in blob ref rejected (400 or 404 — never 200!).
	if rTrav := doReq("GET", "/api/swarms/"+swarmID+"/blobs/..%2F..%2Fswarm.db", hostPort, "", "", authHdr, ""); rTrav.Code != http.StatusBadRequest && rTrav.Code != http.StatusNotFound {
		t.Fatalf("blob path traversal expected 400 or 404, got %d", rTrav.Code)
	}
	if rBadRef := doReq("GET", "/api/swarms/"+swarmID+"/blobs/not-a-valid-sha256", hostPort, "", "", authHdr, ""); rBadRef.Code != http.StatusBadRequest {
		t.Fatalf("invalid blob ref expected 400, got %d", rBadRef.Code)
	}
	// S3: BLOB_NOT_FOUND message is human-readable ("blob not found: ...").
	missingRef := "blob:sha256:" + strings.Repeat("0", 64)
	rMissBlob := doReq("GET", "/api/swarms/"+swarmID+"/blobs/"+missingRef, hostPort, "", "", authHdr, "")
	if rMissBlob.Code != http.StatusNotFound || !strings.Contains(rMissBlob.Body.String(), "blob not found: "+missingRef) {
		t.Fatalf("S3: expected readable BLOB_NOT_FOUND message, got code=%d body=%s", rMissBlob.Code, rMissBlob.Body.String())
	}

	// Item 7.1: Token in query string (?token=...) MUST be rejected with 401!
	rQueryTok := doReq("GET", "/api/swarms?token="+srv.Token(), hostPort, "", "same-origin", "", "")
	if rQueryTok.Code != http.StatusUnauthorized {
		t.Fatalf("Item 7.1: ?token= query param must be rejected 401, got %d", rQueryTok.Code)
	}

	// Item 7.2: Origin: null MUST be rejected with 403!
	rNullOrigin := doReq("GET", "/api/swarms", hostPort, "null", "same-origin", authHdr, "")
	if rNullOrigin.Code != http.StatusForbidden {
		t.Fatalf("Item 7.2: Origin: null must be rejected 403, got %d", rNullOrigin.Code)
	}

	// Item 7.3: Security headers MUST be present on ALL error responses (401/403/404/405), with zero Set-Cookie!
	errCases := []struct {
		name string
		rec  *httptest.ResponseRecorder
		want int
	}{
		{"401", rQueryTok, http.StatusUnauthorized},
		{"403", rNullOrigin, http.StatusForbidden},
		{"404", doReq("GET", "/api/nonexistent", hostPort, "", "same-origin", authHdr, ""), http.StatusNotFound},
		{"405", doReq("POST", "/api/swarms", hostPort, "", "same-origin", authHdr, ""), http.StatusMethodNotAllowed},
	}
	for _, tc := range errCases {
		if tc.rec.Code != tc.want {
			t.Fatalf("Item 7.3 %s: got status %d want %d", tc.name, tc.rec.Code, tc.want)
		}
		if tc.rec.Header().Get("Content-Security-Policy") != dashboardCSP {
			t.Fatalf("Item 7.3 %s: missing CSP header", tc.name)
		}
		if tc.rec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("Item 7.3 %s: missing nosniff header", tc.name)
		}
		if tc.rec.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("Item 7.3 %s: missing Referrer-Policy header", tc.name)
		}
		if tc.rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("Item 7.3 %s: missing Cache-Control: no-store header", tc.name)
		}
		if tc.rec.Header().Get("Set-Cookie") != "" {
			t.Fatalf("Item 7.3 %s: Set-Cookie must never be set", tc.name)
		}
	}
}

func TestSecurity_StaticDirTraversal_CrossSwarmIsolation_And_BoundedBlobs(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return t0 }

	// Item 7.4: Create a sibling secret.txt right next to staticDir; traversal must NEVER read it!
	parentDir := t.TempDir()
	staticDir := filepath.Join(parentDir, "static")
	if err := os.MkdirAll(staticDir, 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(parentDir, "secret.txt"), []byte("TOP_SECRET_SIBLING"), 0o600)
	_ = os.WriteFile(filepath.Join(staticDir, "index.html"), []byte("<!doctype html><body>ok</body>"), 0o600)

	// Setup TWO isolated swarms A and B, with a native subagent belonging ONLY to swarm A.
	wsA := filepath.Join(t.TempDir(), "swarm-a")
	wsB := filepath.Join(t.TempDir(), "swarm-b")
	_ = os.MkdirAll(wsA, 0o700)
	_ = os.MkdirAll(wsB, 0o700)
	stA, err := core.Open(core.OpenOptions{SwarmHome: filepath.Join(wsA, ".swarm"), AutoInit: true, Now: nowFn})
	if err != nil {
		t.Fatal(err)
	}
	defer stA.Close()
	stB, err := core.Open(core.OpenOptions{SwarmHome: filepath.Join(wsB, ".swarm"), AutoInit: true, Now: nowFn})
	if err != nil {
		t.Fatal(err)
	}
	defer stB.Close()

	sessionA := "aaaaaaaa-1111-2222-3333-444444444444"
	projectsRoot := t.TempDir()
	subDirA := filepath.Join(projectsRoot, encodeClaudeProjectDir(wsA), sessionA, "subagents")
	_ = os.MkdirAll(subDirA, 0o700)
	_ = os.WriteFile(filepath.Join(subDirA, "agent-onlya.meta.json"), []byte(`{"agentType":"Explore","description":"Only A","finished":true}`), 0o600)
	_ = os.WriteFile(filepath.Join(subDirA, "agent-onlya.jsonl"), []byte(`{"type":"user","cwd":`+mustJSONStr(wsA)+`,"timestamp":"2026-12-13T21:59:00Z","message":{"role":"user","content":"Secret in A"}}`+"\n"), 0o600)

	if _, err := stA.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "orch-a", Profile: "pa", SessionID: "sa", CLIHarness: "claude-code",
		ResumeHandle: &core.ResumeHandle{Harness: "claude-code", SessionRef: sessionA},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := stB.AgentRegister(ctx, core.AgentRegisterRequest{
		AgentID: "orch-b", Profile: "pb", SessionID: "sb", CLIHarness: "claude-code",
	}); err != nil {
		t.Fatal(err)
	}

	// Store both an oversized >256KB text blob and a binary blob in swarm A (Item 2).
	bigText := bytes.Repeat([]byte("A"), maxBlobPreviewSize+5000)
	bigBlob, err := stA.BlobPut(bigText, "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	binBlob, err := stA.BlobPut([]byte{0x89, 'P', 'N', 'G', 0x00, 0xff, 0xfe}, "image/png")
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(ServerConfig{
		GlobalHome:          t.TempDir(),
		ExtraSwarmPaths:     []string{wsA, wsB},
		StaticDir:           staticDir,
		TranscriptsEnabled:  true,
		NativeMirrorEnabled: true,
		ObserverOpts:        ObserverOptions{ClaudeProjectsRoot: projectsRoot},
		Now:                 nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	hostPort := "127.0.0.1:54322"
	h := srv.Handler(hostPort)
	auth := "Bearer " + srv.Token()
	idA := core.SwarmIDForDB(stA.DBPath)
	idB := core.SwarmIDForDB(stB.DBPath)

	doReq := func(target, ifNoneMatch string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "http://"+hostPort+target, nil)
		req.Host = hostPort
		req.Header.Set("Authorization", auth)
		if ifNoneMatch != "" {
			req.Header.Set("If-None-Match", ifNoneMatch)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Item 7.4: --static-dir path traversal attempts MUST return 404 and never expose secret.txt!
	for _, trav := range []string{"/%2e%2e/secret.txt", "/../secret.txt", "/..%5csecret.txt"} {
		rec := doReq(trav, "")
		if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "TOP_SECRET_SIBLING") {
			t.Fatalf("Item 7.4 traversal %q leaked or did not 404: code=%d body=%q", trav, rec.Code, rec.Body.String())
		}
	}

	// Prime swarm A snapshot & get ETagA.
	recA := doReq("/api/swarms/"+idA+"/snapshot", "")
	if recA.Code != http.StatusOK {
		t.Fatalf("snapshot A failed: %d", recA.Code)
	}
	etagA := recA.Header().Get("ETag")

	// Item 7.5: Swarm A's subagent transcript works on A, MUST return 404 on swarm B!
	recTrA := doReq("/api/swarms/"+idA+"/subagents/native:claude:onlya/transcript", "")
	if recTrA.Code != http.StatusOK {
		t.Fatalf("expected 200 for subagent in own swarm A, got %d: %s", recTrA.Code, recTrA.Body.String())
	}
	recTrB := doReq("/api/swarms/"+idB+"/subagents/native:claude:onlya/transcript", "")
	if recTrB.Code != http.StatusNotFound {
		t.Fatalf("Item 7.5 cross-swarm transcript leak: expected 404 on swarm B, got %d", recTrB.Code)
	}

	// Item 7.6: Swarm A's ETag sent via If-None-Match to swarm B MUST return 200 (never 304)!
	recB := doReq("/api/swarms/"+idB+"/snapshot", etagA)
	if recB.Code != http.StatusOK || recB.Header().Get("ETag") == etagA {
		t.Fatalf("Item 7.6 cross-swarm ETag collision: status=%d etagA=%q etagB=%q", recB.Code, etagA, recB.Header().Get("ETag"))
	}

	// Item 2: Bounded blob preview caps at 256 KB while reporting full size, and binary returns 415.
	recBig := doReq("/api/swarms/"+idA+"/blobs/"+bigBlob.BlobRef, "")
	if recBig.Code != http.StatusOK || recBig.Header().Get("X-Swarm-Truncated") != "true" ||
		recBig.Header().Get("X-Swarm-Blob-Size") != fmt.Sprintf("%d", len(bigText)) ||
		recBig.Body.Len() != maxBlobPreviewSize {
		t.Fatalf("Item 2 big blob preview wrong: code=%d trunc=%q size=%q bodyLen=%d",
			recBig.Code, recBig.Header().Get("X-Swarm-Truncated"), recBig.Header().Get("X-Swarm-Blob-Size"), recBig.Body.Len())
	}
	recBin := doReq("/api/swarms/"+idA+"/blobs/"+binBlob.BlobRef, "")
	if recBin.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for binary blob preview, got %d", recBin.Code)
	}
	recBinDL := doReq("/api/swarms/"+idA+"/blobs/"+binBlob.BlobRef+"?download=1", "")
	if recBinDL.Code != http.StatusOK || recBinDL.Body.Len() != 7 {
		t.Fatalf("expected 200 streaming download for binary blob, got code=%d len=%d", recBinDL.Code, recBinDL.Body.Len())
	}
}

// TestServer_ConcurrentSnapshotETagConsistency is the S1 concurrency regression test:
// 12 goroutines hammer /snapshot while concurrent wall-clock ticks and DB updates occur;
// EVERY 200 response MUST have ETag == "\"" + body.semantic_hash + "\"" (0 mismatches).
func TestServer_ConcurrentSnapshotETagConsistency(t *testing.T) {
	ctx := context.Background()
	var tick atomic.Int64
	baseTime := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		return baseTime.Add(time.Duration(tick.Load()) * time.Second)
	}

	srv, swarmID, _, st := setupTestServer(t, true, "", nowFn)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	baseURL := "http://" + srv.Addr()
	auth := "Bearer " + srv.Token()

	// Writer goroutine periodically flips clock and writes posts to trigger both cache hits & misses.
	stopWriter := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < 40; i++ {
			select {
			case <-stopWriter:
				return
			default:
			}
			tick.Add(2)
			if i%5 == 0 {
				_, _ = st.BoardPost(ctx, core.BoardPostRequest{
					RequestID: fmt.Sprintf("conc-%d", i),
					AuthorID:  "orch-1",
					Kind:      core.KindStatus,
					Summary:   fmt.Sprintf("tick %d", i),
					Body:      "concurrent update",
				})
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	const workers = 12
	const reqsPerWorker = 100
	var mismatches atomic.Int64
	var failures atomic.Int64
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := &http.Client{Timeout: 5 * time.Second}
			for i := 0; i < reqsPerWorker; i++ {
				req, _ := http.NewRequest("GET", baseURL+"/api/swarms/"+swarmID+"/snapshot", nil)
				req.Header.Set("Authorization", auth)
				resp, err := cl.Do(req)
				if err != nil {
					failures.Add(1)
					continue
				}
				etag := resp.Header.Get("ETag")
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					failures.Add(1)
					continue
				}
				var parsed struct {
					SemanticHash string `json:"semantic_hash"`
				}
				if json.Unmarshal(body, &parsed) != nil || parsed.SemanticHash == "" {
					failures.Add(1)
					continue
				}
				wantETag := `"` + parsed.SemanticHash + `"`
				if etag != wantETag {
					mismatches.Add(1)
				}
			}
		}()
	}

	wg.Wait()
	close(stopWriter)
	<-writerDone

	if failures.Load() != 0 || mismatches.Load() != 0 {
		t.Fatalf("S1 concurrency regression: failures=%d etag_vs_body_mismatches=%d across %d requests",
			failures.Load(), mismatches.Load(), workers*reqsPerWorker)
	}
}

func TestServer_ETag304_WallClockFlip_Redaction_Gzip_And_StaticDir(t *testing.T) {
	curTime := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return curTime }

	devStatic := t.TempDir()
	_ = os.WriteFile(filepath.Join(devStatic, "index.html"), []byte("<!doctype html><body>custom dev ui</body>"), 0o600)

	srv, swarmID, _, _ := setupTestServer(t, false, devStatic, nowFn)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	client := &http.Client{Timeout: 5 * time.Second}
	baseURL := "http://" + srv.Addr()
	auth := "Bearer " + srv.Token()

	// 1. Verify --static-dir serves custom file with exact same strict CSP.
	resp, err := client.Get(baseURL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), "custom dev ui") || resp.Header.Get("Content-Security-Policy") != dashboardCSP {
		t.Fatalf("--static-dir check failed: status=%d csp=%q body=%q", resp.StatusCode, resp.Header.Get("Content-Security-Policy"), string(body))
	}

	// 2. Verify /api/swarms returns 200 + ETag, then second poll with If-None-Match returns bodiless 304!
	req, _ := http.NewRequest("GET", baseURL+"/api/swarms", nil)
	req.Header.Set("Authorization", auth)
	r1, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	etag1 := r1.Header.Get("ETag")
	b1, _ := io.ReadAll(r1.Body)
	r1.Body.Close()
	if r1.StatusCode != 200 || etag1 == "" || strings.Contains(string(b1), ":null") {
		t.Fatalf("GET /api/swarms failed: status=%d etag=%q body=%s", r1.StatusCode, etag1, string(b1))
	}

	req2, _ := http.NewRequest("GET", baseURL+"/api/swarms", nil)
	req2.Header.Set("Authorization", auth)
	req2.Header.Set("If-None-Match", etag1)
	r2, err := client.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := io.ReadAll(r2.Body)
	r2.Body.Close()
	if r2.StatusCode != http.StatusNotModified || len(b2) != 0 {
		t.Fatalf("expected bodiless 304 on unchanged overview, got status=%d len=%d", r2.StatusCode, len(b2))
	}

	// 3. Verify /snapshot redacts secrets, supports gzip, returns 304 when idle, and flips 200 when heartbeat goes stale on frozen DB!
	reqS1, _ := http.NewRequest("GET", baseURL+"/api/swarms/"+swarmID+"/snapshot", nil)
	reqS1.Header.Set("Authorization", auth)
	reqS1.Header.Set("Accept-Encoding", "gzip")
	rs1, err := client.Do(reqS1)
	if err != nil {
		t.Fatal(err)
	}
	snapETag := rs1.Header.Get("ETag")
	var snapRaw []byte
	if rs1.Header.Get("Content-Encoding") == "gzip" {
		gz, gerr := gzip.NewReader(rs1.Body)
		if gerr != nil {
			t.Fatal(gerr)
		}
		snapRaw, _ = io.ReadAll(gz)
		_ = gz.Close()
	} else {
		snapRaw, _ = io.ReadAll(rs1.Body)
	}
	rs1.Body.Close()
	if rs1.StatusCode != 200 || snapETag == "" {
		t.Fatalf("GET /snapshot failed: status=%d etag=%q", rs1.StatusCode, snapETag)
	}
	if strings.Contains(string(snapRaw), "sk-ant-secret") || strings.Contains(string(snapRaw), "abcdefghijklmnopqrstuvwxyz12345") {
		t.Fatalf("redaction failure: secret leaked in /snapshot JSON: %s", string(snapRaw))
	}
	if strings.Contains(string(snapRaw), ":null") {
		t.Fatalf("frontend contract violation: null slice found in /snapshot JSON: %s", string(snapRaw))
	}

	// Idle 10s later -> still 304!
	curTime = curTime.Add(10 * time.Second)
	reqS2, _ := http.NewRequest("GET", baseURL+"/api/swarms/"+swarmID+"/snapshot", nil)
	reqS2.Header.Set("Authorization", auth)
	reqS2.Header.Set("If-None-Match", snapETag)
	rs2, err := client.Do(reqS2)
	if err != nil {
		t.Fatal(err)
	}
	rs2.Body.Close()
	if rs2.StatusCode != http.StatusNotModified {
		t.Fatalf("expected 304 at +10s idle, got %d", rs2.StatusCode)
	}

	// Dead swarm (frozen DB, +60s > 45s LeaseTTLMs) -> N4 flips heartbeat_stale=true -> MUST return 200 with new ETag!
	curTime = curTime.Add(50 * time.Second)
	reqS3, _ := http.NewRequest("GET", baseURL+"/api/swarms/"+swarmID+"/snapshot", nil)
	reqS3.Header.Set("Authorization", auth)
	reqS3.Header.Set("If-None-Match", snapETag)
	rs3, err := client.Do(reqS3)
	if err != nil {
		t.Fatal(err)
	}
	b3, _ := io.ReadAll(rs3.Body)
	rs3.Body.Close()
	if rs3.StatusCode != http.StatusOK || rs3.Header.Get("ETag") == snapETag || !strings.Contains(string(b3), `"heartbeat_stale":true`) {
		t.Fatalf("N4 wall-clock flip failed: status=%d etag=%q old=%q body=%s", rs3.StatusCode, rs3.Header.Get("ETag"), snapETag, string(b3))
	}

	// 4. --no-transcripts -> 403 TRANSCRIPTS_DISABLED.
	reqT, _ := http.NewRequest("GET", baseURL+"/api/swarms/"+swarmID+"/subagents/native:claude:abc/transcript", nil)
	reqT.Header.Set("Authorization", auth)
	rt, err := client.Do(reqT)
	if err != nil {
		t.Fatal(err)
	}
	rt.Body.Close()
	if rt.StatusCode != http.StatusForbidden {
		t.Fatalf("--no-transcripts expected 403, got %d", rt.StatusCode)
	}
}
