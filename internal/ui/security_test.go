package ui

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
	// Download mode returns application/octet-stream.
	rBlobDL := doReq("GET", "/api/swarms/"+swarmID+"/blobs/"+blobRef+"?download=1", hostPort, "", "same-origin", authHdr, "")
	if rBlobDL.Code != http.StatusOK || rBlobDL.Header().Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("blob download expected application/octet-stream, got code=%d ct=%q", rBlobDL.Code, rBlobDL.Header().Get("Content-Type"))
	}
	// Path traversal in blob ref rejected (400 or 404 — never 200!).
	if rTrav := doReq("GET", "/api/swarms/"+swarmID+"/blobs/..%2F..%2Fswarm.db", hostPort, "", "", authHdr, ""); rTrav.Code != http.StatusBadRequest && rTrav.Code != http.StatusNotFound {
		t.Fatalf("blob path traversal expected 400 or 404, got %d", rTrav.Code)
	}
	if rBadRef := doReq("GET", "/api/swarms/"+swarmID+"/blobs/not-a-valid-sha256", hostPort, "", "", authHdr, ""); rBadRef.Code != http.StatusBadRequest {
		t.Fatalf("invalid blob ref expected 400, got %d", rBadRef.Code)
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
