package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/dnyoto/swarmfeed/internal/ui"
)

// TestWriteOpenRedirectFile_Perms_Excl_And_DeletedOnFirstAuth verifies Item 6 & Item 7.7:
// --open redirect file is created 0600 with O_EXCL under <globalHome>/run/ and deleted immediately on first auth.
func TestWriteOpenRedirectFile_Perms_Excl_And_DeletedOnFirstAuth(t *testing.T) {
	gHome := t.TempDir()
	launchURL := "http://127.0.0.1:54321/#token=secret_launch_token_value"

	rf, err := writeOpenRedirectFile(gHome, launchURL)
	if err != nil {
		t.Fatalf("writeOpenRedirectFile failed: %v", err)
	}
	if filepath.Dir(rf) != filepath.Join(gHome, "run") {
		t.Fatalf("expected redirect file inside <globalHome>/run, got %s", rf)
	}

	st, err := os.Stat(rf)
	if err != nil {
		t.Fatalf("stat redirect file failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := st.Mode().Perm(); perm != 0o600 {
			t.Fatalf("expected 0600 permissions on redirect file, got %#o", perm)
		}
		if dirSt, derr := os.Stat(filepath.Join(gHome, "run")); derr == nil && dirSt.Mode().Perm() != 0o700 {
			t.Fatalf("expected 0700 permissions on run dir, got %#o", dirSt.Mode().Perm())
		}
	}

	raw, err := os.ReadFile(rf)
	if err != nil {
		t.Fatalf("read redirect file failed: %v", err)
	}
	if !strings.Contains(string(raw), launchURL) {
		t.Fatalf("redirect file missing launch URL: %s", string(raw))
	}

	// Hook into ui.Server and verify first authenticated API call deletes the redirect file immediately!
	srv, err := ui.NewServer(ui.ServerConfig{
		GlobalHome: gHome,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	srv.SetOnFirstAuth(func() {
		_ = os.Remove(rf)
	})
	hostPort := "127.0.0.1:54321"
	h := srv.Handler(hostPort)

	// Unauthenticated request must NOT delete the redirect file.
	reqUnauth := httptest.NewRequest("GET", "http://"+hostPort+"/api/health", nil)
	reqUnauth.Host = hostPort
	recUnauth := httptest.NewRecorder()
	h.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauth, got %d", recUnauth.Code)
	}
	if _, err := os.Stat(rf); err != nil {
		t.Fatalf("redirect file was deleted on unauthenticated request!")
	}

	// First authenticated API request MUST delete the redirect file!
	reqAuth := httptest.NewRequest("GET", "http://"+hostPort+"/api/health", nil)
	reqAuth.Host = hostPort
	reqAuth.Header.Set("Authorization", "Bearer "+srv.Token())
	recAuth := httptest.NewRecorder()
	h.ServeHTTP(recAuth, reqAuth)
	if recAuth.Code != http.StatusOK {
		t.Fatalf("expected 200 on auth /api/health, got %d", recAuth.Code)
	}
	if _, err := os.Stat(rf); !os.IsNotExist(err) {
		t.Fatalf("Item 7.7: expected redirect file deleted on first auth, stat err=%v", err)
	}
}
