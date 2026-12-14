package ui

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/dnyoto/swarmfeed/internal/core"
)

const dashboardCSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'"

type apiErrorEnvelope struct {
	ServerTime string         `json:"server_time"`
	Error      apiErrorDetail `json:"error"`
}

type apiErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeAPIError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(apiErrorEnvelope{
		ServerTime: core.FormatTime(core.NowUTC()),
		Error: apiErrorDetail{
			Code:    code,
			Message: msg,
		},
	})
}

// securityMiddleware enforces:
// 1. Strict Host header allowlist matching exact 127.0.0.1:<port> (DNS rebinding defense).
// 2. Strict Origin & Sec-Fetch-Site validation, zero CORS headers, zero cookies.
// 3. Strict CSP, X-Content-Type-Options: nosniff, Referrer-Policy: no-referrer on all responses.
// 4. Strictly read-only HTTP methods (GET / HEAD only).
func (s *Server) securityMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Standard hardening headers on every single response (static & API).
		w.Header().Set("Content-Security-Policy", dashboardCSP)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")

		// Strict Host allowlist (blocks DNS rebinding evil.com -> 127.0.0.1:<port>).
		expectedHost := s.expectedHost()
		if expectedHost != "" && !strings.EqualFold(strings.TrimSpace(r.Host), expectedHost) {
			writeAPIError(w, http.StatusForbidden, "FORBIDDEN_HOST", "host header rejected")
			return
		}

		// Strict Origin validation when present.
		if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
			expectedOrigin := "http://" + expectedHost
			if !strings.EqualFold(origin, expectedOrigin) {
				writeAPIError(w, http.StatusForbidden, "FORBIDDEN_ORIGIN", "cross-origin request rejected")
				return
			}
		}

		// Strictly read-only v1: allow GET (and HEAD on static assets).
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			writeAPIError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "dashboard v1 is strictly read-only")
			return
		}

		// Reject raw or decoded path-traversal segments upfront (prevents ServeMux 307 redirects on /../secret.txt).
		if hasTraversalSegment(r.URL.Path) || hasTraversalSegment(r.URL.RawPath) {
			writeAPIError(w, http.StatusNotFound, "NOT_FOUND", "not found")
			return
		}

		// Strict Sec-Fetch-Site validation when present:
		// - /api/* routes ALWAYS allow only "same-origin" or "none".
		// - Static SPA assets allow top-level document navigations (GET, Sec-Fetch-Mode: navigate,
		//   Sec-Fetch-Dest: document) regardless of Sec-Fetch-Site so `swarmctl ui --open` redirects
		//   from a local file:// HTML file (which send Sec-Fetch-Site: cross-site) work in real browsers,
		//   while cross-site iframe/script/fetch requests stay rejected with 403.
		if sfs := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site"))); sfs != "" {
			if sfs != "same-origin" && sfs != "none" {
				isAPI := r.URL.Path == "/api" || strings.HasPrefix(r.URL.Path, "/api/")
				isTopLevelDocNav := !isAPI &&
					r.Method == http.MethodGet &&
					strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Mode")), "navigate") &&
					strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Dest")), "document")
				if !isTopLevelDocNav {
					writeAPIError(w, http.StatusForbidden, "FORBIDDEN_FETCH_SITE", "cross-site request rejected")
					return
				}
			}
		}

		next.ServeHTTP(w, r)
	})
}

func hasTraversalSegment(p string) bool {
	if p == "" {
		return false
	}
	if strings.Contains(p, "\\") || strings.Contains(strings.ToLower(p), "%5c") {
		return true
	}
	for _, seg := range strings.Split(p, "/") {
		lower := strings.ToLower(seg)
		if seg == ".." || lower == "%2e%2e" || lower == ".%2e" || lower == "%2e." {
			return true
		}
	}
	return false
}

// requireBearerAuth enforces Authorization: Bearer <launchToken> + Cache-Control: no-store on every /api/* route (N1/R3).
func (s *Server) requireBearerAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			writeAPIError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "API routes accept GET only")
			return
		}
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		const prefix = "Bearer "
		if len(auth) <= len(prefix) || !strings.EqualFold(auth[:len(prefix)], prefix) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="swarmctl-ui"`)
			writeAPIError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing bearer token")
			return
		}
		got := auth[len(prefix):]
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="swarmctl-ui"`)
			writeAPIError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid bearer token")
			return
		}
		// R4: Delete --open temp redirect HTML file immediately upon first authenticated API call.
		s.notifyFirstAuth()
		next(w, r)
	}
}
