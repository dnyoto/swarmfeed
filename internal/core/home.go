package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

type ClassifierEndpoint struct {
	Provider         string  `json:"provider"`
	Model            string  `json:"model"`
	BaseURL          string  `json:"base_url,omitempty"`
	APIKeyEnv        string  `json:"api_key_env"`
	InputUSDPerMTok  float64 `json:"input_usd_per_mtok"`
	OutputUSDPerMTok float64 `json:"output_usd_per_mtok"`
}

type Config struct {
	BidDeadlineMs          int                 `json:"bid_deadline_ms"`
	ClaimTimeoutMs         int                 `json:"claim_timeout_ms"`
	LeaseHeartbeatMs       int                 `json:"lease_heartbeat_ms"`
	LeaseTTLMs             int                 `json:"lease_ttl_ms"`
	ColdStartGraceMs       int                 `json:"cold_start_grace_ms,omitempty"`
	ProgressTimeoutTier1Ms int                 `json:"progress_timeout_tier1_ms"`
	ProgressTimeoutTier2Ms int                 `json:"progress_timeout_tier2_ms"`
	MaxConcurrentJobs      int                 `json:"max_concurrent_jobs"`
	ClassifierMinAgents    int                 `json:"classifier_min_agents"`
	MaxUSDPerHour          float64             `json:"max_usd_per_hour"`
	WakeBackend            string              `json:"wake_backend"`
	DoorbellFallbackMs     int                 `json:"doorbell_fallback_ms,omitempty"`
	WakeDormantForBids     bool                `json:"wake_dormant_for_bids"`
	LocalVerbosity         string              `json:"local_verbosity"`
	ClassifierPrimary      *ClassifierEndpoint `json:"classifier_primary,omitempty"`
	ClassifierFallback     *ClassifierEndpoint `json:"classifier_fallback,omitempty"`
	TestCommandPatterns    []string            `json:"test_command_patterns"`
}

type TagVocabulary struct {
	Version int      `json:"version"`
	Tags    []string `json:"tags"`
}

func DefaultConfig() Config {
	wakeBackend := "sqlite_poll"
	if runtime.GOOS == "windows" {
		wakeBackend = "per_agent_doorbell"
	}
	return Config{
		BidDeadlineMs:          DefaultBidDeadlineMs,
		ClaimTimeoutMs:         DefaultClaimTimeoutMs,
		LeaseHeartbeatMs:       DefaultLeaseHeartbeatMs,
		LeaseTTLMs:             DefaultLeaseTTLMs,
		ColdStartGraceMs:       DefaultColdStartGraceMs,
		ProgressTimeoutTier1Ms: DefaultProgressTier1Ms,
		ProgressTimeoutTier2Ms: DefaultProgressTier2Ms,
		MaxConcurrentJobs:      DefaultMaxConcurrentJobs,
		ClassifierMinAgents:    DefaultClassifierMinAgents,
		MaxUSDPerHour:          DefaultMaxUSDPerHour,
		WakeBackend:            wakeBackend,
		WakeDormantForBids:     true,
		LocalVerbosity:         "origin_only",
		ClassifierPrimary: &ClassifierEndpoint{
			Provider:         "anthropic",
			Model:            "claude-haiku-low",
			APIKeyEnv:        "ANTHROPIC_API_KEY",
			InputUSDPerMTok:  0.25,
			OutputUSDPerMTok: 1.25,
		},
		TestCommandPatterns: []string{"pytest", "go test", "cargo test", "npm test", "vitest", "jest"},
	}
}

func DefaultTags() TagVocabulary {
	return TagVocabulary{
		Version: 1,
		Tags: []string{
			"backend", "frontend", "api", "database", "concurrency",
			"testing", "security", "devops", "docs", "performance",
			"architecture", "ui", "research",
		},
	}
}

// GlobalHome returns SWARM_GLOBAL_HOME (~/.config/swarmfeed or %APPDATA%\swarmfeed).
func GlobalHome() string {
	if env := strings.TrimSpace(os.Getenv("SWARM_GLOBAL_HOME")); env != "" {
		return env
	}
	if runtime.GOOS == "windows" {
		if appdata := os.Getenv("APPDATA"); appdata != "" {
			return filepath.Join(appdata, "swarmfeed")
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ".swarmfeed"
	}
	return filepath.Join(home, ".config", "swarmfeed")
}

// ResolveSwarmHome implements SFP/0.3 §3.2:
// 1. $SWARM_HOME
// 2. First non-bare worktree from git metadata (pure-Go fast path; falls back to `git` for unusual/bare layouts) + /.swarm
// 3. startDir/.swarm
func ResolveSwarmHome(startDir string) (swarmHome string, gitCommonDir string, err error) {
	if env := strings.TrimSpace(os.Getenv("SWARM_HOME")); env != "" {
		abs, err := filepath.Abs(env)
		if err != nil {
			return "", "", err
		}
		return abs, detectGitCommonDir(startDir), nil
	}
	if startDir == "" {
		startDir, err = os.Getwd()
		if err != nil {
			return "", "", err
		}
	}
	startDir, err = filepath.Abs(startDir)
	if err != nil {
		return "", "", err
	}

	if mainWT, common := detectMainWorktree(startDir); mainWT != "" {
		return filepath.Join(mainWT, ".swarm"), common, nil
	}
	return filepath.Join(startDir, ".swarm"), "", nil
}

func detectGitCommonDir(dir string) string {
	if dir == "" {
		return ""
	}
	if _, common, ok := detectGitFast(dir); ok {
		return common
	}
	return detectGitCommonDirCLI(dir)
}

func detectGitCommonDirCLI(dir string) string {
	cmd := exec.Command("git", "rev-parse", "--git-common-dir")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	p := strings.TrimSpace(string(out))
	if p == "" {
		return ""
	}
	if !filepath.IsAbs(p) {
		p = filepath.Join(dir, p)
	}
	return filepath.Clean(p)
}

// detectGitFast resolves (mainWorktree, commonDir) purely on disk for the two standard layouts
// (0 subprocess spawns, <0.5 ms vs ~140 ms for 2x `git.exe` on Windows):
//   (a) `.git` is a directory containing a regular `HEAD` file (standard main repo), or
//   (b) `.git` is a file pointing to an existing worktree admin dir whose `commondir` resolves
//       to an existing `<main>/.git` directory containing a regular `HEAD` file (standard linked worktree).
// Every unusual layout (bare repo, submodule, --separate-git-dir, stale worktree admin dir, empty `.git`)
// returns ok=false and falls back to `git` so location and side effects stay 100% identical to git.
func detectGitFast(startDir string) (mainWorktree string, commonDir string, ok bool) {
	cur := filepath.Clean(startDir)
	sawBareCandidate := false
	for {
		dotGit := filepath.Join(cur, ".git")
		info, err := os.Stat(dotGit)
		if err == nil {
			if info.IsDir() {
				if headSt, herr := os.Stat(filepath.Join(dotGit, "HEAD")); herr == nil && !headSt.IsDir() {
					return cur, dotGit, true
				}
				// Empty or non-git `.git` directory: defer to git so we never write `.git/info/exclude` into a fake dir.
				return "", "", false
			}
			// `.git` is a file: fast-path ONLY valid linked worktrees pointing to a standard `<main>/.git` common dir.
			raw, rerr := os.ReadFile(dotGit)
			if rerr != nil {
				return "", "", false
			}
			gitDir := parseGitDirFile(cur, string(raw))
			if gitDir == "" {
				return "", "", false
			}
			if gdSt, gdErr := os.Stat(gitDir); gdErr != nil || !gdSt.IsDir() {
				return "", "", false
			}
			commonFile := filepath.Join(gitDir, "commondir")
			cb, cerr := os.ReadFile(commonFile)
			if cerr != nil {
				// Submodule, `--separate-git-dir`, or bare-root `.git` file: fall back to git.
				return "", "", false
			}
			rel := strings.TrimSpace(string(cb))
			if rel == "" {
				return "", "", false
			}
			cDir := rel
			if !filepath.IsAbs(cDir) {
				cDir = filepath.Join(gitDir, cDir)
			}
			cDir = filepath.Clean(cDir)
			if filepath.Base(cDir) == ".git" {
				if cSt, cErr := os.Stat(cDir); cErr == nil && cSt.IsDir() {
					if headSt, herr := os.Stat(filepath.Join(cDir, "HEAD")); herr == nil && !headSt.IsDir() {
						return filepath.Dir(cDir), cDir, true
					}
				}
			}
			return "", "", false
		}
		// Check for bare repository marker (`HEAD` + `objects/`).
		if !sawBareCandidate {
			if st, herr := os.Stat(filepath.Join(cur, "HEAD")); herr == nil && !st.IsDir() {
				if ost, oerr := os.Stat(filepath.Join(cur, "objects")); oerr == nil && ost.IsDir() {
					sawBareCandidate = true
				}
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			if sawBareCandidate {
				return "", "", false
			}
			// Definitively not inside any git repository; skip spawning git.
			return "", "", true
		}
		cur = parent
	}
}

func parseGitDirFile(baseDir, content string) string {
	for _, line := range strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "gitdir:") {
			target := strings.TrimSpace(strings.TrimPrefix(line, "gitdir:"))
			if target == "" {
				return ""
			}
			if !filepath.IsAbs(target) {
				target = filepath.Join(baseDir, target)
			}
			return filepath.Clean(target)
		}
	}
	return ""
}

func detectMainWorktree(dir string) (mainWorktree string, commonDir string) {
	if wt, common, ok := detectGitFast(dir); ok {
		return wt, common
	}
	cmd := exec.Command("git", "worktree", "list", "--porcelain")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return "", ""
	}
	commonDir = detectGitCommonDirCLI(dir)

	// Parse blocks separated by blank lines; pick first non-bare worktree.
	blocks := strings.Split(strings.ReplaceAll(string(out), "\r\n", "\n"), "\n\n")
	for _, block := range blocks {
		var wtPath string
		isBare := false
		for _, line := range strings.Split(block, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "worktree ") {
				wtPath = strings.TrimSpace(strings.TrimPrefix(line, "worktree "))
			} else if line == "bare" {
				isBare = true
			}
		}
		if wtPath != "" && !isBare {
			return filepath.Clean(wtPath), commonDir
		}
	}
	// Fallback for bare repo with no normal worktree listed: use toplevel.
	topCmd := exec.Command("git", "rev-parse", "--show-toplevel")
	topCmd.Dir = dir
	if topOut, err := topCmd.Output(); err == nil {
		if p := strings.TrimSpace(string(topOut)); p != "" {
			return filepath.Clean(p), commonDir
		}
	}
	return "", commonDir
}

// EnsureGitExclude idempotently adds `.swarm/` to <git-common-dir>/info/exclude.
func EnsureGitExclude(gitCommonDir string) error {
	if gitCommonDir == "" {
		return nil
	}
	infoDir := filepath.Join(gitCommonDir, "info")
	if err := os.MkdirAll(infoDir, 0o755); err != nil {
		return err
	}
	excludePath := filepath.Join(infoDir, "exclude")
	data, err := os.ReadFile(excludePath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, line := range strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n") {
		t := strings.TrimSpace(line)
		if t == ".swarm/" || t == ".swarm" {
			return nil
		}
	}
	var buf bytes.Buffer
	buf.Write(data)
	if len(data) > 0 && !bytes.HasSuffix(data, []byte("\n")) {
		buf.WriteByte('\n')
	}
	buf.WriteString(".swarm/\n")
	return os.WriteFile(excludePath, buf.Bytes(), 0o644)
}

// LoadConfig resolves DefaultConfig -> SWARM_GLOBAL_HOME/config.json -> SWARM_HOME/config.json.
func LoadConfig(swarmHome string) (Config, error) {
	cfg := DefaultConfig()
	for _, path := range []string{
		filepath.Join(GlobalHome(), "config.json"),
		filepath.Join(swarmHome, "config.json"),
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return cfg, fmt.Errorf("read %s: %w", path, err)
		}
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, fmt.Errorf("parse %s: %w", path, err)
		}
	}
	return cfg, nil
}

// LoadTags resolves DefaultTags -> SWARM_GLOBAL_HOME/tags.json -> SWARM_HOME/tags.json (union merge).
func LoadTags(swarmHome string) (TagVocabulary, error) {
	vocab := DefaultTags()
	seen := make(map[string]bool)
	for _, t := range vocab.Tags {
		seen[t] = true
	}
	for _, path := range []string{
		filepath.Join(GlobalHome(), "tags.json"),
		filepath.Join(swarmHome, "tags.json"),
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return vocab, err
		}
		var layer TagVocabulary
		if err := json.Unmarshal(data, &layer); err != nil {
			return vocab, err
		}
		for _, t := range layer.Tags {
			t = strings.ToLower(strings.TrimSpace(t))
			if t != "" && !seen[t] {
				seen[t] = true
				vocab.Tags = append(vocab.Tags, t)
			}
		}
	}
	return vocab, nil
}

// InitSwarmHome creates SWARM_HOME directories, default tags.json if absent, and .git/info/exclude.
func InitSwarmHome(startDir string) (string, error) {
	swarmHome, commonDir, err := ResolveSwarmHome(startDir)
	if err != nil {
		return "", err
	}
	for _, dir := range []string{
		swarmHome,
		filepath.Join(swarmHome, "profiles"),
		filepath.Join(swarmHome, "blobs"),
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
	}
	tagsPath := filepath.Join(swarmHome, "tags.json")
	if _, err := os.Stat(tagsPath); os.IsNotExist(err) {
		vocab, _ := LoadTags(swarmHome)
		b, _ := json.MarshalIndent(vocab, "", "  ")
		_ = os.WriteFile(tagsPath, b, 0o600)
	}
	if commonDir != "" {
		_ = EnsureGitExclude(commonDir)
	}
	return swarmHome, nil
}

// LoadSavedProfile checks SWARM_HOME/profiles/<profile>.json then SWARM_GLOBAL_HOME/profiles/<profile>.json.
func LoadSavedProfile(swarmHome, profile string) (*RoleSpec, int64, error) {
	safe := sanitizeFilename(profile)
	for _, path := range []string{
		filepath.Join(swarmHome, "profiles", safe+".json"),
		filepath.Join(GlobalHome(), "profiles", safe+".json"),
	} {
		info, err := os.Stat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, 0, err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, 0, err
		}
		var role RoleSpec
		if err := json.Unmarshal(data, &role); err != nil {
			return nil, 0, err
		}
		return &role, info.ModTime().UnixNano(), nil
	}
	return nil, 0, nil
}

// SaveProfile persists RoleSpec to SWARM_HOME/profiles/<profile>.json.
func SaveProfile(swarmHome, profile string, role RoleSpec) error {
	dir := filepath.Join(swarmHome, "profiles")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(role, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, sanitizeFilename(profile)+".json"), b, 0o600)
}

func sanitizeFilename(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "default"
	}
	return b.String()
}
