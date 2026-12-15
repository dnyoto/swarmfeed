package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

var (
	flagBinary     = flag.String("binary", "", "optional path to swarmctl binary (if empty, built fresh into temp dir)")
	flagLiveResume = flag.Bool("live-resume", false, "run live claude -p --resume smoke test (E2E-8L)")
	flagReportOut  = flag.String("report-out", "../../e2e/out/REPORT.txt", "path to write UTF-8 80-col E2E report")
)

var (
	testBinPath  string
	testBinLabel string
	testStart    time.Time
)

type hostSnapshot struct {
	claudeSwarmMCP string // serialized mcpServers.swarmfeed entry in real ~/.claude.json
	claudeSkillRaw string // contents of real ~/.claude/skills/swarmfeed/SKILL.md
	geminiSwarmMCP string // serialized mcpServers.swarmfeed entry in real ~/.gemini/config/mcp_config.json
	globalCfgRaw   string // contents of real SWARM_GLOBAL_HOME/config.json
	liveDBPath     string
	liveE2ECount   int
}

func readSwarmMCPEntry(jsonPath string) string {
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		return "<absent>"
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil {
		return "<unparseable>"
	}
	servers, _ := root["mcpServers"].(map[string]any)
	if servers == nil {
		return "<none>"
	}
	entry, ok := servers["swarmfeed"]
	if !ok {
		return "<none>"
	}
	b, _ := json.Marshal(entry)
	return string(b)
}

func readFileRawOrAbsent(p string) string {
	data, err := os.ReadFile(p)
	if err != nil {
		return "<absent>"
	}
	return string(data)
}

func captureHostSnapshot() hostSnapshot {
	snap := hostSnapshot{}
	if uh, err := os.UserHomeDir(); err == nil {
		snap.claudeSwarmMCP = readSwarmMCPEntry(filepath.Join(uh, ".claude.json"))
		snap.claudeSkillRaw = readFileRawOrAbsent(filepath.Join(uh, ".claude", "skills", "swarmfeed", "SKILL.md"))
		snap.geminiSwarmMCP = readSwarmMCPEntry(filepath.Join(uh, ".gemini", "config", "mcp_config.json"))
	}
	snap.globalCfgRaw = readFileRawOrAbsent(filepath.Join(core.GlobalHome(), "config.json"))
	// Check live dogfooding DB if present (count e2e-prefixed agents/jobs; ignore heartbeat mtime!).
	liveDB := filepath.Clean(filepath.Join("..", "..", ".swarm", "swarm.db"))
	if _, err := os.Stat(liveDB); err == nil {
		snap.liveDBPath = liveDB
		if cnt, err := countE2ERowsInDB(liveDB); err == nil {
			snap.liveE2ECount = cnt
		} else {
			snap.liveE2ECount = -1
		}
	}
	return snap
}

func countE2ERowsInDB(dbPath string) (int, error) {
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", filepath.ToSlash(dbPath)))
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var a, j int
	if err := db.QueryRow("SELECT COUNT(*) FROM agents WHERE agent_id LIKE 'e2e-%'").Scan(&a); err != nil {
		return 0, err
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_id LIKE 'e2e-%'").Scan(&j); err != nil {
		return 0, err
	}
	return a + j, nil
}

// verifyHostSnapshot checks strictly swarmctl-owned host state (NOT raw ~/.claude.json mtime,
// which any concurrent Claude Code session or E2E-8L's real-HOME claude auth call rewrites).
func verifyHostSnapshot(snap hostSnapshot) error {
	if uh, err := os.UserHomeDir(); err == nil {
		if got := readSwarmMCPEntry(filepath.Join(uh, ".claude.json")); got != snap.claudeSwarmMCP {
			return fmt.Errorf("G1 VIOLATION: real ~/.claude.json mcpServers.swarmfeed changed (%s -> %s)", snap.claudeSwarmMCP, got)
		}
		if got := readFileRawOrAbsent(filepath.Join(uh, ".claude", "skills", "swarmfeed", "SKILL.md")); got != snap.claudeSkillRaw {
			return fmt.Errorf("G1 VIOLATION: real ~/.claude/skills/swarmfeed/SKILL.md changed during E2E run")
		}
		if got := readSwarmMCPEntry(filepath.Join(uh, ".gemini", "config", "mcp_config.json")); got != snap.geminiSwarmMCP {
			return fmt.Errorf("G1 VIOLATION: real ~/.gemini/config/mcp_config.json mcpServers.swarmfeed changed (%s -> %s)", snap.geminiSwarmMCP, got)
		}
	}
	if got := readFileRawOrAbsent(filepath.Join(core.GlobalHome(), "config.json")); got != snap.globalCfgRaw {
		return fmt.Errorf("G1 VIOLATION: real SWARM_GLOBAL_HOME/config.json changed during E2E run")
	}
	if snap.liveDBPath != "" {
		if snap.liveE2ECount < 0 {
			return fmt.Errorf("G1 VIOLATION: failed to read pre-test baseline from live %s", snap.liveDBPath)
		}
		after, err := countE2ERowsInDB(snap.liveDBPath)
		if err != nil {
			return fmt.Errorf("G1 VIOLATION: failed to query live %s: %w", snap.liveDBPath, err)
		}
		if after != snap.liveE2ECount {
			return fmt.Errorf("G1 VIOLATION: live %s gained %d e2e rows", snap.liveDBPath, after-snap.liveE2ECount)
		}
	}
	return nil
}

func TestMain(m *testing.M) {
	flag.Parse()
	testStart = time.Now()

	snap := captureHostSnapshot()

	var cleanupDir string
	if *flagBinary != "" {
		abs, err := filepath.Abs(*flagBinary)
		if err != nil {
			fmt.Fprintf(os.Stderr, "resolve -binary: %v\n", err)
			os.Exit(1)
		}
		testBinPath = abs
		testBinLabel = filepath.ToSlash(*flagBinary)
	} else {
		tmp, err := os.MkdirTemp("", "swarmctl-e2e-bin-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "mkdirtemp: %v\n", err)
			os.Exit(1)
		}
		cleanupDir = tmp
		name := "swarmctl"
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		testBinPath = filepath.Join(tmp, name)
		testBinLabel = "bin/swarmctl"
		if runtime.GOOS == "windows" {
			testBinLabel += ".exe"
		}
		cmd := exec.Command("go", "build", "-o", testBinPath, "../../cmd/swarmctl")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "build swarmctl for E2E failed: %v\n%s\n", err, string(out))
			_ = os.RemoveAll(cleanupDir)
			os.Exit(1)
		}
	}

	code := m.Run()

	if cleanupDir != "" {
		_ = os.RemoveAll(cleanupDir)
	}

	// G1 host-state untouched guard!
	if err := verifyHostSnapshot(snap); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		recordResult("G1", "door", "FAIL", "host leaked")
		code = 1
	} else {
		recordResult("G1", "door", "PASS", "0 host diff")
	}

	// §11 traceability coverage gate + 80-col UTF-8 report rendering.
	wall := time.Since(testStart)
	if err := finalizeAndWriteReport(*flagReportOut, wall); err != nil {
		fmt.Fprintf(os.Stderr, "traceability/report error: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

type sandbox struct {
	t          *testing.T
	rootDir    string
	homeDir    string
	globalHome string
	workDir    string
	swarmHome  string
	backend    string
}

// newSandbox creates a fully G1-isolated workspace + fake HOME/USERPROFILE/APPDATA/SWARM_GLOBAL_HOME/SWARM_HOME.
func newSandbox(t *testing.T, backend string) *sandbox {
	t.Helper()
	root := t.TempDir()
	sb := &sandbox{
		t:          t,
		rootDir:    root,
		homeDir:    filepath.Join(root, "home"),
		globalHome: filepath.Join(root, "global_swarm"),
		workDir:    filepath.Join(root, "repo"),
		swarmHome:  filepath.Join(root, "repo", ".swarm"),
		backend:    backend,
	}
	for _, d := range []string{sb.homeDir, filepath.Join(sb.homeDir, "AppData", "Roaming"), filepath.Join(sb.homeDir, "AppData", "Local"), sb.globalHome, sb.workDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	return sb
}

// env returns a sanitized process environment guaranteeing G1 host isolation.
func (sb *sandbox) env(includeSwarmHome bool) []string {
	var out []string
	skip := map[string]bool{
		"HOME": true, "USERPROFILE": true, "APPDATA": true, "LOCALAPPDATA": true,
		"XDG_CONFIG_HOME": true, "SWARM_GLOBAL_HOME": true, "SWARM_HOME": true, "SWARM_PROFILE": true,
	}
	for _, kv := range os.Environ() {
		k := kv
		if idx := strings.IndexByte(kv, '='); idx >= 0 {
			k = kv[:idx]
		}
		if skip[strings.ToUpper(k)] {
			continue
		}
		out = append(out, kv)
	}
	out = append(out,
		"HOME="+sb.homeDir,
		"USERPROFILE="+sb.homeDir,
		"APPDATA="+filepath.Join(sb.homeDir, "AppData", "Roaming"),
		"LOCALAPPDATA="+filepath.Join(sb.homeDir, "AppData", "Local"),
		"XDG_CONFIG_HOME="+filepath.Join(sb.homeDir, ".config"),
		"SWARM_GLOBAL_HOME="+sb.globalHome,
	)
	if includeSwarmHome {
		out = append(out, "SWARM_HOME="+sb.swarmHome)
	}
	return out
}

// writeConfig writes shortened E2E timers + selected WakeBackend into SWARM_HOME/config.json.
func (sb *sandbox) writeConfig(mutate func(*core.Config)) {
	sb.t.Helper()
	cfg := core.DefaultConfig()
	if sb.backend != "" {
		cfg.WakeBackend = sb.backend
	}
	// Keep default E2E timers generous so sequential CLI subprocess spawns never flake on slower CI VMs;
	// timeout-expiry tests (E2E-2d, E2E-5b, E2E-8) explicitly override the specific short timer they test.
	cfg.BidDeadlineMs = 15000
	cfg.ClaimTimeoutMs = 15000
	cfg.LeaseTTLMs = 30000
	cfg.LeaseHeartbeatMs = 500
	cfg.DoorbellFallbackMs = 1000
	if mutate != nil {
		mutate(&cfg)
	}
	if err := os.MkdirAll(sb.swarmHome, 0o700); err != nil {
		sb.t.Fatal(err)
	}
	b, _ := json.MarshalIndent(cfg, "", "  ")
	if err := os.WriteFile(filepath.Join(sb.swarmHome, "config.json"), b, 0o600); err != nil {
		sb.t.Fatal(err)
	}
}

func (sb *sandbox) initSwarm() {
	sb.t.Helper()
	sb.writeConfig(nil)
	stdout, stderr, code := sb.runCLIInDir(sb.workDir, false, []string{"init", "--dir", sb.workDir}, "")
	if code != 0 {
		sb.t.Fatalf("swarmctl init failed (code=%d): stdout=%s stderr=%s", code, stdout, stderr)
	}
}

func (sb *sandbox) runCLI(args []string, stdinJSON string) (string, string, int) {
	return sb.runCLIInDir(sb.workDir, true, args, stdinJSON)
}

func (sb *sandbox) runCLIInDir(dir string, setSwarmHome bool, args []string, stdinJSON string) (string, string, int) {
	sb.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, testBinPath, args...)
	cmd.Dir = dir
	cmd.Env = sb.env(setSwarmHome)
	if stdinJSON != "" {
		cmd.Stdin = strings.NewReader(stdinJSON)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			code = -1
		}
	}
	return outBuf.String(), errBuf.String(), code
}

func (sb *sandbox) runCLIOK(args []string, req any, out any) {
	sb.t.Helper()
	var stdin string
	if req != nil {
		b, err := json.Marshal(req)
		if err != nil {
			sb.t.Fatalf("marshal req: %v", err)
		}
		stdin = string(b)
	}
	stdout, stderr, code := sb.runCLI(args, stdin)
	if code != 0 {
		sb.t.Fatalf("swarmctl %v failed (code=%d)\nstdout: %s\nstderr: %s", args, code, stdout, stderr)
	}
	if out != nil {
		if err := json.Unmarshal([]byte(stdout), out); err != nil {
			sb.t.Fatalf("unmarshal stdout of %v: %v\nraw: %s", args, err, stdout)
		}
	}
}

type waitOutcome struct {
	Res      *core.WaitResult
	ExitCode int
	Wall     time.Duration
	RawOut   string
	Stderr   string
}

type runningWait struct {
	cmd  *exec.Cmd
	done chan waitOutcome
}

func (sb *sandbox) startWait(agentID string, afterSeq int64, timeoutS, pollMs int) *runningWait {
	sb.t.Helper()
	cmd := exec.Command(testBinPath, "wait",
		"--agent", agentID,
		"--after-seq", fmt.Sprintf("%d", afterSeq),
		"--timeout", fmt.Sprintf("%d", timeoutS),
		"--poll-ms", fmt.Sprintf("%d", pollMs),
	)
	cmd.Dir = sb.workDir
	cmd.Env = sb.env(true)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	start := time.Now()
	if err := cmd.Start(); err != nil {
		sb.t.Fatalf("start wait %s: %v", agentID, err)
	}
	rw := &runningWait{cmd: cmd, done: make(chan waitOutcome, 1)}
	sb.t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	go func() {
		err := cmd.Wait()
		wall := time.Since(start)
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				code = -1
			}
		}
		var wr core.WaitResult
		var wrPtr *core.WaitResult
		if json.Unmarshal(bytes.TrimSpace(outBuf.Bytes()), &wr) == nil && wr.Status != "" {
			wrPtr = &wr
		}
		rw.done <- waitOutcome{Res: wrPtr, ExitCode: code, Wall: wall, RawOut: outBuf.String(), Stderr: errBuf.String()}
	}()
	return rw
}

func (rw *runningWait) await(t *testing.T, maxWait time.Duration) waitOutcome {
	t.Helper()
	select {
	case out := <-rw.done:
		return out
	case <-time.After(maxWait):
		if rw.cmd.Process != nil {
			_ = rw.cmd.Process.Kill()
		}
		t.Fatalf("wait process timed out after %v", maxWait)
		return waitOutcome{}
	}
}

func (sb *sandbox) runGit(dir string, args ...string) string {
	sb.t.Helper()
	full := append([]string{"-c", "user.name=e2e", "-c", "user.email=e2e@local", "-c", "commit.gpgsign=false"}, args...)
	cmd := exec.Command("git", full...)
	cmd.Dir = dir
	cmd.Env = sb.env(false)
	out, err := cmd.CombinedOutput()
	if err != nil {
		sb.t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func (sb *sandbox) openDB() *sql.DB {
	sb.t.Helper()
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)", filepath.ToSlash(filepath.Join(sb.swarmHome, "swarm.db"))))
	if err != nil {
		sb.t.Fatal(err)
	}
	sb.t.Cleanup(func() { _ = db.Close() })
	return db
}

func (sb *sandbox) classifierUsageCount() int {
	db := sb.openDB()
	var n int
	_ = db.QueryRow("SELECT COUNT(*) FROM classifier_usage").Scan(&n)
	return n
}

func eventually(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("eventually(%s) timed out after %v", desc, timeout)
		}
		time.Sleep(40 * time.Millisecond)
	}
}

func backendShort(b string) string {
	if b == "per_agent_doorbell" {
		return "door"
	}
	return "poll"
}
