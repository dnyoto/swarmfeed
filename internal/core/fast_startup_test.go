package core

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func resolveSwarmHomeViaGitOracle(dir string) (string, string) {
	// Reference oracle matching the original git-subprocess logic.
	cmd := exec.Command("git", "worktree", "list", "--porcelain")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return filepath.Join(dir, ".swarm"), ""
	}
	common := detectGitCommonDirCLI(dir)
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
			return filepath.Join(filepath.Clean(wtPath), ".swarm"), common
		}
	}
	topCmd := exec.Command("git", "rev-parse", "--show-toplevel")
	topCmd.Dir = dir
	if topOut, err := topCmd.Output(); err == nil {
		if p := strings.TrimSpace(string(topOut)); p != "" {
			return filepath.Join(filepath.Clean(p), ".swarm"), common
		}
	}
	return filepath.Join(dir, ".swarm"), common
}

func runGitForTest(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
}

func initCommittedRepo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
		t.Skipf("git not available: %v %s", err, out)
	}
	runGitForTest(t, dir, "config", "user.email", "test@example.com")
	runGitForTest(t, dir, "config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitForTest(t, dir, "add", "README.md")
	runGitForTest(t, dir, "commit", "-q", "-m", "init")
}

func TestResolveSwarmHome_PureGoGitFastPathMatchesGitAcrossLayouts(t *testing.T) {
	t.Setenv("SWARM_HOME", "")

	base := t.TempDir()

	// 1. Standard non-bare git repo + nested subdirectory (fast path).
	mainRepo := filepath.Join(base, "repo")
	initCommittedRepo(t, mainRepo)
	subDir := filepath.Join(mainRepo, "sub", "deep")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// 2. Standard linked git worktree (fast path).
	wtDir := filepath.Join(base, "wt-feature")
	runGitForTest(t, mainRepo, "worktree", "add", "-q", "-b", "feat-x", wtDir)
	wtSub := filepath.Join(wtDir, "nested")
	if err := os.MkdirAll(wtSub, 0o755); err != nil {
		t.Fatal(err)
	}

	// 3. Bare repo + `.bare` + root `.git` file + linked worktree (B4: must fall back to git and agree across root & worktree).
	bareProj := filepath.Join(base, "bare-proj")
	bareDir := filepath.Join(bareProj, ".bare")
	if err := os.MkdirAll(bareProj, 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "clone", "--bare", "-q", mainRepo, bareDir).CombinedOutput(); err != nil {
		t.Fatalf("git clone --bare: %v %s", err, out)
	}
	if err := os.WriteFile(filepath.Join(bareProj, ".git"), []byte("gitdir: ./.bare\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bareWT := filepath.Join(bareProj, "feat")
	runGitForTest(t, bareProj, "worktree", "add", "-q", "-b", "bare-feat", bareWT)

	// 4. Separate git dir (`git init --separate-git-dir`) (B4: must fall back to git and match oracle).
	sepWork := filepath.Join(base, "sepwork")
	sepGit := filepath.Join(base, "sep.git")
	if err := os.MkdirAll(sepWork, 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "init", "-q", "--separate-git-dir", sepGit, sepWork).CombinedOutput(); err != nil {
		t.Fatalf("git init --separate-git-dir: %v %s", err, out)
	}

	// 5. Stale linked worktree whose admin dir was deleted (B4: must NOT match fast path or return stale commonDir).
	staleWT := filepath.Join(base, "stale-wt")
	runGitForTest(t, mainRepo, "worktree", "add", "-q", "-b", "stale-br", staleWT)
	staleSub := filepath.Join(staleWT, "sub")
	if err := os.MkdirAll(staleSub, 0o755); err != nil {
		t.Fatal(err)
	}
	// Delete the admin dir inside mainRepo/.git/worktrees/stale-wt.
	_ = os.RemoveAll(filepath.Join(mainRepo, ".git", "worktrees", "stale-wt"))

	// 6. Fake empty `.git` directory (B4: must NOT match fast path or return commonDir).
	emptyDotGit := filepath.Join(base, "empty-dotgit")
	emptyDotGitSub := filepath.Join(emptyDotGit, "sub")
	if err := os.MkdirAll(filepath.Join(emptyDotGit, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(emptyDotGitSub, 0o755); err != nil {
		t.Fatal(err)
	}

	// 7. Pure non-git directory.
	nonGit := filepath.Join(t.TempDir(), "plain")
	if err := os.MkdirAll(nonGit, 0o755); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name     string
		dir      string
		wantFast bool
	}{
		{"main_repo_subdir", subDir, true},
		{"linked_worktree_subdir", wtSub, true},
		{"bare_proj_root", bareProj, false},
		{"bare_proj_worktree", bareWT, false},
		{"separate_git_dir", sepWork, false},
		{"stale_worktree_root", staleWT, false},
		{"stale_worktree_subdir", staleSub, false},
		{"empty_dotgit_root", emptyDotGit, false},
		{"empty_dotgit_subdir", emptyDotGitSub, false},
		{"non_git_dir", nonGit, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, fastOK := detectGitFast(tc.dir)
			if fastOK != tc.wantFast {
				t.Fatalf("detectGitFast(%s) ok=%v, want %v", tc.dir, fastOK, tc.wantFast)
			}
			gotHome, gotCommon, err := ResolveSwarmHome(tc.dir)
			if err != nil {
				t.Fatal(err)
			}
			wantHome, wantCommon := resolveSwarmHomeViaGitOracle(tc.dir)
			if !sameCleanPath(gotHome, wantHome) || !sameCleanPath(gotCommon, wantCommon) {
				t.Fatalf("%s mismatch:\n  got  home=%q common=%q\n  want home=%q common=%q",
					tc.name, gotHome, gotCommon, wantHome, wantCommon)
			}
		})
	}
}

func TestOpen_DSNPragmasAppliedWithoutExtraRoundTrips(t *testing.T) {
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())
	sh := filepath.Join(t.TempDir(), ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	var jm string
	if err := st.DB.QueryRow("PRAGMA journal_mode;").Scan(&jm); err != nil || strings.ToLower(jm) != "wal" {
		t.Fatalf("expected journal_mode=wal, got %q err=%v", jm, err)
	}
	var fk int
	if err := st.DB.QueryRow("PRAGMA foreign_keys;").Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("expected foreign_keys=1, got %d err=%v", fk, err)
	}
	var bt int
	if err := st.DB.QueryRow("PRAGMA busy_timeout;").Scan(&bt); err != nil || bt != 5000 {
		t.Fatalf("expected busy_timeout=5000, got %d err=%v", bt, err)
	}
}

func TestDetectCallerHarnessFromAncestors_NestedCLIAndNodeScriptArg(t *testing.T) {
	// B1: Nested CLI (`claude.exe -> agy.exe -> swarmctl up`) with inherited CLAUDE_* must pick nearest ancestor (agy.exe)!
	t.Setenv("CLAUDE_PID", "999")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "11111111-2222-3333-4444-555555555555")
	ancestors := []ProcInfo{
		{PID: 500, PPID: 200, StartedAtNS: 1000, Name: "powershell.exe"},
		{PID: 200, PPID: 100, StartedAtNS: 2000, Name: "agy.exe"},
		{PID: 100, PPID: 1, StartedAtNS: 3000, Name: "claude.exe"},
	}
	h, pid, st := detectCallerHarnessFromAncestors("", ancestors)
	if h != "antigravity-cli" || pid != 200 || st != 2000 {
		t.Fatalf("B1: expected nearest ancestor antigravity-cli pid=200 st=2000, got h=%q pid=%d st=%d", h, pid, st)
	}

	// S3: Node host running codex.js with a `\Temp\claude\` argument must detect codex-cli, NOT claude-code!
	nodeAncestors := []ProcInfo{
		{
			PID: 300, PPID: 1, StartedAtNS: 4000, Name: "node.exe",
			CmdLine: `"C:\Program Files\nodejs\node.exe" --max-old-space-size=4096 "C:\npm\node_modules\@openai\codex\bin\codex.js" --cwd "C:\Users\u\AppData\Local\Temp\claude\run1"`,
		},
	}
	hNode, pidNode, _ := detectCallerHarnessFromAncestors("", nodeAncestors)
	if hNode != "codex-cli" || pidNode != 300 {
		t.Fatalf("S3: expected codex-cli from script arg (ignoring --cwd Temp\\claude), got h=%q pid=%d", hNode, pidNode)
	}

	// S3 residue: a plain script under `...\Temp\claude\...` MUST NOT match claude-code,
	// and a codex package under `...\Temp\claude\node_modules\@openai\codex\...` MUST match codex-cli!
	t.Setenv("CLAUDE_PID", "")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("CODEX_THREAD_ID", "")
	plainInClaudeTemp := []ProcInfo{
		{PID: 301, PPID: 1, StartedAtNS: 4001, Name: "node.exe", CmdLine: `node "C:\Users\u\AppData\Local\Temp\claude\helper\index.js"`},
	}
	if h, _, _ := detectCallerHarnessFromAncestors("", plainInClaudeTemp); h != "custom" {
		t.Fatalf("S3 residue: plain script in Temp\\claude must resolve to custom, got %q", h)
	}
	codexInClaudeTemp := []ProcInfo{
		{PID: 302, PPID: 1, StartedAtNS: 4002, Name: "node.exe", CmdLine: `node "C:\Users\u\AppData\Local\Temp\claude\node_modules\@openai\codex\bin\index.js"`},
	}
	if h, pid, _ := detectCallerHarnessFromAncestors("", codexInClaudeTemp); h != "codex-cli" || pid != 302 {
		t.Fatalf("S3 residue: codex package in Temp\\claude must resolve to codex-cli pid=302, got h=%q pid=%d", h, pid)
	}

	// Env fallback still works when no known CLI is in the ancestor slice.
	t.Setenv("CLAUDE_PID", "")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "11111111-2222-3333-4444-555555555555")
	t.Setenv("CODEX_THREAD_ID", "")
	hEnv, _, _ := detectCallerHarnessFromAncestors("", nil)
	if hEnv != "antigravity-cli" {
		t.Fatalf("expected antigravity-cli env fallback, got %q", hEnv)
	}
}

func sameCleanPath(a, b string) bool {
	if a == "" && b == "" {
		return true
	}
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		if ea, err := filepath.EvalSymlinks(ca); err == nil {
			ca = ea
		}
		if eb, err := filepath.EvalSymlinks(cb); err == nil {
			cb = eb
		}
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}
