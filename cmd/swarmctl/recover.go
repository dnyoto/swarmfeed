package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func runRecoverCmd(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("recover", flag.ExitOnError)
	dryRun := fs.Bool("dry-run", false, "print recovery plan without launching anything or migrating the database")
	jsonOut := fs.Bool("json", false, "output plan/result as JSON")
	mode := fs.String("mode", "tabs", "terminal launch mode: tabs | headless")
	includeClosed := fs.Bool("include-closed", false, "also relaunch sessions closed in the current logon session")
	includeUnknown := fs.Bool("include-unknown", false, "also relaunch sessions with unrecorded cli_pid")
	includeDone := fs.Bool("include-done", false, "also relaunch intentionally stopped or cleanly exited sessions")
	allowFresh := fs.Bool("allow-fresh", false, "allow Tier 3 fresh-session rejoin when resume_handle is missing")
	agentFilter := fs.String("agent", "", "recover only a specific agent_id")
	graceSec := fs.Int("grace", 90, "recovery grace window in seconds")
	_ = fs.Parse(args)

	launchMode := strings.ToLower(strings.TrimSpace(*mode))
	if launchMode != "tabs" && launchMode != "headless" {
		die(fmt.Errorf("unsupported --mode %q (supported: tabs, headless)", *mode))
	}

	// X5: `--dry-run` MUST open strictly read-only and NEVER migrate an older v2 database!
	if *dryRun {
		store, err := core.Open(core.OpenOptions{ReadOnly: true})
		if err != nil {
			die(err)
		}
		defer store.Close()

		opts := core.RecoverOptions{
			IncludeClosed:  *includeClosed,
			IncludeUnknown: *includeUnknown,
			IncludeDone:    *includeDone,
			AllowFresh:     *allowFresh,
			Headless:       launchMode == "headless",
			AgentFilter:    strings.TrimSpace(*agentFilter),
			GraceDuration:  time.Duration(*graceSec) * time.Second,
			WorkspaceRoot:  filepath.Dir(store.SwarmHome),
		}
		plan, err := store.PlanRecovery(ctx, opts)
		if err != nil {
			die(err)
		}
		if *jsonOut {
			printJSON(plan)
			return
		}
		printRecoverTable(plan, true)
		return
	}

	store := openStore(false)
	defer store.Close()

	workspaceRoot := filepath.Dir(store.SwarmHome)
	opts := core.RecoverOptions{
		IncludeClosed:  *includeClosed,
		IncludeUnknown: *includeUnknown,
		IncludeDone:    *includeDone,
		AllowFresh:     *allowFresh,
		Headless:       launchMode == "headless",
		AgentFilter:    strings.TrimSpace(*agentFilter),
		GraceDuration:  time.Duration(*graceSec) * time.Second,
		WorkspaceRoot:  workspaceRoot,
	}

	plan, err := store.PrepareRecovery(ctx, opts)
	if err != nil {
		die(err)
	}

	selfExe, err := os.Executable()
	if err != nil {
		die(fmt.Errorf("resolve swarmctl executable: %w", err))
	}
	if resolved, err := filepath.EvalSymlinks(selfExe); err == nil {
		selfExe = resolved
	}

	var (
		toLaunch       []core.RecoverAgentPlan
		spawnErrors    []string
		restartedCnt   int
		actualLaunched int
	)

	// 1. Restart detached sentinels for sentinel-only agents (live CLI, dead sentinel — R3).
	for _, ap := range plan.Agents {
		switch ap.Action {
		case core.RecoverActionRestartSentinel:
			if err := spawnDetachedSentinel(selfExe, store.SwarmHome, ap); err != nil {
				spawnErrors = append(spawnErrors, fmt.Sprintf("%s (sentinel-only): %v", ap.AgentID, err))
			} else {
				restartedCnt++
			}
		case core.RecoverActionLaunch, core.RecoverActionLaunchFresh:
			toLaunch = append(toLaunch, ap)
		}
	}

	// 2. Launch crashed/selected sessions via single-use `swarmctl _launch <token>` trampoline.
	if len(toLaunch) > 0 {
		if launchMode == "headless" {
			var failedTokens []string
			for _, ap := range toLaunch {
				if err := spawnHeadlessLaunch(selfExe, store.SwarmHome, plan.WorkspaceRoot, ap.Token); err != nil {
					spawnErrors = append(spawnErrors, fmt.Sprintf("%s: %v", ap.AgentID, err))
					failedTokens = append(failedTokens, ap.Token)
				} else {
					actualLaunched++
				}
			}
			if len(failedTokens) > 0 {
				_ = store.RollbackRecoveryTokens(ctx, failedTokens)
			}
		} else {
			if err := launchInteractiveTabs(selfExe, store.SwarmHome, plan.WorkspaceRoot, toLaunch); err != nil {
				spawnErrors = append(spawnErrors, fmt.Sprintf("launch tabs: %v", err))
				var failedTokens []string
				for _, ap := range toLaunch {
					failedTokens = append(failedTokens, ap.Token)
				}
				_ = store.RollbackRecoveryTokens(ctx, failedTokens)
			} else {
				actualLaunched = len(toLaunch)
			}
		}
	}

	if *jsonOut {
		printJSON(map[string]any{
			"plan":                plan,
			"launched":            actualLaunched,
			"sentinels_restarted": restartedCnt,
			"spawn_errors":        spawnErrors,
		})
	} else {
		printRecoverTable(plan, false)
		for _, ap := range plan.Agents {
			if ap.Action == core.RecoverActionRestartSentinel {
				fmt.Fprintf(os.Stdout, "[sentinel-only] Restarted detached sentinel for %s (live CLI pid=%d). %s\n",
					ap.AgentID, ap.CLIPID, ap.ManualHint)
			}
			if ap.Action == core.RecoverActionUnresolved {
				fmt.Fprintf(os.Stderr, "[unresolved] %s (%s): %s — %s\n",
					ap.AgentID, ap.Harness, ap.Reason, ap.ManualHint)
			}
		}
		for _, se := range spawnErrors {
			fmt.Fprintf(os.Stderr, "[error] %s\n", se)
		}
	}

	if plan.Unresolved > 0 || len(spawnErrors) > 0 {
		os.Exit(1)
	}
}

// runInternalLaunchCmd implements `swarmctl _launch [--swarm-home <path>] <token>` (R3, B4, X1-X6):
// consumes a single-use launch token, rejects unsafe Windows .cmd/.bat shims, builds a 100% static prompt,
// passes identity via env, scrubs unsafe env vars, starts the CLI directly inheriting TTY, immediately heartbeats
// ONLINE, ignores SIGINT (Ctrl+C belongs to the CLI), and acts as the sole sentinel until the CLI exits.
func runInternalLaunchCmd(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("_launch", flag.ExitOnError)
	swarmHomeFlag := fs.String("swarm-home", "", "explicit SWARM_HOME path")
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) < 1 {
		die(fmt.Errorf("usage: swarmctl _launch [--swarm-home <path>] <token>"))
	}
	token := strings.TrimSpace(rest[0])

	var store *core.Store
	if strings.TrimSpace(*swarmHomeFlag) != "" {
		var err error
		store, err = core.Open(core.OpenOptions{SwarmHome: strings.TrimSpace(*swarmHomeFlag)})
		if err != nil {
			die(err)
		}
	} else {
		store = openStore(false)
	}
	defer store.Close()

	workspaceRoot := filepath.Dir(store.SwarmHome)
	launch, err := store.ConsumeRecoveryLaunch(ctx, token, workspaceRoot)
	if err != nil {
		die(err)
	}

	adapter, err := core.ResolveAdapter(launch.Harness)
	if err != nil {
		die(err)
	}
	// X2: 100% static prompt with zero interpolated DB fields; pass identity via environment variables.
	prompt := core.BuildRecoveryPrompt(launch.Mode == "fresh")
	argv, err := adapter.BuildArgv(launch.Mode, launch.SessionRef, prompt)
	if err != nil {
		die(err)
	}

	// X2: Never invoke Windows .cmd/.bat batch shims directly via cmd.exe; safely unwrap verified npm JS shims or refuse.
	execBin, execArgs, err := resolveSafeExecutable(argv[0], argv[1:])
	if err != nil {
		die(err)
	}

	gcfg := core.LoadGlobalRecoveryConfig()
	cleanEnv := adapter.ScrubEnv(os.Environ(), gcfg.AllowUnsafeEnv)
	cleanEnv = upsertEnv(cleanEnv, "SWARM_HOME", store.SwarmHome)
	cleanEnv = upsertEnv(cleanEnv, "SWARM_RECOVER_AGENT_ID", launch.AgentID)
	cleanEnv = upsertEnv(cleanEnv, "SWARM_RECOVER_PROFILE", launch.Profile)
	cleanEnv = upsertEnv(cleanEnv, "SWARM_RECOVER_MODE", launch.Mode)

	cmd := exec.Command(execBin, execArgs...)
	cmd.Dir = launch.Cwd
	cmd.Env = cleanEnv
	if launch.Mode == "headless" {
		cmd.Stdin = nil
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
	} else {
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
	}

	fmt.Fprintf(os.Stderr, "[swarmctl] recovering %s (%s) via %s in %s...\n",
		launch.AgentID, launch.Profile, adapter.DisplayName, launch.Cwd)
	if err := cmd.Start(); err != nil {
		die(fmt.Errorf("start %s failed: %w", execBin, err))
	}

	cliPID := cmd.Process.Pid
	cliStartNS, _ := core.ProcessStartTimeNS(cliPID)
	sentPID := os.Getpid()
	sentStartNS, _ := core.ProcessStartTimeNS(sentPID)
	logonID := core.CurrentLogonSessionID()

	// R3 + B2: Immediate heartbeat BEFORE the LLM takes its first turn or human clicks any trust dialog!
	// Also triggers owner-reclaim & lease renewal atomically.
	if _, err := store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
		AgentID:             launch.AgentID,
		Status:              core.StatusOnline,
		CLIPID:              cliPID,
		CLIStartedAtNS:      cliStartNS,
		SentinelPID:         sentPID,
		SentinelStartedAtNS: sentStartNS,
		LogonSessionID:      logonID,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "[swarmctl] initial recovery heartbeat warning for %s: %v\n", launch.AgentID, err)
	}

	childDone := make(chan error, 1)
	go func() { childDone <- cmd.Wait() }()

	holderID := core.NewID("launch-sentinel")
	hbInterval := time.Duration(store.Cfg.LeaseHeartbeatMs) * time.Millisecond
	if hbInterval <= 0 {
		hbInterval = 15 * time.Second
	}
	hbTicker := time.NewTicker(hbInterval)
	sweepTicker := time.NewTicker(3 * time.Second)
	defer hbTicker.Stop()
	defer sweepTicker.Stop()

	for {
		select {
		case waitErr := <-childDone:
			if waitErr == nil {
				// X4: Exit code 0 (clean user quit) records shutdown_reason="clean_exit" -> next recover treats as stopped.
				_, _ = store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
					AgentID:        launch.AgentID,
					Status:         core.StatusOffline,
					ShutdownReason: core.ShutdownReasonCleanExit,
				})
				fmt.Fprintf(os.Stderr, "[swarmctl] %s exited cleanly (code 0); marked stopped.\n", launch.AgentID)
				return
			}
			// Non-zero exit (crash/kill): leave shutdown_reason empty so next recover classifies as crashed.
			_, _ = store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
				AgentID: launch.AgentID,
				Status:  core.StatusOffline,
			})
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				code := exitErr.ExitCode()
				fmt.Fprintf(os.Stderr, "[swarmctl] %s exited with code %d; marked crashed for 'swarmctl recover'.\n", launch.AgentID, code)
				os.Exit(code)
			}
			fmt.Fprintf(os.Stderr, "[swarmctl] %s terminated with error: %v\n", launch.AgentID, waitErr)
			die(waitErr)

		case <-ctx.Done():
			// X6: Only SIGTERM/SIGHUP (never SIGINT) triggers shutdown here. Mark OFFLINE/signal,
			// wait briefly for the child CLI to finish exiting so we don't orphan it.
			_, _ = store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
				AgentID:        launch.AgentID,
				Status:         core.StatusOffline,
				ShutdownReason: core.ShutdownReasonSignal,
			})
			select {
			case <-childDone:
			case <-time.After(3 * time.Second):
			}
			return

		case <-hbTicker.C:
			hb, err := store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{
				AgentID:             launch.AgentID,
				CLIPID:              cliPID,
				CLIStartedAtNS:      cliStartNS,
				SentinelPID:         sentPID,
				SentinelStartedAtNS: sentStartNS,
				LogonSessionID:      logonID,
			})
			if err != nil {
				fmt.Fprintf(os.Stderr, "[swarmctl] _launch sentinel heartbeat error for %s: %v\n", launch.AgentID, err)
				continue
			}
			if hb != nil && hb.Status == core.StatusDone {
				hbTicker.Stop()
				sweepTicker.Stop()
			}

		case <-sweepTicker.C:
			_, _ = store.SweepOnce(ctx, holderID, nil)
		}
	}
}

var npmCmdShimRe = regexp.MustCompile(`"%dp0%\\(node_modules\\[^"&|<>^%\r\n]+\.(?:js|mjs|cjs))"`)

// resolveSafeExecutable resolves bin on PATH and prevents Windows .cmd/.bat shell re-parsing (X2).
// If a Windows target resolves to a standard npm .cmd shim pointing to a local node_modules JS entrypoint,
// it unwraps directly to `node.exe <scriptPath> <args...>` (bypassing cmd.exe completely).
// Any other .cmd/.bat file is refused outright.
func resolveSafeExecutable(bin string, args []string) (string, []string, error) {
	resolved, err := exec.LookPath(bin)
	if err != nil {
		return "", nil, fmt.Errorf("executable %q not found on PATH: %w", bin, err)
	}
	if runtime.GOOS != "windows" {
		return resolved, args, nil
	}
	ext := strings.ToLower(filepath.Ext(resolved))
	if ext != ".cmd" && ext != ".bat" {
		return resolved, args, nil
	}
	// Attempt safe unwrap of standard npm .cmd shim -> node.exe <shimDir>\<node_modules\...\entry.js>.
	if nodeBin, scriptPath, ok := unwrapNpmCmdShim(resolved); ok {
		outArgs := make([]string, 0, len(args)+1)
		outArgs = append(outArgs, scriptPath)
		outArgs = append(outArgs, args...)
		return nodeBin, outArgs, nil
	}
	return "", nil, core.NewProtoErr(400, "UNSAFE_BATCH_SHIM",
		fmt.Sprintf("refusing to execute Windows batch shim %q directly (cmd.exe argument re-parsing hazard); install a native executable or standard npm JS shim", resolved))
}

func unwrapNpmCmdShim(cmdPath string) (nodeBin, scriptPath string, ok bool) {
	raw, err := os.ReadFile(cmdPath)
	if err != nil {
		return "", "", false
	}
	m := npmCmdShimRe.FindStringSubmatch(string(raw))
	if len(m) != 2 {
		return "", "", false
	}
	shimDir := filepath.Dir(cmdPath)
	rel := filepath.Clean(m[1])
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "..") {
		return "", "", false
	}
	cand := filepath.Join(shimDir, rel)
	absDir, err1 := filepath.Abs(shimDir)
	absCand, err2 := filepath.Abs(cand)
	if err1 != nil || err2 != nil || !strings.HasPrefix(strings.ToLower(absCand), strings.ToLower(absDir)+string(filepath.Separator)) {
		return "", "", false
	}
	info, err := os.Stat(absCand)
	if err != nil || info.IsDir() {
		return "", "", false
	}
	nodeExe := filepath.Join(shimDir, "node.exe")
	if _, err := os.Stat(nodeExe); err != nil {
		nodeExe, err = exec.LookPath("node.exe")
		if err != nil {
			return "", "", false
		}
	}
	return nodeExe, absCand, true
}

func spawnDetachedSentinel(selfExe, swarmHome string, ap core.RecoverAgentPlan) error {
	args := []string{"session", "start", "--agent", ap.AgentID, "--profile", ap.Profile}
	if ap.CLIPID > 0 {
		args = append(args, "--cli-pid", strconv.Itoa(ap.CLIPID))
	}
	cmd := exec.Command(selfExe, args...)
	cmd.Env = upsertEnv(os.Environ(), "SWARM_HOME", swarmHome)
	cmd.Stdin = nil
	configureDetachedCmd(cmd)
	return cmd.Start()
}

func spawnHeadlessLaunch(selfExe, swarmHome, cwd, token string) error {
	cmd := exec.Command(selfExe, "_launch", "--swarm-home", swarmHome, token)
	cmd.Dir = cwd
	cmd.Env = upsertEnv(os.Environ(), "SWARM_HOME", swarmHome)
	cmd.Stdin = nil
	configureDetachedCmd(cmd)
	return cmd.Start()
}

func launchInteractiveTabs(selfExe, swarmHome, cwd string, agents []core.RecoverAgentPlan) error {
	env := upsertEnv(os.Environ(), "SWARM_HOME", swarmHome)
	switch runtime.GOOS {
	case "windows":
		if wtPath, err := exec.LookPath("wt.exe"); err == nil {
			args := buildWindowsTerminalArgs(selfExe, swarmHome, cwd, agents)
			cmd := exec.Command(wtPath, args...)
			cmd.Env = env
			return cmd.Start()
		}
		// Fallback when Windows Terminal is not installed: open one console window per agent.
		for _, ap := range agents {
			cmd := exec.Command(selfExe, "_launch", "--swarm-home", swarmHome, ap.Token)
			cmd.Dir = cwd
			cmd.Env = env
			configureNewConsoleCmd(cmd)
			if err := cmd.Start(); err != nil {
				return fmt.Errorf("spawn console for %s: %w", ap.AgentID, err)
			}
		}
		return nil

	case "darwin":
		if os.Getenv("TMUX") != "" {
			return launchTmuxWindows(selfExe, swarmHome, env, cwd, agents, false)
		}
		return launchMacOSTerminalTabs(selfExe, swarmHome, cwd, agents)

	default: // linux and other Unix
		if _, err := exec.LookPath("tmux"); err == nil {
			return launchTmuxWindows(selfExe, swarmHome, env, cwd, agents, os.Getenv("TMUX") == "")
		}
		return launchLinuxFallbackTerminals(selfExe, swarmHome, env, cwd, agents)
	}
}

// buildWindowsTerminalArgs builds ONE grouped `wt.exe` invocation opening one titled tab per recovered agent.
// Every tab runs solely `<selfExe> _launch --swarm-home <swarmHome> <token>` so zero prompt quoting or
// semicolon issues can occur (and SWARM_HOME survives Windows Terminal IPC into an existing wt instance).
func buildWindowsTerminalArgs(selfExe, swarmHome, cwd string, agents []core.RecoverAgentPlan) []string {
	var args []string
	args = append(args, "-w", "new")
	escWT := func(s string) string { return strings.ReplaceAll(s, ";", `\;`) }
	for i, ap := range agents {
		if i > 0 {
			args = append(args, ";")
		}
		title := sanitizeTabTitle(fmt.Sprintf("Swarm: %s (%s)", ap.AgentID, ap.Profile))
		args = append(args, "new-tab", "--title", title, "-d", escWT(cwd), escWT(selfExe), "_launch", "--swarm-home", escWT(swarmHome), ap.Token)
	}
	return args
}

func sanitizeTabTitle(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == ' ' || r == '-' || r == '_' || r == '(' || r == ')' || r == ':' || r == '.' {
			b.WriteRune(r)
		}
	}
	return strings.TrimSpace(b.String())
}

// sanitizeTmuxName strips '.' and ':' (tmux target delimiters) and keeps only [A-Za-z0-9_-] (Section D).
func sanitizeTmuxName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "swarm"
	}
	return out
}

func launchTmuxWindows(selfExe, swarmHome string, env []string, cwd string, agents []core.RecoverAgentPlan, newSession bool) error {
	sessName := "swarm-" + sanitizeTmuxName(filepath.Base(cwd))
	gHome := strings.TrimSpace(os.Getenv("SWARM_GLOBAL_HOME"))
	for i, ap := range agents {
		winName := sanitizeTmuxName(ap.AgentID)
		var tmuxArgs []string
		if newSession && i == 0 {
			tmuxArgs = append(tmuxArgs, "new-session", "-d", "-s", sessName, "-n", winName, "-c", cwd)
		} else if newSession {
			tmuxArgs = append(tmuxArgs, "new-window", "-t", sessName, "-n", winName, "-c", cwd)
		} else {
			tmuxArgs = append(tmuxArgs, "new-window", "-n", winName, "-c", cwd)
		}
		if gHome != "" {
			tmuxArgs = append(tmuxArgs, "-e", "SWARM_GLOBAL_HOME="+gHome)
		}
		tmuxArgs = append(tmuxArgs, selfExe, "_launch", "--swarm-home", swarmHome, ap.Token)
		cmd := exec.Command("tmux", tmuxArgs...)
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("tmux launch %s: %v (%s)", ap.AgentID, err, strings.TrimSpace(string(out)))
		}
	}
	if newSession {
		fmt.Fprintf(os.Stdout, "[swarmctl] Started tmux session %q (%d windows). Attach with: tmux attach -t %s\n", sessName, len(agents), sessName)
	}
	return nil
}

func escapeAppleScriptString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return `"` + s + `"`
}

func launchMacOSTerminalTabs(selfExe, swarmHome, cwd string, agents []core.RecoverAgentPlan) error {
	gHome := strings.TrimSpace(os.Getenv("SWARM_GLOBAL_HOME"))
	envPrefix := ""
	if gHome != "" {
		envPrefix = "SWARM_GLOBAL_HOME=" + shellSingleQuote(gHome) + " "
	}
	// Only shell-safe single-quoted paths and alphanumeric tokens enter osascript (never prompts!).
	for _, ap := range agents {
		shCmd := fmt.Sprintf("cd %s && %s%s _launch --swarm-home %s %s",
			shellSingleQuote(cwd), envPrefix, shellSingleQuote(selfExe), shellSingleQuote(swarmHome), shellSingleQuote(ap.Token))
		apple := fmt.Sprintf("tell application \"Terminal\"\nactivate\ndo script %s\nend tell", escapeAppleScriptString(shCmd))
		cmd := exec.Command("osascript", "-e", apple)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("osascript Terminal launch %s: %v (%s)", ap.AgentID, err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func launchLinuxFallbackTerminals(selfExe, swarmHome string, env []string, cwd string, agents []core.RecoverAgentPlan) error {
	termBin := strings.TrimSpace(os.Getenv("TERMINAL"))
	candidates := []string{termBin, "wezterm", "kitty", "gnome-terminal", "xterm"}
	chosen := ""
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if p, err := exec.LookPath(c); err == nil {
			chosen = p
			break
		}
	}
	if chosen == "" {
		return fmt.Errorf("no terminal emulator or tmux found (install tmux or pass --mode headless)")
	}
	base := filepath.Base(chosen)
	for _, ap := range agents {
		var cmd *exec.Cmd
		switch base {
		case "gnome-terminal":
			cmd = exec.Command(chosen, "--working-directory="+cwd, "--", selfExe, "_launch", "--swarm-home", swarmHome, ap.Token)
		case "wezterm":
			cmd = exec.Command(chosen, "start", "--cwd", cwd, "--", selfExe, "_launch", "--swarm-home", swarmHome, ap.Token)
		case "kitty":
			cmd = exec.Command(chosen, "--directory", cwd, selfExe, "_launch", "--swarm-home", swarmHome, ap.Token)
		default:
			cmd = exec.Command(chosen, "-e", selfExe, "_launch", "--swarm-home", swarmHome, ap.Token)
			cmd.Dir = cwd
		}
		cmd.Env = env
		if err := cmd.Start(); err != nil {
			return fmt.Errorf("%s launch %s: %w", base, ap.AgentID, err)
		}
	}
	return nil
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func upsertEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, kv := range env {
		if strings.HasPrefix(strings.ToUpper(kv), strings.ToUpper(prefix)) {
			out = append(out, prefix+val)
			replaced = true
		} else {
			out = append(out, kv)
		}
	}
	if !replaced {
		out = append(out, prefix+val)
	}
	return out
}

func printRecoverTable(plan *core.RecoverPlan, dryRun bool) {
	if plan.MigrationNeeded {
		fmt.Fprintf(os.Stdout, "NOTE: Database is schema v%d (binary is v%d). No migration was performed (--dry-run is read-only).\n",
			plan.CurrentSchemaVersion, plan.TargetSchemaVersion)
		fmt.Fprintf(os.Stdout, "      Stop older sentinels before running 'swarmctl recover' or upgrading to v%d.\n\n", plan.TargetSchemaVersion)
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "AGENT\tHARNESS\tSTATE\tLAST_SEEN\tSESSION_SRC\tJOBS\tACTION")
	for _, ap := range plan.Agents {
		lastSeen := formatShortTime(ap.LastSeen)
		src := ap.SessionRefSource
		if src == "" {
			if ap.SessionRef != "" {
				src = "stored"
			} else {
				src = "-"
			}
		}
		jobsStr := strconv.Itoa(len(ap.OwnedJobs))
		actionCol := ap.Action
		if ap.CommandPreview != "" {
			actionCol = ap.Action + ": " + ap.CommandPreview
		} else if ap.Reason != "" {
			actionCol = ap.Action + " (" + ap.Reason + ")"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			ap.AgentID, ap.Harness, ap.State, lastSeen, src, jobsStr, actionCol)
	}
	_ = tw.Flush()

	prefix := "Recovered"
	if dryRun {
		prefix = "Plan (dry-run)"
	}
	fmt.Fprintf(os.Stdout, "\n%s: %d to launch, %d sentinel-only, %d skipped, %d unresolved\n",
		prefix, plan.ToLaunch, plan.SentinelOnly, plan.Skipped, plan.Unresolved)
}

func formatShortTime(ts string) string {
	if ts == "" {
		return "-"
	}
	t := core.ParseTime(ts)
	if t.IsZero() {
		return ts
	}
	return t.Local().Format("2006-01-02 15:04:05")
}
