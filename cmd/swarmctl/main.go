package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
	"github.com/dnyoto/swarmfeed/internal/install"
	"github.com/dnyoto/swarmfeed/internal/mcp"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	// X6: `_launch` must swallow SIGINT/CTRL_C/CTRL_BREAK (Ctrl+C belongs to the interactive child CLI)
	// and only react to SIGTERM/SIGHUP.
	// Note (Windows): signal.Ignore(os.Interrupt) causes Go's ctrlHandler to return FALSE so Windows kills
	// the process with 0xC000013A! Registering signal.Notify on a drained channel returns TRUE and keeps
	// `_launch` alive as the supervising sentinel while the child CLI handles the interrupt.
	var ctx context.Context
	var cancel context.CancelFunc
	if cmd == "_launch" {
		intCh := make(chan os.Signal, 16)
		signal.Notify(intCh, os.Interrupt)
		go func() {
			for range intCh {
			}
		}()
		ctx, cancel = signal.NotifyContext(context.Background(), core.LaunchTermSignals()...)
	} else {
		ctx, cancel = signal.NotifyContext(context.Background(), core.ShutdownSignals()...)
	}
	defer cancel()

	switch cmd {
	case "-h", "--help", "help":
		printUsage()
		return

	case "up":
		runUpCmd(ctx, args)

	case "install":
		fs := flag.NewFlagSet("install", flag.ExitOnError)
		clis := fs.String("clis", "claude,antigravity,codex", "comma-separated CLIs to configure globally")
		bin := fs.String("binary", "", "optional override path to swarmctl binary")
		_ = fs.Parse(args)
		res, err := install.InstallGlobal(strings.Split(*clis, ","), *bin)
		mustPrintOrDie(res, err)

	case "init":
		fs := flag.NewFlagSet("init", flag.ExitOnError)
		dir := fs.String("dir", "", "workspace directory (defaults to cwd)")
		_ = fs.Parse(args)
		home, err := core.InitSwarmHome(*dir)
		if err != nil {
			die(err)
		}
		store, err := core.Open(core.OpenOptions{SwarmHome: home, AutoInit: false})
		if err != nil {
			die(err)
		}
		_ = store.Close()
		mustPrintOrDie(map[string]any{"initialized": true, "swarm_home": home, "schema_version": core.SchemaVersion}, nil)

	case "mcp":
		// Strictly lazy/dormant: never creates .swarm/ or opens SQLite until `swarmctl init` has been run.
		srv := mcp.NewLazyServer("")
		if err := srv.Serve(ctx, os.Stdin, os.Stdout); err != nil && err != io.EOF {
			die(err)
		}

	case "hook":
		if len(args) < 2 {
			die(fmt.Errorf("usage: swarmctl hook <claude|agy> <event>"))
		}
		if err := install.HandleHook(ctx, args[0], args[1], os.Stdin, os.Stdout); err != nil {
			// Hooks fail open per spec.
			fmt.Println("{}")
		}

	case "wait":
		fs := flag.NewFlagSet("wait", flag.ExitOnError)
		agentID := fs.String("agent", "", "agent_id to wait for")
		afterSeq := fs.Int64("after-seq", 0, "return events with inbox_seq > after-seq")
		timeoutS := fs.Int("timeout", 0, "timeout in seconds (0 = wait indefinitely until event, session stop, tracked CLI exit, or signal)")
		pollMs := fs.Int("poll-ms", 500, "polling interval in milliseconds")
		cliPID := fs.Int("cli-pid", 0, "optional parent CLI PID to watch (defaults to agent's recorded cli_pid when present)")
		_ = fs.Parse(args)
		if *timeoutS < 0 {
			die(fmt.Errorf("--timeout must be >= 0"))
		}
		if *cliPID < 0 {
			die(fmt.Errorf("--cli-pid must be >= 0"))
		}
		store := openStore(false)
		defer store.Close()
		res, err := store.WaitWithOptions(ctx, core.WaitOptions{
			AgentID:      *agentID,
			AfterSeq:     *afterSeq,
			Timeout:      time.Duration(*timeoutS) * time.Second,
			PollInterval: time.Duration(*pollMs) * time.Millisecond,
			CLIPID:       *cliPID,
		})
		if err != nil {
			die(err)
		}
		printJSON(res)
		switch res.Status {
		case "timeout":
			os.Exit(2)
		case "stopped":
			os.Exit(3)
		}

	case "session":
		if len(args) < 1 {
			die(fmt.Errorf("usage: swarmctl session <start|stop> --agent <agent_id> [...]"))
		}
		switch args[0] {
		case "start":
			fs := flag.NewFlagSet("session start", flag.ExitOnError)
			agentID := fs.String("agent", "", "agent_id to heartbeat")
			profile := fs.String("profile", "", "optional profile label")
			cliPID := fs.Int("cli-pid", 0, "optional parent CLI PID")
			_ = fs.Parse(args[1:])
			if *agentID == "" {
				die(fmt.Errorf("--agent is required"))
			}
			store := openStore(true)
			defer store.Close()
			runSessionSentinel(ctx, store, *agentID, *profile, *cliPID)
		case "stop":
			fs := flag.NewFlagSet("session stop", flag.ExitOnError)
			agentID := fs.String("agent", "", "agent_id to stop intentionally")
			_ = fs.Parse(args[1:])
			if *agentID == "" {
				die(fmt.Errorf("--agent is required"))
			}
			store := openStore(false)
			defer store.Close()
			res, err := store.AgentStop(ctx, *agentID)
			mustPrintOrDie(res, err)
		default:
			die(fmt.Errorf("usage: swarmctl session <start|stop> --agent <agent_id> [...]"))
		}

	case "sweep":
		fs := flag.NewFlagSet("sweep", flag.ExitOnError)
		holder := fs.String("holder", core.NewID("cli-sweep"), "sweeper holder id")
		_ = fs.Parse(args)
		store := openStore(false)
		defer store.Close()
		res, err := store.SweepOnce(ctx, *holder, nil)
		mustPrintOrDie(res, err)

	case "recover":
		runRecoverCmd(ctx, args)
	case "ui":
		runUICmd(ctx, args)
	case "_launch":
		runInternalLaunchCmd(ctx, args)

	case "agent":
		runAgentCmd(ctx, args)
	case "job":
		runJobCmd(ctx, args)
	case "board":
		runBoardCmd(ctx, args)
	case "feed":
		runFeedCmd(ctx, args)
	case "lock":
		runLockCmd(ctx, args)
	case "blob":
		runBlobCmd(ctx, args)
	case "version":
		printJSON(map[string]any{"protocol": "swarmfeed/0.3", "schema_version": core.SchemaVersion})
	default:
		printUsage()
		os.Exit(1)
	}
}

func runSessionSentinel(ctx context.Context, store *core.Store, agentID, profile string, cliPIDFlag int) {
	holderID := core.NewID("sentinel")

	// Resolve parent CLI process identity (B3): explicit --cli-pid > existing live DB cli_pid > env/ancestor detection.
	cliPID := cliPIDFlag
	var cliStartNS int64
	if cliPID > 0 {
		if st, err := core.ProcessStartTimeNS(cliPID); err == nil && st > 0 {
			cliStartNS = st
		} else {
			// Never track (pid, 0): if target PID is already gone or unreadable, leave untracked or fail cleanly.
			cliPID = 0
		}
	} else {
		if agents, err := store.AgentList(ctx, core.AgentListFilter{}); err == nil {
			for _, a := range agents {
				if a.AgentID == agentID {
					if a.CLIPID > 0 && core.ProcessAlive(a.CLIPID, a.CLIStartedAtNS) {
						cliPID = a.CLIPID
						cliStartNS = a.CLIStartedAtNS
					} else {
						cliPID, cliStartNS = core.DetectCallerCLI(a.CLIHarness)
					}
					break
				}
			}
		}
	}

	sentPID := os.Getpid()
	sentStartNS, _ := core.ProcessStartTimeNS(sentPID)
	logonID := core.CurrentLogonSessionID()

	// B2 + B5: Immediate heartbeat BEFORE first sweep (validates agent exists and atomically claims sentinel slot).
	if _, err := store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{
		AgentID:             agentID,
		Status:              core.StatusOnline,
		CLIPID:              cliPID,
		CLIStartedAtNS:      cliStartNS,
		SentinelPID:         sentPID,
		SentinelStartedAtNS: sentStartNS,
		ClaimSentinel:       true,
		LogonSessionID:      logonID,
	}); err != nil {
		if core.IsReason(err, "SENTINEL_ALREADY_ACTIVE") {
			fmt.Fprintf(os.Stderr, "[swarmctl] sentinel already active for agent=%s; exiting duplicate\n", agentID)
			return
		}
		die(fmt.Errorf("sentinel startup heartbeat failed for %s: %w", agentID, err))
	}

	hbInterval := time.Duration(store.Cfg.LeaseHeartbeatMs) * time.Millisecond
	if hbInterval <= 0 {
		hbInterval = 15 * time.Second
	}
	hbTicker := time.NewTicker(hbInterval)
	sweepTicker := time.NewTicker(3 * time.Second)
	defer hbTicker.Stop()
	defer sweepTicker.Stop()

	fmt.Fprintf(os.Stderr, "[swarmctl] sentinel running for agent=%s profile=%s holder=%s cli_pid=%d\n", agentID, profile, holderID, cliPID)
	for {
		select {
		case <-ctx.Done():
			// B1: Signal-driven exit (SIGINT/SIGTERM/SIGHUP/CTRL_CLOSE_EVENT) is NOT an intentional DONE;
			// mark OFFLINE and preserve file locks.
			// On Unix, hard-killing the parent CLI (`kill -9`) tears down its child PTY (`fdfree`/`exit_files`)
			// and delivers SIGHUP to this sentinel right as the kernel finishes marking the CLI dead/zombie.
			// Poll ProcessAlive briefly so a dead/dying parent CLI records empty shutdown_reason (STATE=crashed)
			// instead of "signal" (STATE=closed).
			reason := classifySentinelSignalReason(cliPID, cliStartNS, core.ProcessAlive, 250*time.Millisecond, 25*time.Millisecond)
			_, _ = store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
				AgentID:              agentID,
				Status:               core.StatusOffline,
				ShutdownReason:       reason,
				CLIPID:               cliPID,
				CLIStartedAtNS:       cliStartNS,
				SentinelPID:          sentPID,
				SentinelStartedAtNS:  sentStartNS,
				RequireSentinelOwner: true,
			})
			return
		case <-hbTicker.C:
			hb, err := store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{
				AgentID:              agentID,
				CLIPID:               cliPID,
				CLIStartedAtNS:       cliStartNS,
				SentinelPID:          sentPID,
				SentinelStartedAtNS:  sentStartNS,
				RequireSentinelOwner: true,
				LogonSessionID:       logonID,
			})
			if err != nil {
				if core.IsReason(err, "AGENT_NOT_FOUND") {
					die(fmt.Errorf("sentinel stopping: %w", err))
				}
				if core.IsReason(err, "SENTINEL_SUPERSEDED") {
					fmt.Fprintf(os.Stderr, "[swarmctl] sentinel superseded for agent=%s; stepping down\n", agentID)
					return
				}
				fmt.Fprintf(os.Stderr, "[swarmctl] sentinel heartbeat error for %s: %v\n", agentID, err)
				continue
			}
			if hb != nil && hb.Status == core.StatusDone {
				return
			}
		case <-sweepTicker.C:
			// B3: Exit cleanly if our parent CLI process died (never leave orphaned zombie sentinels).
			// R1: RequireSentinelOwner ensures a superseded sentinel steps down without marking a newer CLI OFFLINE.
			if cliPID > 0 && !core.ProcessAlive(cliPID, cliStartNS) {
				fmt.Fprintf(os.Stderr, "[swarmctl] parent CLI pid=%d exited; stopping sentinel for %s\n", cliPID, agentID)
				_, _ = store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
					AgentID:              agentID,
					Status:               core.StatusOffline,
					CLIPID:               cliPID,
					CLIStartedAtNS:       cliStartNS,
					SentinelPID:          sentPID,
					SentinelStartedAtNS:  sentStartNS,
					RequireSentinelOwner: true,
				})
				return
			}
			_, _ = store.SweepOnce(ctx, holderID, nil)
		}
	}
}

// classifySentinelSignalReason decides whether a sentinel signal exit should record
// ShutdownReasonSignal ("signal" -> STATE=closed) or "" (STATE=crashed).
// If the sentinel tracks a parent CLI (cliPID > 0, cliStartNS > 0) that is already dead
// or finishes dying within waitWindow (covering Unix exit_files/fdfree SIGHUP delivery
// immediately before EXIT_ZOMBIE/SZOMB), return "" so `swarmctl recover` classifies it as crashed.
// Untracked sentinels (cliPID == 0) always return ShutdownReasonSignal (and classify as STATE=unknown
// once heartbeats expire since cli_pid is unrecorded).
func classifySentinelSignalReason(cliPID int, cliStartNS int64, aliveFn func(int, int64) bool, waitWindow, pollInterval time.Duration) string {
	if cliPID <= 0 || cliStartNS <= 0 || aliveFn == nil {
		return core.ShutdownReasonSignal
	}
	if !aliveFn(cliPID, cliStartNS) {
		return ""
	}
	if waitWindow <= 0 {
		return core.ShutdownReasonSignal
	}
	if pollInterval <= 0 {
		pollInterval = 25 * time.Millisecond
	}
	deadline := time.Now().Add(waitWindow)
	for time.Now().Before(deadline) {
		remaining := time.Until(deadline)
		sleep := pollInterval
		if remaining < sleep {
			sleep = remaining
		}
		if sleep > 0 {
			time.Sleep(sleep)
		}
		if !aliveFn(cliPID, cliStartNS) {
			return ""
		}
	}
	return core.ShutdownReasonSignal
}

func runAgentCmd(ctx context.Context, args []string) {
	if len(args) < 1 {
		die(fmt.Errorf("usage: swarmctl agent <register|heartbeat|set-role|list> [json|--flags]"))
	}

	switch args[0] {
	case "register":
		var req core.AgentRegisterRequest
		if len(args) > 1 && strings.HasPrefix(args[1], "-") && args[1] != "-" {
			fs := flag.NewFlagSet("agent register", flag.ExitOnError)
			agentID := fs.String("agent", "", "optional explicit agent_id")
			profile := fs.String("profile", "", "optional profile label")
			sessionID := fs.String("session", "", "optional session_id")
			harness := fs.String("harness", "", "CLI harness (auto-detected when omitted)")
			model := fs.String("model", "", "optional model name")
			provider := fs.String("provider", "", "optional model provider")
			cliPID := fs.Int("cli-pid", 0, "optional parent CLI PID")
			_ = fs.Parse(args[1:])
			req = core.AgentRegisterRequest{
				AgentID:    strings.TrimSpace(*agentID),
				Profile:    strings.TrimSpace(*profile),
				SessionID:  strings.TrimSpace(*sessionID),
				CLIHarness: strings.TrimSpace(*harness),
				CLIPID:     *cliPID,
				Model: core.ModelInfo{
					Provider: strings.TrimSpace(*provider),
					Name:     strings.TrimSpace(*model),
				},
			}
			if os.Getenv("SWARM_DISABLE_ENV_CAPTURE") == "" && req.CLIHarness == "" {
				detH, detPID, detST := core.DetectCallerHarnessAndCLI("")
				req.CLIHarness = detH
				if req.CLIPID == 0 && detPID > 0 && detST > 0 {
					req.CLIPID = detPID
					req.CLIStartedAtNS = detST
				}
			}
		} else {
			mustDecodeJSONArg(args[1:], &req)
		}
		store := openStore(true)
		defer store.Close()
		if os.Getenv("SWARM_DISABLE_ENV_CAPTURE") == "" {
			core.EnrichRegisterRequestFromEnv(&req)
		}
		res, err := store.AgentRegister(ctx, req)
		mustPrintOrDie(res, err)
	case "heartbeat":
		store := openStore(false)
		defer store.Close()
		var req core.AgentHeartbeatRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.AgentHeartbeat(ctx, req)
		mustPrintOrDie(res, err)
	case "set-role":
		store := openStore(false)
		defer store.Close()
		var req struct {
			AgentID string        `json:"agent_id"`
			Role    core.RoleSpec `json:"role"`
		}
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.AgentSetRole(ctx, req.AgentID, req.Role)
		mustPrintOrDie(res, err)
	case "list":
		store := openStore(false)
		defer store.Close()
		var filter core.AgentListFilter
		if len(args) > 1 {
			mustDecodeJSONArg(args[1:], &filter)
		}
		res, err := store.AgentList(ctx, filter)
		mustPrintOrDie(res, err)
	default:
		die(fmt.Errorf("unknown agent subcommand %q", args[0]))
	}
}

func runJobCmd(ctx context.Context, args []string) {
	if len(args) < 1 {
		die(fmt.Errorf("usage: swarmctl job <submit|bid|update|answer|handoff|attach|rate|verify-merge|get> <json>"))
	}
	store := openStore(false)
	defer store.Close()

	switch args[0] {
	case "submit":
		var req core.JobSubmitRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobSubmit(ctx, req)
		mustPrintOrDie(res, err)
	case "bid":
		var req core.JobBid
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobBid(ctx, req)
		mustPrintOrDie(res, err)
	case "update":
		var req core.JobUpdateRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobUpdate(ctx, req)
		mustPrintOrDie(res, err)
	case "answer":
		var req core.JobAnswerQuestionRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobAnswerQuestion(ctx, req)
		mustPrintOrDie(res, err)
	case "handoff":
		var req core.JobHandoffRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobHandoff(ctx, req)
		mustPrintOrDie(res, err)
	case "attach":
		var req core.JobAttachRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobAttach(ctx, req)
		mustPrintOrDie(res, err)
	case "rate":
		var req core.JobRateRequest
		mustDecodeJSONArg(args[1:], &req)
		err := store.JobRate(ctx, req)
		mustPrintOrDie(map[string]any{"ok": true}, err)
	case "verify-merge":
		var req struct {
			JobID        string `json:"job_id"`
			FencingToken int64  `json:"fencing_token"`
			HeadSHA      string `json:"head_sha"`
		}
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.JobVerifyMerge(ctx, req.JobID, req.FencingToken, req.HeadSHA)
		mustPrintOrDie(res, err)
	case "get":
		if len(args) < 2 {
			die(fmt.Errorf("usage: swarmctl job get <job_id>"))
		}
		res, err := store.GetJob(ctx, args[1])
		mustPrintOrDie(res, err)
	default:
		die(fmt.Errorf("unknown job subcommand %q", args[0]))
	}
}

func runBoardCmd(ctx context.Context, args []string) {
	if len(args) < 1 {
		die(fmt.Errorf("usage: swarmctl board <post|edit|search> <json>"))
	}
	store := openStore(false)
	defer store.Close()

	switch args[0] {
	case "post":
		var req core.BoardPostRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.BoardPost(ctx, req)
		mustPrintOrDie(res, err)
	case "edit":
		var req core.BoardEditRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.BoardEdit(ctx, req)
		mustPrintOrDie(res, err)
	case "search":
		var req core.BoardSearchRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.BoardSearch(ctx, req)
		mustPrintOrDie(res, err)
	default:
		die(fmt.Errorf("unknown board subcommand %q", args[0]))
	}
}

func runFeedCmd(ctx context.Context, args []string) {
	if len(args) < 1 || args[0] != "pull" {
		die(fmt.Errorf("usage: swarmctl feed pull <json>"))
	}
	store := openStore(false)
	defer store.Close()
	var req core.FeedPullRequest
	mustDecodeJSONArg(args[1:], &req)
	res, err := store.FeedPull(ctx, req)
	mustPrintOrDie(res, err)
}

func runLockCmd(ctx context.Context, args []string) {
	if len(args) < 1 {
		die(fmt.Errorf("usage: swarmctl lock <acquire|release> <json>"))
	}
	store := openStore(false)
	defer store.Close()
	switch args[0] {
	case "acquire":
		var req struct {
			AgentID      string   `json:"agent_id"`
			WorktreeRoot string   `json:"worktree_root"`
			Paths        []string `json:"paths"`
			TTLMs        int      `json:"ttl_ms"`
		}
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.LockAcquire(ctx, req.AgentID, req.WorktreeRoot, req.Paths, req.TTLMs)
		mustPrintOrDie(res, err)
	case "release":
		var req struct {
			AgentID      string   `json:"agent_id"`
			WorktreeRoot string   `json:"worktree_root"`
			Paths        []string `json:"paths"`
		}
		mustDecodeJSONArg(args[1:], &req)
		n, err := store.LockRelease(ctx, req.AgentID, req.WorktreeRoot, req.Paths)
		mustPrintOrDie(map[string]any{"released": n}, err)
	default:
		die(fmt.Errorf("unknown lock subcommand %q", args[0]))
	}
}

func runBlobCmd(ctx context.Context, args []string) {
	if len(args) < 1 {
		die(fmt.Errorf("usage: swarmctl blob <put|get> ..."))
	}
	store := openStore(false)
	defer store.Close()
	switch args[0] {
	case "put":
		data, err := io.ReadAll(os.Stdin)
		if err != nil {
			die(err)
		}
		res, err := store.BlobPut(data, "application/octet-stream")
		mustPrintOrDie(res, err)
	case "get":
		if len(args) < 2 {
			die(fmt.Errorf("usage: swarmctl blob get <blob:sha256:...>"))
		}
		res, err := store.BlobGet(args[1])
		if err != nil {
			die(err)
		}
		_, _ = os.Stdout.Write(res.Content)
	default:
		die(fmt.Errorf("unknown blob subcommand %q", args[0]))
	}
}

func openStore(autoInit bool) *core.Store {
	s, err := core.Open(core.OpenOptions{AutoInit: autoInit})
	if err != nil {
		die(err)
	}
	return s
}

func mustDecodeJSONArg(args []string, dst any) {
	var raw []byte
	var err error
	if len(args) > 0 && args[0] != "-" {
		raw = []byte(args[0])
	} else {
		raw, err = io.ReadAll(os.Stdin)
		if err != nil {
			die(err)
		}
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		raw = []byte("{}")
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		die(fmt.Errorf("invalid JSON input: %w", err))
	}
}

func mustPrintOrDie(v any, err error) {
	if err != nil {
		die(err)
	}
	printJSON(v)
}

func printJSON(v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
}

func die(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}

func printUsage() {
	fmt.Fprintln(os.Stderr, `swarmctl (SwarmFeed v0.3) — Multi-CLI SwarmFeed Coordinator

Quick Start (1 command for first start — create/join swarm, start sentinel, and listen):
  swarmctl up [--agent <id>] [--role "<title>"] [--tags a,b] [--wait]
    Idempotently initializes .swarm/, auto-detects CLI harness & PID, registers (use --agent <id>
    to rejoin an existing named identity), starts a detached heartbeat sentinel when a parent CLI
    is detected, and (with --wait) listens indefinitely (ready JSON on stderr, WaitResult JSON on
    stdout; exit 0=woken, 2=timeout, 3=stopped).
    After a wake event, re-arm with: swarmctl wait --agent <id> --after-seq <latest_inbox_seq>

Commands:
  up [--agent <id>] [--role "<t>"] [--wait]   One-command init + register + sentinel (+ optional wait)
  install [--clis claude,antigravity,codex]   Configure global MCP, SKILL.md & dormant hooks
  init [--dir <path>]                         Initialize .swarm/ in current git repo (zero git diff)
  mcp                                         Start stdio MCP server (+ heartbeat timer & sweeper)
  hook <claude|agy> <event>                   Fast dormant lifecycle hook handler
  wait --agent <id> --after-seq <N> [--timeout 0] [--cli-pid <p>]  Persistent exit-on-event waiter (0 = indefinite; exit 0=woken, 2=timeout, 3=stopped)
  session start --agent <id> [--cli-pid <p>]  Run persistent Tier 2 heartbeat & sweeper sentinel
  session stop --agent <id>                   Intentionally stop session (DONE + release locks + stop sentinel)
  recover [--dry-run] [--mode tabs|headless]  Reopen crashed CLI sessions in terminal tabs & resume swarm
  ui [--port 0] [--open] [--swarm <path>]     Launch read-only localhost observability dashboard
  sweep                                       Run one elected-sweeper pass
  agent <register|heartbeat|set-role|list>    Agent lifecycle commands (register accepts flags or JSON)
  job <submit|bid|update|answer|handoff|attach|rate|verify-merge|get>
  board <post|edit|search>                    Shared board commands
  feed pull                                   Pull personal "For You" inbox
  lock <acquire|release>                      Worktree-scoped pre-write locks
  blob <put|get>                              Content-addressed artifact store
  version                                     Print protocol & schema version`)
}
