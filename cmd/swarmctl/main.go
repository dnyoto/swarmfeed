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
	"syscall"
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

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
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
		store, err := core.Open(core.OpenOptions{SwarmHome: home, AutoInit: true})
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
		timeoutS := fs.Int("timeout", 180, "timeout in seconds")
		pollMs := fs.Int("poll-ms", 500, "polling interval in milliseconds")
		_ = fs.Parse(args)
		store := openStore(false)
		defer store.Close()
		res, err := store.Wait(ctx, *agentID, *afterSeq, time.Duration(*timeoutS)*time.Second, time.Duration(*pollMs)*time.Millisecond)
		if err != nil {
			die(err)
		}
		printJSON(res)
		if res.Status == "timeout" {
			os.Exit(2)
		}

	case "session":
		if len(args) < 1 || args[0] != "start" {
			die(fmt.Errorf("usage: swarmctl session start --agent <agent_id> [--profile <p>] [--cli-pid <pid>]"))
		}
		fs := flag.NewFlagSet("session start", flag.ExitOnError)
		agentID := fs.String("agent", "", "agent_id to heartbeat")
		profile := fs.String("profile", "", "optional profile label")
		_ = fs.Int("cli-pid", 0, "optional parent CLI PID")
		_ = fs.Parse(args[1:])
		if *agentID == "" {
			die(fmt.Errorf("--agent is required"))
		}
		store := openStore(true)
		defer store.Close()
		runSessionSentinel(ctx, store, *agentID, *profile)

	case "sweep":
		fs := flag.NewFlagSet("sweep", flag.ExitOnError)
		holder := fs.String("holder", core.NewID("cli-sweep"), "sweeper holder id")
		_ = fs.Parse(args)
		store := openStore(false)
		defer store.Close()
		res, err := store.SweepOnce(ctx, *holder, nil)
		mustPrintOrDie(res, err)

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

func runSessionSentinel(ctx context.Context, store *core.Store, agentID, profile string) {
	holderID := core.NewID("sentinel")
	hbInterval := time.Duration(store.Cfg.LeaseHeartbeatMs) * time.Millisecond
	if hbInterval <= 0 {
		hbInterval = 15 * time.Second
	}
	hbTicker := time.NewTicker(hbInterval)
	sweepTicker := time.NewTicker(3 * time.Second)
	defer hbTicker.Stop()
	defer sweepTicker.Stop()

	fmt.Fprintf(os.Stderr, "[swarmctl] sentinel running for agent=%s profile=%s holder=%s\n", agentID, profile, holderID)
	for {
		select {
		case <-ctx.Done():
			_, _ = store.AgentHeartbeat(context.Background(), core.AgentHeartbeatRequest{
				AgentID: agentID,
				Status:  core.StatusDone,
			})
			return
		case <-hbTicker.C:
			_, _ = store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: agentID})
		case <-sweepTicker.C:
			_, _ = store.SweepOnce(ctx, holderID, nil)
		}
	}
}

func runAgentCmd(ctx context.Context, args []string) {
	if len(args) < 1 {
		die(fmt.Errorf("usage: swarmctl agent <register|heartbeat|set-role|list> [json|--flags]"))
	}
	store := openStore(args[0] == "register")
	defer store.Close()

	switch args[0] {
	case "register":
		var req core.AgentRegisterRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.AgentRegister(ctx, req)
		mustPrintOrDie(res, err)
	case "heartbeat":
		var req core.AgentHeartbeatRequest
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.AgentHeartbeat(ctx, req)
		mustPrintOrDie(res, err)
	case "set-role":
		var req struct {
			AgentID string        `json:"agent_id"`
			Role    core.RoleSpec `json:"role"`
		}
		mustDecodeJSONArg(args[1:], &req)
		res, err := store.AgentSetRole(ctx, req.AgentID, req.Role)
		mustPrintOrDie(res, err)
	case "list":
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

Commands:
  install [--clis claude,antigravity,codex]   Configure global MCP, SKILL.md & dormant hooks
  init [--dir <path>]                         Initialize .swarm/ in current git repo (zero git diff)
  mcp                                         Start stdio MCP server (+ heartbeat timer & sweeper)
  hook <claude|agy> <event>                   Fast dormant lifecycle hook handler
  wait --agent <id> --after-seq <N>           Cursor-safe exit-on-event waiter (wakeable lanes only)
  session start --agent <id>                  Run persistent Tier 2 heartbeat & sweeper sentinel
  sweep                                       Run one elected-sweeper pass
  agent <register|heartbeat|set-role|list>    Agent lifecycle commands
  job <submit|bid|update|answer|handoff|attach|rate|verify-merge|get>
  board <post|edit|search>                    Shared board commands
  feed pull                                   Pull personal "For You" inbox
  lock <acquire|release>                      Worktree-scoped pre-write locks
  blob <put|get>                              Content-addressed artifact store
  version                                     Print protocol & schema version`)
}
