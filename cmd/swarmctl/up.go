package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

// UpResult is returned by `swarmctl up` (to stdout normally, or as a compact 1-line JSON ready header to stderr when --wait is set).
type UpResult struct {
	Initialized           bool                   `json:"initialized"`
	SwarmHome             string                 `json:"swarm_home"`
	AgentID               string                 `json:"agent_id"`
	Profile               string                 `json:"profile"`
	CLIHarness            string                 `json:"cli_harness"`
	CLIPID                int                    `json:"cli_pid,omitempty"`
	Sentinel              string                 `json:"sentinel"` // started | already_running | skipped | failed
	SentinelReason        string                 `json:"sentinel_reason,omitempty"`
	SentinelError         string                 `json:"sentinel_error,omitempty"`
	CurrentInboxSeq       int64                  `json:"current_inbox_seq"`
	Peers                 []core.AgentProfile    `json:"peers"`
	OwnedJobs             []core.OwnedJobSummary `json:"owned_jobs,omitempty"`
	ReclaimedJobIDs       []string               `json:"reclaimed_job_ids,omitempty"`
	CatchupPack           []core.BoardPost       `json:"catchup_pack,omitempty"`
	RolePromptRecommended bool                   `json:"role_prompt_recommended"`
	WaitCommand           string                 `json:"wait_command"`
}

func runUpCmd(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	dir := fs.String("dir", "", "workspace directory (defaults to cwd)")
	agentIDFlag := fs.String("agent", "", "optional explicit agent_id (use to rejoin an existing named identity; auto-allocates when omitted)")
	profileFlag := fs.String("profile", "", "optional profile label")
	harnessFlag := fs.String("harness", "", "override detected CLI harness (claude-code|antigravity-cli|codex-cli|copilot-cli|custom)")
	modelFlag := fs.String("model", "", "optional model name")
	providerFlag := fs.String("provider", "", "optional model provider")
	roleTitle := fs.String("role", "", "optional role title (merged with stored role; persists via agent_set_role)")
	roleDesc := fs.String("role-desc", "", "optional role description (merged with stored role)")
	tagsCSV := fs.String("tags", "", "optional comma-separated role tags (merged with stored role)")
	cliPIDFlag := fs.Int("cli-pid", 0, "optional parent CLI PID override (must be a running process)")
	noSentinel := fs.Bool("no-sentinel", false, "do not spawn background Tier 2 heartbeat sentinel")
	waitFlag := fs.Bool("wait", false, "immediately enter indefinite wake wait loop after registering (first start; re-arm after wakes with `swarmctl wait`)")
	afterSeqFlag := fs.Int64("after-seq", -1, "optional inbox cursor for --wait (-1 = start at current_inbox_seq)")
	timeoutS := fs.Int("timeout", 0, "wait timeout in seconds when --wait is set (0 = indefinite)")
	pollMs := fs.Int("poll-ms", 500, "wait poll interval in milliseconds when --wait is set")
	_ = fs.Parse(args)

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })

	if *cliPIDFlag < 0 {
		die(fmt.Errorf("--cli-pid must be >= 0"))
	}
	if *timeoutS < 0 {
		die(fmt.Errorf("--timeout must be >= 0"))
	}

	// S1: Validate explicit --cli-pid BEFORE initializing or registering so a dead PID never causes partial side effects.
	cliPID := *cliPIDFlag
	var cliStartNS int64
	if cliPID > 0 {
		st, err := core.ProcessStartTimeNS(cliPID)
		if err != nil || st <= 0 {
			die(fmt.Errorf("--cli-pid %d is not a running process", cliPID))
		}
		cliStartNS = st
	}

	swarmHome, _, err := core.ResolveSwarmHome(*dir)
	if err != nil {
		die(err)
	}
	dbPath := filepath.Join(swarmHome, "swarm.db")
	_, statErr := os.Stat(dbPath)
	createdNew := os.IsNotExist(statErr)
	if createdNew {
		if _, err := core.InitSwarmHome(*dir); err != nil {
			die(err)
		}
	}

	store, err := core.Open(core.OpenOptions{SwarmHome: swarmHome, AutoInit: false})
	if err != nil {
		die(err)
	}
	defer store.Close()

	// Resolve caller harness, parent CLI PID, resume handle, and logon session.
	harness := strings.TrimSpace(*harnessFlag)
	var (
		resumeHandle *core.ResumeHandle
		refSource    string
		logonID      string
	)
	if os.Getenv("SWARM_DISABLE_ENV_CAPTURE") == "" {
		detHarness, detPID, detStartNS := core.DetectCallerHarnessAndCLI(harness)
		if harness == "" {
			harness = detHarness
		}
		if cliPID == 0 && detPID > 0 && detStartNS > 0 {
			cliPID = detPID
			cliStartNS = detStartNS
		}
		resumeHandle, refSource = core.DetectEnvResumeHandle(harness, "")
		logonID = core.CurrentLogonSessionID()
	}
	if harness == "" {
		harness = "custom"
	}

	agentID := strings.TrimSpace(*agentIDFlag)
	profile := strings.TrimSpace(*profileFlag)
	var (
		sessionID    string
		matchedAgent *core.AgentProfile
	)

	// Idempotent identity reuse: re-running `swarmctl up` in the same CLI session reuses the existing agent row
	// (preserving its stored model, role, and session_id) instead of spawning duplicate ghost agents.
	if agents, err := store.AgentList(ctx, core.AgentListFilter{AgentTier: core.TierOrchestrator}); err == nil {
		if agentID != "" {
			for i := range agents {
				if agents[i].AgentID == agentID {
					matchedAgent = &agents[i]
					break
				}
			}
		} else {
			for i := range agents {
				a := &agents[i]
				matchedCLI := cliPID > 0 && cliStartNS > 0 && a.CLIPID == cliPID && a.CLIStartedAtNS == cliStartNS
				matchedResume := resumeHandle != nil && resumeHandle.SessionRef != "" &&
					a.ResumeHandle != nil && a.ResumeHandle.SessionRef == resumeHandle.SessionRef
				if matchedCLI || matchedResume {
					matchedAgent = a
					break
				}
			}
		}
	}

	var model core.ModelInfo
	if matchedAgent != nil {
		agentID = matchedAgent.AgentID
		sessionID = matchedAgent.SessionID
		if profile == "" {
			profile = matchedAgent.Profile
		}
		// B2: Preserve stored model (provider, name, context_window, capabilities) unless overridden via flags.
		model = matchedAgent.Model
	}
	if visited["provider"] {
		model.Provider = strings.TrimSpace(*providerFlag)
	}
	if visited["model"] {
		model.Name = strings.TrimSpace(*modelFlag)
	}

	workspaceRoot := filepath.ToSlash(filepath.Dir(swarmHome))
	req := core.AgentRegisterRequest{
		AgentID:          agentID,
		Profile:          profile,
		SessionID:        sessionID,
		AgentTier:        core.TierOrchestrator,
		WorkspaceRoot:    workspaceRoot,
		CLIHarness:       harness,
		WakeMode:         core.WakeModeWaitLoop,
		ResumeHandle:     resumeHandle,
		SessionRefSource: refSource,
		CLIPID:           cliPID,
		CLIStartedAtNS:   cliStartNS,
		LogonSessionID:   logonID,
		Model:            model,
	}

	regRes, err := store.AgentRegister(ctx, req)
	if err != nil {
		die(err)
	}

	// B3: Merge provided --role/--role-desc/--tags into stored role and skip AgentSetRole when unchanged.
	if visited["role"] || visited["role-desc"] || visited["tags"] {
		merged := regRes.Agent.Role
		merged.Source = core.RoleHumanDefined
		if visited["role"] {
			merged.Title = strings.TrimSpace(*roleTitle)
		}
		if visited["role-desc"] {
			merged.Description = strings.TrimSpace(*roleDesc)
		}
		if visited["tags"] {
			var tags []string
			for _, raw := range strings.Split(*tagsCSV, ",") {
				if t := strings.TrimSpace(raw); t != "" {
					tags = append(tags, t)
				}
			}
			merged.Tags = tags
		}
		if !rolesEqual(regRes.Agent.Role, merged) {
			if _, err := store.AgentSetRole(ctx, regRes.Agent.AgentID, merged); err != nil {
				die(err)
			}
		}
		regRes.RolePromptRecommended = false
	}

	// Spawn detached Tier 2 sentinel unless skipped, already alive, or no parent CLI PID is known (S1).
	sentinelStatus := "skipped"
	sentinelReason := ""
	sentinelErr := ""
	if *noSentinel {
		sentinelReason = "no_sentinel_flag"
	} else if regRes.Agent.SentinelPID > 0 && core.ProcessAlive(regRes.Agent.SentinelPID, regRes.Agent.SentinelStartedAtNS) {
		sentinelStatus = "already_running"
	} else if regRes.Agent.CLIPID <= 0 {
		// S1: Never detach an un-reapable orphan sentinel when no parent CLI PID was detected or supplied.
		sentinelStatus = "skipped"
		sentinelReason = "no_cli_pid_detected"
	} else {
		selfExe, exeErr := os.Executable()
		if exeErr == nil {
			if resolved, err := filepath.EvalSymlinks(selfExe); err == nil {
				selfExe = resolved
			}
			ap := core.RecoverAgentPlan{
				AgentID: regRes.Agent.AgentID,
				Profile: regRes.Agent.Profile,
				CLIPID:  regRes.Agent.CLIPID,
			}
			if err := spawnDetachedSentinel(selfExe, store.SwarmHome, ap); err != nil {
				sentinelStatus = "failed"
				sentinelErr = err.Error()
			} else {
				sentinelStatus = "started"
			}
		} else {
			sentinelStatus = "failed"
			sentinelErr = exeErr.Error()
		}
	}

	upRes := UpResult{
		Initialized:           createdNew,
		SwarmHome:             store.SwarmHome,
		AgentID:               regRes.Agent.AgentID,
		Profile:               regRes.Agent.Profile,
		CLIHarness:            regRes.Agent.CLIHarness,
		CLIPID:                regRes.Agent.CLIPID,
		Sentinel:              sentinelStatus,
		SentinelReason:        sentinelReason,
		SentinelError:         sentinelErr,
		CurrentInboxSeq:       regRes.CurrentInboxSeq,
		Peers:                 regRes.Peers,
		OwnedJobs:             regRes.OwnedJobs,
		ReclaimedJobIDs:       regRes.ReclaimedJobIDs,
		CatchupPack:           regRes.CatchupPack,
		RolePromptRecommended: regRes.RolePromptRecommended,
		WaitCommand:           fmt.Sprintf("swarmctl wait --agent %s --after-seq %d", regRes.Agent.AgentID, regRes.CurrentInboxSeq),
	}

	if !*waitFlag {
		printJSON(upRes)
		return
	}

	// In --wait mode: emit compact 1-line ready JSON to stderr immediately (so background launchers see
	// instant confirmation), then enter the indefinite wake loop and emit pure WaitResult JSON to stdout.
	if b, err := json.Marshal(upRes); err == nil {
		fmt.Fprintf(os.Stderr, "%s\n", string(b))
	}

	cursor := regRes.CurrentInboxSeq
	if *afterSeqFlag >= 0 {
		cursor = *afterSeqFlag
	}
	// N6: Always pass the exact resolved (CLIPID, CLIStartedAtNS) pair.
	waitRes, err := store.WaitWithOptions(ctx, core.WaitOptions{
		AgentID:        regRes.Agent.AgentID,
		AfterSeq:       cursor,
		Timeout:        time.Duration(*timeoutS) * time.Second,
		PollInterval:   time.Duration(*pollMs) * time.Millisecond,
		CLIPID:         regRes.Agent.CLIPID,
		CLIStartedAtNS: regRes.Agent.CLIStartedAtNS,
	})
	if err != nil {
		die(err)
	}
	printJSON(waitRes)
	switch waitRes.Status {
	case "timeout":
		os.Exit(2)
	case "stopped":
		os.Exit(3)
	}
}

func rolesEqual(a, b core.RoleSpec) bool {
	if a.Source != b.Source || a.Title != b.Title || a.Description != b.Description {
		return false
	}
	if len(a.Tags) == 0 && len(b.Tags) == 0 {
		return true
	}
	return reflect.DeepEqual(a.Tags, b.Tags)
}
