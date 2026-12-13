package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

const (
	RecoverStateAlive        = "alive"
	RecoverStateSentinelOnly = "sentinel-only"
	RecoverStateRecovering   = "recovering"
	RecoverStateCrashed      = "crashed"
	RecoverStateClosed       = "closed"
	RecoverStateStopped      = "stopped"
	RecoverStateDormant      = "dormant"
	RecoverStateUnknown      = "unknown"

	RecoverActionSkip            = "skip"
	RecoverActionLaunch          = "launch"
	RecoverActionLaunchFresh     = "launch-fresh"
	RecoverActionRestartSentinel = "restart-sentinel"
	RecoverActionUnresolved      = "unresolved"

	DefaultLaunchTokenTTL = 2 * time.Minute
)

// RecoverOptions configures PlanRecovery and PrepareRecovery.
type RecoverOptions struct {
	IncludeClosed  bool
	IncludeUnknown bool
	IncludeDone    bool
	AllowFresh     bool
	Headless       bool
	AgentFilter    string
	GraceDuration  time.Duration
	WorkspaceRoot  string
	CurrentLogonID string
	ProcAliveFn    func(pid int, startedAtNS int64) bool
}

// RecoverQuestionDetail carries full open question context inside SESSION_RECOVERED (R4 / non-blocking).
type RecoverQuestionDetail struct {
	QuestionID string   `json:"question_id"`
	JobID      string   `json:"job_id"`
	AskedBy    string   `json:"asked_by"`
	Prompt     string   `json:"prompt"`
	Options    []string `json:"options,omitempty"`
}

// RecoverAgentPlan describes the classified state and planned action for one orchestrator.
type RecoverAgentPlan struct {
	AgentID          string            `json:"agent_id"`
	Profile          string            `json:"profile"`
	Harness          string            `json:"harness"`
	Status           string            `json:"status"`
	State            string            `json:"state"`
	Action           string            `json:"action"`
	LaunchMode       string            `json:"launch_mode,omitempty"`
	SessionRef       string            `json:"session_ref,omitempty"`
	SessionRefSource string            `json:"session_ref_source,omitempty"`
	CLIPID           int               `json:"cli_pid,omitempty"`
	CLIStartedAtNS   int64             `json:"cli_started_at_ns,omitempty"`
	LastSeen         string            `json:"last_seen,omitempty"`
	OwnedJobs        []OwnedJobSummary `json:"owned_jobs,omitempty"`
	OpenQuestions    []RecoverQuestionDetail `json:"open_questions,omitempty"`
	LockConflicts    []LockConflict    `json:"lock_conflicts,omitempty"`
	Token            string            `json:"token,omitempty"`
	CommandPreview   string            `json:"command_preview,omitempty"`
	ManualHint       string            `json:"manual_hint,omitempty"`
	Reason           string            `json:"reason,omitempty"`
}

// RecoverPlan is the full recovery plan returned by PlanRecovery / PrepareRecovery.
type RecoverPlan struct {
	WorkspaceRoot        string             `json:"workspace_root"`
	MigrationNeeded      bool               `json:"migration_needed,omitempty"`
	CurrentSchemaVersion int                `json:"current_schema_version,omitempty"`
	TargetSchemaVersion  int                `json:"target_schema_version,omitempty"`
	RecoveryGraceUntil   string             `json:"recovery_grace_until,omitempty"`
	Agents               []RecoverAgentPlan `json:"agents"`
	ToLaunch             int                `json:"to_launch"`
	SentinelOnly         int                `json:"sentinel_only"`
	Skipped              int                `json:"skipped"`
	Unresolved           int                `json:"unresolved"`
}

// RecoveryLaunch is a single-use trampoline record stored in recovery_launches.
type RecoveryLaunch struct {
	Token      string `json:"token"`
	AgentID    string `json:"agent_id"`
	Profile    string `json:"profile"`
	Harness    string `json:"harness"`
	SessionRef string `json:"session_ref"`
	Cwd        string `json:"cwd"`
	Mode       string `json:"mode"`
	CreatedAt  string `json:"created_at"`
	ExpiresAt  string `json:"expires_at"`
}

func (opts *RecoverOptions) withDefaults(s *Store) RecoverOptions {
	out := *opts
	if out.GraceDuration <= 0 {
		out.GraceDuration = time.Duration(s.coldStartGraceMs()) * time.Millisecond
	}
	if out.WorkspaceRoot == "" {
		out.WorkspaceRoot = filepath.Dir(s.SwarmHome)
	}
	out.WorkspaceRoot = filepath.Clean(out.WorkspaceRoot)
	if out.CurrentLogonID == "" {
		out.CurrentLogonID = CurrentLogonSessionID()
	}
	if out.ProcAliveFn == nil {
		out.ProcAliveFn = ProcessAlive
	}
	return out
}

// PlanRecovery computes a strictly read-only recovery plan (used by `swarmctl recover --dry-run`).
// Safe on older schema v2 databases opened with ReadOnly: true (reports MigrationNeeded without migrating).
func (s *Store) PlanRecovery(ctx context.Context, rawOpts RecoverOptions) (*RecoverPlan, error) {
	opts := rawOpts.withDefaults(s)
	var plan *RecoverPlan
	err := s.withReadConn(ctx, func(conn *sql.Conn) error {
		var err error
		plan, err = s.buildRecoveryPlanTx(ctx, conn, opts)
		return err
	})
	return plan, err
}

// PrepareRecovery atomically advances recovery_grace_until, re-acquires active_write_files locks
// (recording peer conflicts without spamming CONFLICT_ALERT), enqueues SESSION_RECOVERED urgent items
// with full owned jobs and open questions, and mints single-use recovery_launches tokens.
func (s *Store) PrepareRecovery(ctx context.Context, rawOpts RecoverOptions) (*RecoverPlan, error) {
	opts := rawOpts.withDefaults(s)
	now := s.Now()
	nowStr := FormatTime(now)
	graceUntil := FormatTime(now.Add(opts.GraceDuration))
	tokenExp := FormatTime(now.Add(DefaultLaunchTokenTTL))
	var plan *RecoverPlan
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var err error
		plan, err = s.buildRecoveryPlanTx(ctx, conn, opts)
		if err != nil {
			return err
		}
		if plan.ToLaunch == 0 && plan.SentinelOnly == 0 {
			return nil
		}

		// 1. Advance swarm-level sweeper_lease.recovery_grace_until.
		var curGrace string
		err = conn.QueryRowContext(ctx, "SELECT recovery_grace_until FROM sweeper_lease WHERE id = 1").Scan(&curGrace)
		if errors.Is(err, sql.ErrNoRows) {
			if _, err := conn.ExecContext(ctx,
				"INSERT INTO sweeper_lease (id, holder_id, expires_at, recovery_grace_until, updated_at) VALUES (1, '', ?, ?, ?)",
				nowStr, graceUntil, nowStr); err != nil {
				return err
			}
			plan.RecoveryGraceUntil = graceUntil
		} else if err != nil {
			return err
		} else {
			effectiveGrace := graceUntil
			if curGrace > effectiveGrace {
				effectiveGrace = curGrace
			}
			if _, err := conn.ExecContext(ctx,
				"UPDATE sweeper_lease SET recovery_grace_until = ?, updated_at = ? WHERE id = 1",
				effectiveGrace, nowStr); err != nil {
				return err
			}
			plan.RecoveryGraceUntil = effectiveGrace
		}

		// 2. For each agent being launched, re-acquire write locks, enqueue SESSION_RECOVERED, and mint token.
		for i := range plan.Agents {
			ap := &plan.Agents[i]
			if ap.Action != RecoverActionLaunch && ap.Action != RecoverActionLaunchFresh {
				continue
			}

			// Re-acquire locks for fingerprint.active_write_files (never drop locks; report peer conflicts quietly).
			agent, err := loadAgentTx(ctx, conn, ap.AgentID)
			if err != nil {
				return err
			}
			if len(agent.Fingerprint.ActiveWriteFiles) > 0 {
				conflicts, err := s.reacquireLocksQuietTx(ctx, conn, ap.AgentID, opts.WorkspaceRoot, agent.Fingerprint.ActiveWriteFiles, opts.GraceDuration)
				if err != nil {
					return err
				}
				ap.LockConflicts = conflicts
			}

			// Enqueue SESSION_RECOVERED urgent inbox item carrying owned jobs, full open questions, and lock conflicts.
			payload := map[string]any{
				"state":          ap.State,
				"launch_mode":    ap.LaunchMode,
				"owned_jobs":     ap.OwnedJobs,
				"open_questions": ap.OpenQuestions,
				"lock_conflicts": ap.LockConflicts,
			}
			bodyBytes, _ := json.MarshalIndent(payload, "", "  ")
			summary := fmt.Sprintf("Session %s recovered (%s): %d owned job(s), %d open question(s)",
				ap.AgentID, ap.LaunchMode, len(ap.OwnedJobs), len(ap.OpenQuestions))
			if len(ap.LockConflicts) > 0 {
				summary += fmt.Sprintf(", %d file lock conflict(s)", len(ap.LockConflicts))
			}

			// Deduplicate any unacked prior SESSION_RECOVERED row for the same agent so repeated recovers stay clean.
			_, _ = conn.ExecContext(ctx,
				"UPDATE inbox_items SET acked_at = ? WHERE recipient_id = ? AND lane = ? AND event_type = 'SESSION_RECOVERED' AND acked_at = ''",
				nowStr, ap.AgentID, LaneUrgent)

			if err := s.enqueueInboxTx(ctx, conn, InboxItem{
				RecipientID: ap.AgentID,
				Lane:        LaneUrgent,
				EventType:   "SESSION_RECOVERED",
				Relevance:   1.0,
				ActionHint:  ActionRespond,
				Reason:      "Coordinated swarmctl recover launch",
				Summary:     summary,
				Body:        string(bodyBytes),
				Critical:    true,
			}); err != nil {
				return err
			}
			wakeAgents = append(wakeAgents, ap.AgentID)

			// Mint single-use trampoline token (stores NO prompt, NO arbitrary binary/extra_args — B4).
			token := NewID("rec")
			if _, err := conn.ExecContext(ctx,
				`INSERT INTO recovery_launches (token, agent_id, harness, session_ref, cwd, mode, created_at, expires_at, consumed_at)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?, '')`,
				token, ap.AgentID, normalizeHarnessKey(ap.Harness), ap.SessionRef, opts.WorkspaceRoot, ap.LaunchMode, nowStr, tokenExp); err != nil {
				return err
			}
			ap.Token = token
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return plan, nil
}

// ConsumeRecoveryLaunch atomically validates and consumes a single-use launch token for `swarmctl _launch`.
// X1/X2/X3: validates identifier format, session_ref format, workspace cwd, and re-checks live agent status
// before consuming so concurrent or duplicate launches never start two CLIs on the same conversation.
func (s *Store) ConsumeRecoveryLaunch(ctx context.Context, token, expectedWorkspaceRoot string) (*RecoveryLaunch, error) {
	return s.consumeRecoveryLaunchWithAlive(ctx, token, expectedWorkspaceRoot, ProcessAlive, CurrentLogonSessionID())
}

func (s *Store) consumeRecoveryLaunchWithAlive(ctx context.Context, token, expectedWorkspaceRoot string, procAliveFn func(int, int64) bool, currentLogonID string) (*RecoveryLaunch, error) {
	if strings.TrimSpace(token) == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "launch token is required")
	}
	if procAliveFn == nil {
		procAliveFn = ProcessAlive
	}
	nowStr := FormatTime(s.Now())
	var out RecoveryLaunch

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var consumedAt string
		err := conn.QueryRowContext(ctx,
			`SELECT token, agent_id, harness, session_ref, cwd, mode, created_at, expires_at, consumed_at
			 FROM recovery_launches WHERE token = ?`, token).
			Scan(&out.Token, &out.AgentID, &out.Harness, &out.SessionRef, &out.Cwd, &out.Mode, &out.CreatedAt, &out.ExpiresAt, &consumedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return NewProtoErr(404, "LAUNCH_TOKEN_NOT_FOUND", token)
		}
		if err != nil {
			return err
		}
		if consumedAt != "" {
			return NewProtoErr(409, "LAUNCH_TOKEN_ALREADY_USED", token)
		}
		if out.ExpiresAt != "" && out.ExpiresAt <= nowStr {
			return NewProtoErr(410, "LAUNCH_TOKEN_EXPIRED", token)
		}
		if !ValidIdentRe.MatchString(out.AgentID) {
			return NewProtoErr(400, "INVALID_ARGUMENT", fmt.Sprintf("invalid agent_id %q", out.AgentID))
		}
		if expectedWorkspaceRoot != "" {
			gotCwd := normalizeWorktreeRoot(out.Cwd)
			expCwd := normalizeWorktreeRoot(expectedWorkspaceRoot)
			if gotCwd != expCwd {
				return NewProtoErr(403, "LAUNCH_CWD_MISMATCH",
					fmt.Sprintf("launch cwd %q does not match workspace %q", out.Cwd, expectedWorkspaceRoot))
			}
		}
		if out.Mode != "fresh" && !ValidResumeRefRe.MatchString(out.SessionRef) {
			return NewProtoErr(400, "INVALID_RESUME_HANDLE", fmt.Sprintf("invalid session_ref %q", out.SessionRef))
		}
		if _, err := ResolveAdapter(out.Harness); err != nil {
			return err
		}
		if agent, err := loadAgentTx(ctx, conn, out.AgentID); err == nil {
			if agent.Profile != "" && !ValidIdentRe.MatchString(agent.Profile) {
				return NewProtoErr(400, "INVALID_ARGUMENT", fmt.Sprintf("invalid profile %q", agent.Profile))
			}
			out.Profile = agent.Profile
			// X3: Re-check liveness at consume time so two back-to-back tokens can never run two CLIs simultaneously!
			sameLogon := currentLogonID == "" || agent.LogonSessionID == "" || agent.LogonSessionID == currentLogonID
			if sameLogon && agent.CLIPID > 0 && agent.CLIStartedAtNS > 0 && procAliveFn(agent.CLIPID, agent.CLIStartedAtNS) {
				return NewProtoErr(409, "AGENT_ALREADY_ALIVE",
					fmt.Sprintf("agent %s already has live CLI pid=%d", out.AgentID, agent.CLIPID))
			}
		}
		_, err = conn.ExecContext(ctx, "UPDATE recovery_launches SET consumed_at = ? WHERE token = ?", nowStr, token)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// RollbackRecoveryTokens cleans up unconsumed tokens, SESSION_RECOVERED items, and recovery locks
// if the terminal launcher fails after PrepareRecovery committed (Section D).
func (s *Store) RollbackRecoveryTokens(ctx context.Context, tokens []string) error {
	if len(tokens) == 0 {
		return nil
	}
	nowStr := FormatTime(s.Now())
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		for _, tok := range tokens {
			var agentID, consumedAt string
			err := conn.QueryRowContext(ctx,
				"SELECT agent_id, consumed_at FROM recovery_launches WHERE token = ?", tok).
				Scan(&agentID, &consumedAt)
			if err != nil || consumedAt != "" {
				continue
			}
			_, _ = conn.ExecContext(ctx, "DELETE FROM recovery_launches WHERE token = ? AND consumed_at = ''", tok)
			_, _ = conn.ExecContext(ctx,
				"UPDATE inbox_items SET acked_at = ? WHERE recipient_id = ? AND lane = ? AND event_type = 'SESSION_RECOVERED' AND acked_at = ''",
				nowStr, agentID, LaneUrgent)
		}
		return nil
	})
}

func (s *Store) buildRecoveryPlanTx(ctx context.Context, conn *sql.Conn, opts RecoverOptions) (*RecoverPlan, error) {
	now := s.Now()
	nowStr := FormatTime(now)
	leaseCutoff := now.Add(-time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond)

	var (
		agents []AgentProfile
		err    error
	)
	if s.MigrationNeeded && s.DBSchemaVersion < 3 {
		agents, err = listAgentsV2ReadOnlyTx(ctx, conn, AgentListFilter{AgentTier: TierOrchestrator})
	} else {
		agents, err = listAgentsTx(ctx, conn, AgentListFilter{AgentTier: TierOrchestrator})
	}
	if err != nil {
		return nil, err
	}

	// X3: Load unexpired unconsumed recovery_launches tokens (only on v3+ DBs where table exists).
	pendingTokens := make(map[string]string) // agent_id -> expires_at
	if !s.MigrationNeeded || s.DBSchemaVersion >= 3 {
		if rows, qerr := conn.QueryContext(ctx,
			"SELECT agent_id, MAX(expires_at) FROM recovery_launches WHERE consumed_at = '' AND expires_at > ? GROUP BY agent_id",
			nowStr); qerr == nil {
			for rows.Next() {
				var aid, exp string
				if rows.Scan(&aid, &exp) == nil {
					pendingTokens[aid] = exp
				}
			}
			rows.Close()
		}
	}

	plan := &RecoverPlan{
		WorkspaceRoot:        opts.WorkspaceRoot,
		MigrationNeeded:      s.MigrationNeeded,
		CurrentSchemaVersion: s.DBSchemaVersion,
		TargetSchemaVersion:  SchemaVersion,
		Agents:               make([]RecoverAgentPlan, 0, len(agents)),
	}

	for _, a := range agents {
		if opts.AgentFilter != "" && a.AgentID != opts.AgentFilter {
			continue
		}
		owned, err := loadOwnedJobsTx(ctx, conn, a.AgentID)
		if err != nil {
			return nil, err
		}
		questions, err := loadOpenQuestionsForAgentTx(ctx, conn, a.AgentID, a.Profile)
		if err != nil {
			return nil, err
		}

		ap := RecoverAgentPlan{
			AgentID:          a.AgentID,
			Profile:          a.Profile,
			Harness:          normalizeHarnessKey(a.CLIHarness),
			Status:           a.Status,
			CLIPID:           a.CLIPID,
			CLIStartedAtNS:   a.CLIStartedAtNS,
			LastSeen:         a.LastHeartbeat,
			OwnedJobs:        owned,
			OpenQuestions:    questions,
			SessionRefSource: a.SessionRefSource,
		}
		if a.ResumeHandle != nil {
			ap.SessionRef = a.ResumeHandle.SessionRef
		}

		hbFresh := a.LastHeartbeat != "" && ParseTime(a.LastHeartbeat).After(leaseCutoff)
		// Section D (Linux tick reuse across boots): processes from a prior logon/boot session cannot be alive now.
		sameLogon := opts.CurrentLogonID == "" || a.LogonSessionID == "" || a.LogonSessionID == opts.CurrentLogonID
		cliAlive := sameLogon && a.CLIPID > 0 && a.CLIStartedAtNS > 0 && opts.ProcAliveFn(a.CLIPID, a.CLIStartedAtNS)
		sentinelAlive := sameLogon && a.SentinelPID > 0 && a.SentinelStartedAtNS > 0 && opts.ProcAliveFn(a.SentinelPID, a.SentinelStartedAtNS)

		// R1 + R2 + X3 + X4 explicit classification.
		switch {
		case a.Status == StatusDormant:
			ap.State = RecoverStateDormant
			ap.Action = RecoverActionSkip
			ap.Reason = "dormant (woken on demand)"

		case pendingTokens[a.AgentID] != "":
			// X3: Back-to-back recover calls must not mint duplicate tokens for an in-flight recovery!
			ap.State = RecoverStateRecovering
			ap.Action = RecoverActionSkip
			ap.Reason = fmt.Sprintf("launch token already pending (expires %s)", pendingTokens[a.AgentID])

		case a.Status == StatusDone || a.ShutdownReason == ShutdownReasonIntentional || a.ShutdownReason == ShutdownReasonCleanExit:
			ap.State = RecoverStateStopped
			if opts.IncludeDone {
				classifyLaunchable(&ap, opts)
			} else {
				ap.Action = RecoverActionSkip
				if a.ShutdownReason == ShutdownReasonCleanExit {
					ap.Reason = "exited cleanly (--include-done to relaunch)"
				} else {
					ap.Reason = "intentionally stopped (--include-done to relaunch)"
				}
			}

		case a.CLIPID == 0 || a.CLIStartedAtNS == 0:
			// R1: Never treat cli_pid==0 as CLI-dead automatically (protects migrated v2->v3 agents & failed walks).
			if a.Status == StatusOnline && hbFresh {
				ap.State = RecoverStateAlive
				ap.Action = RecoverActionSkip
				ap.Reason = "fresh heartbeat (cli_pid unrecorded)"
			} else {
				ap.State = RecoverStateUnknown
				if opts.IncludeUnknown {
					classifyLaunchable(&ap, opts)
				} else {
					ap.Action = RecoverActionSkip
					ap.Reason = "cli_pid unrecorded (--include-unknown to relaunch)"
				}
			}

		case cliAlive && (sentinelAlive || hbFresh):
			ap.State = RecoverStateAlive
			ap.Action = RecoverActionSkip
			ap.Reason = fmt.Sprintf("CLI pid=%d and sentinel alive", a.CLIPID)

		case cliAlive && !sentinelAlive && !hbFresh:
			// B3 + R3: Live CLI whose sentinel died -> restart detached sentinel ONLY (never launch duplicate CLI!).
			ap.State = RecoverStateSentinelOnly
			ap.Action = RecoverActionRestartSentinel
			ap.CommandPreview = fmt.Sprintf("swarmctl session start --agent %s --profile %s --cli-pid %d (detached)", a.AgentID, a.Profile, a.CLIPID)
			ap.ManualHint = fmt.Sprintf("If %s is idle, prompt it: \"Pull SwarmFeed inbox and re-arm swarmctl wait.\"", a.AgentID)
			ap.Reason = fmt.Sprintf("CLI pid=%d alive but sentinel dead", a.CLIPID)

		case a.ShutdownReason == ShutdownReasonSignal && opts.CurrentLogonID != "" && a.LogonSessionID != "" && a.LogonSessionID == opts.CurrentLogonID:
			ap.State = RecoverStateClosed
			if opts.IncludeClosed {
				classifyLaunchable(&ap, opts)
			} else {
				ap.Action = RecoverActionSkip
				ap.Reason = "window closed in current logon session (--include-closed to relaunch)"
			}

		default:
			ap.State = RecoverStateCrashed
			classifyLaunchable(&ap, opts)
		}

		switch ap.Action {
		case RecoverActionLaunch, RecoverActionLaunchFresh:
			plan.ToLaunch++
		case RecoverActionRestartSentinel:
			plan.SentinelOnly++
		case RecoverActionUnresolved:
			plan.Unresolved++
		default:
			plan.Skipped++
		}
		plan.Agents = append(plan.Agents, ap)
	}
	return plan, nil
}

// listAgentsV2ReadOnlyTx reads schema v1/v2 agents tables without requiring v3 columns (X5 read-only dry-run).
func listAgentsV2ReadOnlyTx(ctx context.Context, conn *sql.Conn, filter AgentListFilter) ([]AgentProfile, error) {
	q := `SELECT agent_id, profile, session_id, agent_tier, parent_agent_id, status, trust_tier,
	             workspace_root, model_json, cli_harness, wake_mode, resume_handle_json,
	             role_json, fingerprint_json, active_job_count, max_concurrent_jobs,
	             registered_at, last_heartbeat, last_activity
	      FROM agents WHERE 1=1`
	var args []any
	if filter.Status != "" {
		q += " AND status = ?"
		args = append(args, filter.Status)
	}
	if filter.AgentTier != "" {
		q += " AND agent_tier = ?"
		args = append(args, filter.AgentTier)
	}
	if filter.ParentAgentID != "" {
		q += " AND parent_agent_id = ?"
		args = append(args, filter.ParentAgentID)
	}
	q += " ORDER BY agent_id ASC"
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []AgentProfile
	for rows.Next() {
		var (
			a                                       AgentProfile
			modelJSON, resumeJSON, roleJSON, fpJSON string
			activeJobCount, maxConc                 int
		)
		if err := rows.Scan(
			&a.AgentID, &a.Profile, &a.SessionID, &a.AgentTier, &a.ParentAgentID, &a.Status, &a.TrustTier,
			&a.WorkspaceRoot, &modelJSON, &a.CLIHarness, &a.WakeMode, &resumeJSON,
			&roleJSON, &fpJSON, &activeJobCount, &maxConc,
			&a.RegisteredAt, &a.LastHeartbeat, &a.LastActivity,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(modelJSON), &a.Model)
		if resumeJSON != "" {
			var rh ResumeHandle
			if json.Unmarshal([]byte(resumeJSON), &rh) == nil && rh.SessionRef != "" {
				a.ResumeHandle = &rh
			}
		}
		_ = json.Unmarshal([]byte(roleJSON), &a.Role)
		_ = json.Unmarshal([]byte(fpJSON), &a.Fingerprint)
		a.Capacity = CapacityInfo{ActiveJobCount: activeJobCount, MaxConcurrentJobs: maxConc}
		out = append(out, a)
	}
	return out, rows.Err()
}

func classifyLaunchable(ap *RecoverAgentPlan, opts RecoverOptions) {
	if !ValidIdentRe.MatchString(ap.AgentID) || (ap.Profile != "" && !ValidIdentRe.MatchString(ap.Profile)) {
		ap.Action = RecoverActionUnresolved
		ap.Reason = "invalid agent_id or profile identifier (failed safety validation)"
		ap.ManualHint = "Re-register with safe alphanumeric agent_id and profile identifiers."
		return
	}
	adapter, err := ResolveAdapter(ap.Harness)
	if err != nil {
		ap.Action = RecoverActionUnresolved
		ap.Reason = err.Error()
		ap.ManualHint = fmt.Sprintf("Start %s manually in %s and register under profile %q.", ap.Harness, opts.WorkspaceRoot, ap.Profile)
		return
	}

	mode := "interactive"
	if opts.Headless {
		mode = "headless"
	}

	if ValidResumeRefRe.MatchString(ap.SessionRef) {
		ap.Action = RecoverActionLaunch
		ap.LaunchMode = mode
		if argv, err := adapter.BuildArgv(mode, ap.SessionRef, "<recovery-prompt>"); err == nil {
			ap.CommandPreview = strings.Join(argv, " ")
		}
		return
	}

	if opts.AllowFresh && !opts.Headless {
		ap.Action = RecoverActionLaunchFresh
		ap.LaunchMode = "fresh"
		if argv, err := adapter.BuildArgv("fresh", "", "<recovery-prompt>"); err == nil {
			ap.CommandPreview = strings.Join(argv, " ")
		}
		ap.Reason = "no session_ref; rejoining as fresh session (--allow-fresh)"
		return
	}

	ap.Action = RecoverActionUnresolved
	ap.Reason = "missing valid resume_handle / session_ref"
	ap.ManualHint = fmt.Sprintf("Re-run with --allow-fresh to open a fresh %s session under profile %q, or resume manually.", adapter.DisplayName, ap.Profile)
}

func (s *Store) reacquireLocksQuietTx(ctx context.Context, conn *sql.Conn, agentID, worktreeRoot string, paths []string, ttl time.Duration) ([]LockConflict, error) {
	now := s.Now()
	nowStr := FormatTime(now)
	expStr := FormatTime(now.Add(ttl))
	wtKey := normalizeWorktreeRoot(worktreeRoot)

	if _, err := conn.ExecContext(ctx, "DELETE FROM file_locks WHERE expires_at <= ?", nowStr); err != nil {
		return nil, err
	}

	var conflicts []LockConflict
	for _, rawP := range normalizeRepoPaths(paths, 64) {
		ck := NormalizeConflictKey(rawP)
		var holder, exp string
		err := conn.QueryRowContext(ctx,
			"SELECT holder_agent_id, expires_at FROM file_locks WHERE worktree_root = ? AND conflict_key = ?",
			wtKey, ck).Scan(&holder, &exp)
		if err == nil && holder != agentID {
			conflicts = append(conflicts, LockConflict{
				Path:          rawP,
				HolderAgentID: holder,
				ExpiresAt:     exp,
			})
			continue
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO file_locks (worktree_root, conflict_key, repo_path, holder_agent_id, expires_at, created_at)
			 VALUES (?, ?, ?, ?, ?, ?)
			 ON CONFLICT(worktree_root, conflict_key) DO UPDATE SET expires_at = excluded.expires_at, repo_path = excluded.repo_path`,
			wtKey, ck, rawP, agentID, expStr, nowStr); err != nil {
			return nil, err
		}
	}
	return conflicts, nil
}

func loadOpenQuestionsForAgentTx(ctx context.Context, conn *sql.Conn, agentID, profile string) ([]RecoverQuestionDetail, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT q.question_id, q.job_id, q.asked_by, q.prompt, q.options_json
		 FROM job_questions q
		 JOIN jobs j ON j.job_id = q.job_id
		 WHERE q.status = 'OPEN'
		   AND (j.owner_agent_id = ? OR j.origin_agent_id = ? OR j.origin_profile = ?)
		 ORDER BY q.created_at ASC`,
		agentID, agentID, profile)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RecoverQuestionDetail
	for rows.Next() {
		var q RecoverQuestionDetail
		var optsJSON string
		if err := rows.Scan(&q.QuestionID, &q.JobID, &q.AskedBy, &q.Prompt, &optsJSON); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(optsJSON), &q.Options)
		out = append(out, q)
	}
	return out, rows.Err()
}
