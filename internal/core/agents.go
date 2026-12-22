package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

type AgentRegisterRequest struct {
	AgentID           string              `json:"agent_id,omitempty"`
	Profile           string              `json:"profile,omitempty"`
	ForceTakeover     bool                `json:"force_takeover,omitempty"`
	SessionID         string              `json:"session_id"`
	AgentTier         string              `json:"agent_tier,omitempty"` // orchestrator | worker
	ParentAgentID     string              `json:"parent_agent_id,omitempty"`
	TrustTier         string              `json:"trust_tier,omitempty"`
	WorkspaceRoot     string              `json:"workspace_root,omitempty"`
	Model             ModelInfo           `json:"model"`
	CLIHarness        string              `json:"cli_harness"`
	WakeMode          string              `json:"wake_mode,omitempty"`
	ResumeHandle      *ResumeHandle       `json:"resume_handle,omitempty"`
	SessionRefSource  string              `json:"session_ref_source,omitempty"`
	CLIPID            int                 `json:"cli_pid,omitempty"`
	CLIStartedAtNS    int64               `json:"cli_started_at_ns,omitempty"`
	LogonSessionID    string              `json:"logon_session_id,omitempty"`
	Role              *RoleSpec           `json:"role,omitempty"`
	Fingerprint       *ContextFingerprint `json:"fingerprint,omitempty"`
	MaxConcurrentJobs int                 `json:"max_concurrent_jobs,omitempty"`
}

// EnrichRegisterRequestFromEnv populates resume_handle, cli_pid, cli_started_at_ns, and logon_session_id
// from the caller's live CLI subprocess environment and ancestor process tree.
// Kept outside Store.AgentRegister so unit tests and simulations stay 100% isolated from the host shell.
func EnrichRegisterRequestFromEnv(req *AgentRegisterRequest) {
	if req == nil {
		return
	}
	if req.ResumeHandle == nil {
		if rh, src := DetectEnvResumeHandle(req.CLIHarness, req.SessionID); rh != nil {
			req.ResumeHandle = rh
			if req.SessionRefSource == "" {
				req.SessionRefSource = src
			}
		}
	} else if req.SessionRefSource == "" {
		req.SessionRefSource = "explicit"
	}
	if req.CLIPID == 0 {
		pid, st := DetectCallerCLI(req.CLIHarness)
		if pid > 0 && st > 0 {
			req.CLIPID = pid
			req.CLIStartedAtNS = st
		}
	} else if req.CLIStartedAtNS == 0 {
		if st, err := ProcessStartTimeNS(req.CLIPID); err == nil && st > 0 {
			req.CLIStartedAtNS = st
		} else {
			// Never store (pid, 0): unverified start time would defeat PID-reuse checks.
			req.CLIPID = 0
			req.CLIStartedAtNS = 0
		}
	}
	if req.LogonSessionID == "" {
		req.LogonSessionID = CurrentLogonSessionID()
	}
}

type AgentRegisterResult struct {
	Agent                 AgentProfile      `json:"agent"`
	CurrentInboxSeq       int64             `json:"current_inbox_seq"`
	Peers                 []AgentProfile    `json:"peers"`
	OwnedJobs             []OwnedJobSummary `json:"owned_jobs,omitempty"`
	ReclaimedJobIDs       []string          `json:"reclaimed_job_ids,omitempty"`
	CatchupPack           []BoardPost       `json:"catchup_pack,omitempty"`
	ReplayedOriginRelays  []InboxItem       `json:"replayed_origin_relays,omitempty"`
	RolePromptRecommended bool              `json:"role_prompt_recommended"`
}

type AgentHeartbeatRequest struct {
	AgentID             string          `json:"agent_id"`
	Status              string          `json:"status,omitempty"`          // ONLINE | DORMANT | DONE | OFFLINE
	ShutdownReason      string          `json:"shutdown_reason,omitempty"` // "" | "signal" | "intentional"
	CLIPID              int             `json:"cli_pid,omitempty"`
	CLIStartedAtNS      int64           `json:"cli_started_at_ns,omitempty"`
	SentinelPID          int             `json:"sentinel_pid,omitempty"`
	SentinelStartedAtNS  int64           `json:"sentinel_started_at_ns,omitempty"`
	ClaimSentinel        bool            `json:"claim_sentinel,omitempty"`         // if true, atomically reject if another live sentinel already holds this agent
	RequireSentinelOwner bool            `json:"require_sentinel_owner,omitempty"` // if true, reject if this sentinel/CLI was superseded by another session
	LogonSessionID       string          `json:"logon_session_id,omitempty"`
	LastActivityAt      string          `json:"last_activity_at,omitempty"`
	FingerprintPatch    json.RawMessage `json:"fingerprint_patch,omitempty"`
	Feedback            []FeedbackItem  `json:"feedback,omitempty"`
}

type AgentHeartbeatResult struct {
	AgentID          string   `json:"agent_id"`
	Status           string   `json:"status"`
	ReclaimedJobIDs  []string `json:"reclaimed_job_ids,omitempty"`
	UrgentCount      int      `json:"urgent_count"`
	JobOfferCount    int      `json:"job_offer_count"`
	OriginRelayCount int      `json:"origin_relay_count"`
	RoutineCount     int      `json:"routine_count"`
	RoutineNudge     string   `json:"routine_nudge,omitempty"`
	CurrentInboxSeq  int64    `json:"current_inbox_seq"`
}

type AgentStopResult struct {
	AgentID         string `json:"agent_id"`
	Status          string `json:"status"`
	ShutdownReason  string `json:"shutdown_reason"`
	LocksReleased   int    `json:"locks_released"`
	SentinelStopped bool   `json:"sentinel_stopped"`
}

type AgentListFilter struct {
	Status        string `json:"status,omitempty"`
	AgentTier     string `json:"agent_tier,omitempty"`
	ParentAgentID string `json:"parent_agent_id,omitempty"`
}

// AgentRegister implements SFP/0.3 §4.1.
func (s *Store) AgentRegister(ctx context.Context, req AgentRegisterRequest) (*AgentRegisterResult, error) {
	if req.CLIHarness == "" {
		req.CLIHarness = "custom"
	}
	if req.SessionID == "" {
		req.SessionID = NewID("sess")
	}
	if req.AgentTier == "" {
		req.AgentTier = TierOrchestrator
	}
	if req.TrustTier == "" {
		req.TrustTier = TrustStandard
	}
	if req.WakeMode == "" {
		req.WakeMode = WakeModeWaitLoop
	}
	if req.MaxConcurrentJobs <= 0 {
		req.MaxConcurrentJobs = s.Cfg.MaxConcurrentJobs
	}
	if req.AgentID != "" && !ValidIdentRe.MatchString(strings.TrimSpace(req.AgentID)) {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id must match ^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
	}
	if req.Profile != "" && !ValidIdentRe.MatchString(strings.TrimSpace(req.Profile)) {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "profile must match ^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
	}
	if req.ResumeHandle != nil && req.ResumeHandle.SessionRef != "" {
		if !ValidResumeRefRe.MatchString(req.ResumeHandle.SessionRef) {
			return nil, NewProtoErr(400, "INVALID_RESUME_HANDLE", "resume_handle.session_ref must match ^[A-Za-z0-9][A-Za-z0-9_-]{7,127}$")
		}
	}

	now := s.Now()
	nowStr := FormatTime(now)
	leaseExpStr := FormatTime(now.Add(time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond))
	var result AgentRegisterResult
	var wakeAgents []string
	var supersededSentPID int
	var supersededSentStart int64

	cliPID := req.CLIPID
	cliStartedAtNS := req.CLIStartedAtNS
	if cliPID > 0 && cliStartedAtNS <= 0 {
		if st, err := ProcessStartTimeNS(cliPID); err == nil && st > 0 {
			cliStartedAtNS = st
		} else {
			cliPID = 0
			cliStartedAtNS = 0
		}
	}

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// Lazily mark stale ONLINE agents as OFFLINE first.
		if err := s.markStaleAgentsOfflineTx(ctx, conn, now); err != nil {
			return err
		}

		// Allocate or verify profile key.
		profile := strings.TrimSpace(req.Profile)
		if req.AgentTier == TierWorker && profile == "" {
			profile = "worker-" + NewID("w")[2:8]
		} else if profile != "" {
			var existingID string
			err := conn.QueryRowContext(ctx,
				"SELECT agent_id FROM agents WHERE profile = ? AND status = ? AND agent_id != ?",
				profile, StatusOnline, req.AgentID).Scan(&existingID)
			if err == nil {
				if !req.ForceTakeover {
					return NewProtoErr(409, "PROFILE_IN_USE",
						fmt.Sprintf("profile %q is currently held by active session %s", profile, existingID))
				}
				_, _ = conn.ExecContext(ctx, "UPDATE agents SET status = ? WHERE agent_id = ?", StatusOffline, existingID)
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		} else {
			// Allocate lowest free <harness>-<n> not held by ONLINE or DORMANT.
			used := make(map[string]bool)
			rows, err := conn.QueryContext(ctx,
				"SELECT profile FROM agents WHERE status IN (?, ?)", StatusOnline, StatusDormant)
			if err != nil {
				return err
			}
			for rows.Next() {
				var p string
				if err := rows.Scan(&p); err == nil {
					used[p] = true
				}
			}
			rows.Close()
			for n := 1; ; n++ {
				cand := fmt.Sprintf("%s-%d", sanitizeFilename(req.CLIHarness), n)
				if !used[cand] {
					profile = cand
					break
				}
			}
		}

		agentID := strings.TrimSpace(req.AgentID)
		if agentID == "" {
			if req.AgentTier == TierWorker {
				agentID = NewID("worker")
			} else {
				agentID = "orch-" + sanitizeFilename(profile)
			}
		}

		// Resolve role: request > saved profile file (if newer than DB) > DB > undefined.
		role := RoleSpec{Source: RoleUndefined}
		var roleUpdatedNs int64
		var dbRoleJSON string
		var dbRoleNs int64
		if err := conn.QueryRowContext(ctx,
			"SELECT role_json, role_updated_ns FROM agents WHERE agent_id = ?", agentID).Scan(&dbRoleJSON, &dbRoleNs); err == nil {
			_ = json.Unmarshal([]byte(dbRoleJSON), &role)
			roleUpdatedNs = dbRoleNs
		}
		if savedRole, fileMtime, err := LoadSavedProfile(s.SwarmHome, profile); err == nil && savedRole != nil {
			if fileMtime > roleUpdatedNs || role.Source == RoleUndefined {
				role = *savedRole
				roleUpdatedNs = fileMtime
			}
		}
		if req.Role != nil && req.Role.Source != "" {
			role = *req.Role
			roleUpdatedNs = now.UnixNano()
		}
		role.Tags = normalizeStringSlice(role.Tags)
		role.Exclusions = normalizeStringSlice(role.Exclusions)

		fp := ContextFingerprint{
			WorkState: WorkStateIdle,
			UpdatedAt: nowStr,
		}
		if req.Fingerprint != nil {
			fp = *req.Fingerprint
			if fp.WorkState == "" {
				fp.WorkState = WorkStateIdle
			}
			fp.ActiveFiles = normalizeRepoPaths(fp.ActiveFiles, DefaultFingerprintMaxFiles)
			fp.ActiveWriteFiles = normalizeRepoPaths(fp.ActiveWriteFiles, DefaultFingerprintMaxFiles)
			fp.WatchedPaths = normalizeRepoPaths(fp.WatchedPaths, 20)
			fp.UpdatedAt = nowStr
		}

		modelJSON, _ := json.Marshal(req.Model)
		roleJSON, _ := json.Marshal(role)
		fpJSON, _ := json.Marshal(fp)

		// Only preserve an existing resume_handle when the SAME session_id re-registers;
		// a new session_id without an explicit/env handle must not inherit a stale conversation ID.
		// Also check if cli_pid changed from a previous CLI process so any sentinel bound to the old CLI
		// is atomically detached and replaced (R1).
		var prevSessID, prevResumeJSON, prevRefSrc string
		var prevCLIPID, prevSentPID int
		var prevCLIStartNS, prevSentStartNS int64
		_ = conn.QueryRowContext(ctx,
			`SELECT session_id, resume_handle_json, session_ref_source,
			        cli_pid, cli_started_at_ns, sentinel_pid, sentinel_started_at_ns
			 FROM agents WHERE agent_id = ?`, agentID).
			Scan(&prevSessID, &prevResumeJSON, &prevRefSrc,
				&prevCLIPID, &prevCLIStartNS, &prevSentPID, &prevSentStartNS)

		cliChanged := prevSentPID > 0 && cliPID > 0 && (prevCLIPID != cliPID || prevCLIStartNS != cliStartedAtNS)
		if cliChanged {
			supersededSentPID = prevSentPID
			supersededSentStart = prevSentStartNS
		}

		resumeJSON := ""
		refSource := ""
		if prevSessID != "" && prevSessID == req.SessionID {
			resumeJSON = prevResumeJSON
			refSource = prevRefSrc
		}
		if req.ResumeHandle != nil && req.ResumeHandle.SessionRef != "" {
			b, _ := json.Marshal(req.ResumeHandle)
			resumeJSON = string(b)
			if req.SessionRefSource != "" {
				refSource = req.SessionRefSource
			} else {
				refSource = "explicit"
			}
		}

		clearSentinelInt := 0
		if cliChanged {
			clearSentinelInt = 1
		}

		_, err := conn.ExecContext(ctx,
			`INSERT INTO agents (
				agent_id, profile, session_id, agent_tier, parent_agent_id, status, trust_tier,
				workspace_root, model_json, cli_harness, wake_mode, resume_handle_json, session_ref_source,
				cli_pid, cli_started_at_ns, logon_session_id, shutdown_reason,
				role_json, role_updated_ns, fingerprint_json, active_job_count, max_concurrent_jobs,
				registered_at, last_heartbeat, last_activity
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, 0, ?, ?, ?, ?)
			ON CONFLICT(agent_id) DO UPDATE SET
				profile = excluded.profile,
				session_id = excluded.session_id,
				agent_tier = excluded.agent_tier,
				parent_agent_id = excluded.parent_agent_id,
				status = excluded.status,
				trust_tier = excluded.trust_tier,
				workspace_root = excluded.workspace_root,
				model_json = excluded.model_json,
				cli_harness = excluded.cli_harness,
				wake_mode = excluded.wake_mode,
				resume_handle_json = excluded.resume_handle_json,
				session_ref_source = excluded.session_ref_source,
				cli_pid = excluded.cli_pid,
				cli_started_at_ns = excluded.cli_started_at_ns,
				sentinel_pid = CASE WHEN ? = 1 THEN 0 ELSE agents.sentinel_pid END,
				sentinel_started_at_ns = CASE WHEN ? = 1 THEN 0 ELSE agents.sentinel_started_at_ns END,
				logon_session_id = CASE WHEN excluded.logon_session_id != '' THEN excluded.logon_session_id ELSE agents.logon_session_id END,
				shutdown_reason = '',
				role_json = excluded.role_json,
				role_updated_ns = excluded.role_updated_ns,
				fingerprint_json = excluded.fingerprint_json,
				max_concurrent_jobs = excluded.max_concurrent_jobs,
				last_heartbeat = excluded.last_heartbeat,
				last_activity = excluded.last_activity`,
			agentID, profile, req.SessionID, req.AgentTier, req.ParentAgentID, StatusOnline, req.TrustTier,
			req.WorkspaceRoot, string(modelJSON), req.CLIHarness, req.WakeMode, resumeJSON, refSource,
			cliPID, cliStartedAtNS, req.LogonSessionID,
			string(roleJSON), roleUpdatedNs, string(fpJSON), req.MaxConcurrentJobs,
			nowStr, nowStr, nowStr,
			clearSentinelInt, clearSentinelInt)
		if err != nil {
			return err
		}

		// B2: Renew registrant's own CONFIRMED & READY_FOR_SYNTHESIS leases immediately on register,
		// and automatically reclaim any AWAITING_RECOVERY_CONFIRM jobs with OPEN sweeper questions.
		if _, err := conn.ExecContext(ctx,
			`UPDATE jobs SET lease_expires_at = ?, updated_at = ?
			 WHERE owner_agent_id = ? AND status IN (?, ?)`,
			leaseExpStr, nowStr, agentID, JobConfirmed, JobReadyForSynthesis); err != nil {
			return err
		}
		reclaimed, err := s.reclaimOwnerJobsTx(ctx, conn, agentID, nowStr, leaseExpStr, &wakeAgents)
		if err != nil {
			return err
		}
		result.ReclaimedJobIDs = reclaimed

		// Ensure seq counter exists.
		_, err = conn.ExecContext(ctx,
			"INSERT OR IGNORE INTO agent_seq_counters (agent_id, next_inbox_seq) VALUES (?, 0)", agentID)
		if err != nil {
			return err
		}

		// Profile-bound ORIGIN_RELAY reconnect rebinding & replay (§5.2 #5).
		if req.AgentTier == TierOrchestrator {
			_, err = conn.ExecContext(ctx,
				`UPDATE jobs SET origin_session_id = ?, origin_agent_id = ?, updated_at = ?
				 WHERE origin_profile = ? AND status NOT IN (?, ?, ?)`,
				req.SessionID, agentID, nowStr, profile, JobCompleted, JobFailed, JobAborted)
			if err != nil {
				return err
			}
			// Rebind any unacked ORIGIN_RELAY rows for jobs originated by this profile to agentID.
			replayed, err := s.loadAndRebindOriginRelaysTx(ctx, conn, profile, agentID)
			if err != nil {
				return err
			}
			result.ReplayedOriginRelays = replayed
		}

		curSeq, err := currentInboxSeqTx(ctx, conn, agentID)
		if err != nil {
			return err
		}

		agent, err := loadAgentTx(ctx, conn, agentID)
		if err != nil {
			return err
		}
		peers, err := listAgentsTx(ctx, conn, AgentListFilter{})
		if err != nil {
			return err
		}
		var otherPeers []AgentProfile
		for _, p := range peers {
			if p.AgentID != agentID && (p.Status == StatusOnline || p.Status == StatusDormant) {
				otherPeers = append(otherPeers, p)
			}
		}

		catchup, err := s.buildCatchupPackTx(ctx, conn, *agent)
		if err != nil {
			return err
		}

		// R4: Return registrant's non-terminal owned jobs with fencing tokens for manual restart, recover, and Tier 3 rejoin.
		ownedJobs, err := loadOwnedJobsTx(ctx, conn, agentID)
		if err != nil {
			return err
		}

		result.Agent = *agent
		result.CurrentInboxSeq = curSeq
		result.Peers = otherPeers
		result.OwnedJobs = ownedJobs
		result.CatchupPack = catchup
		result.RolePromptRecommended = req.AgentTier == TierOrchestrator && role.Source == RoleUndefined
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	if supersededSentPID > 0 && ProcessAlive(supersededSentPID, supersededSentStart) {
		_ = StopProcess(supersededSentPID, supersededSentStart)
	}
	return &result, nil
}

// AgentHeartbeat implements SFP/0.3 §4.2, §6.1 Step 4, §8.4:
// - Renews ONLY CONFIRMED leases (never PROVISIONAL!).
// - Parent orchestrators automatically renew heartbeats/CONFIRMED leases for active child workers.
// - Explicit status=DONE releases locks; explicit status=DORMANT requires valid resume_handle.
func (s *Store) AgentHeartbeat(ctx context.Context, req AgentHeartbeatRequest) (*AgentHeartbeatResult, error) {
	if req.AgentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	now := s.Now()
	nowStr := FormatTime(now)
	leaseExpStr := FormatTime(now.Add(time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond))

	var res AgentHeartbeatResult
	var wakeAgents []string
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		agent, err := loadAgentTx(ctx, conn, req.AgentID)
		if err != nil {
			return err
		}

		newStatus := agent.Status
		if req.Status != "" {
			switch req.Status {
			case StatusOnline, StatusDone, StatusOffline:
				// B1 race guard: if session stop already recorded intentional DONE, neither a late SIGTERM
				// nor a racing CLI-gone OFFLINE heartbeat may overwrite it back to OFFLINE.
				if req.Status == StatusOffline &&
					agent.Status == StatusDone && agent.ShutdownReason == ShutdownReasonIntentional {
					newStatus = StatusDone
				} else {
					newStatus = req.Status
				}
			case StatusDormant:
				if agent.ResumeHandle == nil || !ValidResumeRefRe.MatchString(agent.ResumeHandle.SessionRef) {
					return NewProtoErr(400, "MISSING_RESUME_HANDLE", "cannot transition to DORMANT without a valid resume_handle")
				}
				newStatus = StatusDormant
			default:
				return NewProtoErr(400, "INVALID_STATUS", "status must be ONLINE, DORMANT, DONE, or OFFLINE")
			}
		} else if newStatus == StatusOffline || newStatus == StatusDormant {
			newStatus = StatusOnline
		}

		shutdownReason := agent.ShutdownReason
		if newStatus == StatusDone && agent.ShutdownReason == ShutdownReasonIntentional {
			shutdownReason = ShutdownReasonIntentional
		} else if req.ShutdownReason != "" {
			shutdownReason = req.ShutdownReason
		} else if newStatus == StatusOnline {
			shutdownReason = ""
		} else if newStatus == StatusDone && shutdownReason == "" {
			shutdownReason = ShutdownReasonIntentional
		}

		cliPID := agent.CLIPID
		cliStartNS := agent.CLIStartedAtNS
		if req.CLIPID > 0 {
			st := req.CLIStartedAtNS
			if st <= 0 {
				st, _ = ProcessStartTimeNS(req.CLIPID)
			}
			if st > 0 {
				cliPID = req.CLIPID
				cliStartNS = st
			}
		}
		if req.RequireSentinelOwner {
			notOwner := req.SentinelPID > 0 && agent.SentinelPID != req.SentinelPID
			cliMismatch := req.CLIPID > 0 && agent.CLIPID > 0 &&
				(agent.CLIPID != req.CLIPID || agent.CLIStartedAtNS != req.CLIStartedAtNS)
			if notOwner || cliMismatch {
				return NewProtoErr(409, "SENTINEL_SUPERSEDED",
					fmt.Sprintf("sentinel pid=%d (cli=%d) superseded by sentinel=%d (cli=%d)",
						req.SentinelPID, req.CLIPID, agent.SentinelPID, agent.CLIPID))
			}
		}

		sentPID := agent.SentinelPID
		sentStartNS := agent.SentinelStartedAtNS
		if req.SentinelPID > 0 {
			// B5: Atomic sentinel slot claim inside BEGIN IMMEDIATE transaction prevents duplicate sentinels
			// when multiple `swarmctl up` or `swarmctl recover` calls race concurrently.
			if req.ClaimSentinel && agent.SentinelPID > 0 && agent.SentinelPID != req.SentinelPID &&
				ProcessAlive(agent.SentinelPID, agent.SentinelStartedAtNS) {
				return NewProtoErr(409, "SENTINEL_ALREADY_ACTIVE",
					fmt.Sprintf("agent %s already has live sentinel pid=%d", req.AgentID, agent.SentinelPID))
			}
			st := req.SentinelStartedAtNS
			if st <= 0 {
				st, _ = ProcessStartTimeNS(req.SentinelPID)
			}
			if st > 0 {
				sentPID = req.SentinelPID
				sentStartNS = st
			}
		}
		logonID := agent.LogonSessionID
		if req.LogonSessionID != "" {
			logonID = req.LogonSessionID
		}

		fp := agent.Fingerprint
		if len(req.FingerprintPatch) > 0 && string(req.FingerprintPatch) != "null" {
			if err := applyFingerprintMergePatch(&fp, req.FingerprintPatch, nowStr); err != nil {
				return NewProtoErr(400, "INVALID_FINGERPRINT_PATCH", err.Error())
			}
		}
		fpJSON, _ := json.Marshal(fp)

		lastAct := agent.LastActivity
		if req.LastActivityAt != "" {
			lastAct = req.LastActivityAt
			// Clear stalled_notified on active jobs when activity resumes.
			_, _ = conn.ExecContext(ctx,
				"UPDATE jobs SET stalled_notified = 0 WHERE owner_agent_id = ? AND status = ?",
				req.AgentID, JobConfirmed)
		}

		_, err = conn.ExecContext(ctx,
			`UPDATE agents SET status = ?, shutdown_reason = ?,
			                   cli_pid = ?, cli_started_at_ns = ?,
			                   sentinel_pid = ?, sentinel_started_at_ns = ?,
			                   logon_session_id = ?,
			                   fingerprint_json = ?, last_heartbeat = ?, last_activity = ?
			 WHERE agent_id = ?`,
			newStatus, shutdownReason,
			cliPID, cliStartNS,
			sentPID, sentStartNS,
			logonID,
			string(fpJSON), nowStr, lastAct, req.AgentID)
		if err != nil {
			return err
		}

		// B1: Only explicit StatusDone (intentional stop) releases file locks; StatusOffline / signal keeps locks intact.
		if newStatus == StatusDone {
			if err := releaseAllLocksTx(ctx, conn, req.AgentID); err != nil {
				return err
			}
			// Wake any waiting orchestrator listener immediately on DONE without creating wake folders for ephemeral workers.
			if agent.AgentTier != TierWorker {
				wakeAgents = append(wakeAgents, req.AgentID)
			}
		} else if newStatus == StatusOffline && agent.AgentTier != TierWorker && cliPID > 0 && cliStartNS > 0 && !ProcessAlive(cliPID, cliStartNS) {
			// Wake any waiting listener immediately when the sentinel reports OFFLINE for a dead parent CLI.
			wakeAgents = append(wakeAgents, req.AgentID)
		}

		if newStatus == StatusOnline {
			// Renew ONLY CONFIRMED leases (STRICT: NEVER PROVISIONAL!).
			_, err = conn.ExecContext(ctx,
				`UPDATE jobs SET lease_expires_at = ?, updated_at = ?
				 WHERE owner_agent_id = ? AND status IN (?, ?)`,
				leaseExpStr, nowStr, req.AgentID, JobConfirmed, JobReadyForSynthesis)
			if err != nil {
				return err
			}

			// B2: Automatically reclaim any AWAITING_RECOVERY_CONFIRM jobs whose sweeper question is still OPEN.
			reclaimed, err := s.reclaimOwnerJobsTx(ctx, conn, req.AgentID, nowStr, leaseExpStr, &wakeAgents)
			if err != nil {
				return err
			}
			res.ReclaimedJobIDs = reclaimed

			// Parent-hosted workers (§8.4): parent heartbeat proxies liveness for ONLINE child workers.
			if agent.AgentTier == TierOrchestrator {
				_, _ = conn.ExecContext(ctx,
					`UPDATE agents SET last_heartbeat = ? WHERE parent_agent_id = ? AND status = ?`,
					nowStr, req.AgentID, StatusOnline)
				_, _ = conn.ExecContext(ctx,
					`UPDATE jobs SET lease_expires_at = ?, updated_at = ?
					 WHERE status IN (?, ?) AND owner_agent_id IN (
						SELECT agent_id FROM agents WHERE parent_agent_id = ? AND status = ?
					 )`,
					leaseExpStr, nowStr, JobConfirmed, JobReadyForSynthesis, req.AgentID, StatusOnline)
			}
		}

		// Apply piggybacked feedback[] verdicts (§7.3).
		if len(req.Feedback) > 0 {
			if err := s.applyFeedbackTx(ctx, conn, req.AgentID, req.Feedback); err != nil {
				return err
			}
		}

		// Summarize unread inbox counts + compact routine nudge.
		res.AgentID = req.AgentID
		res.Status = newStatus
		res.CurrentInboxSeq, _ = currentInboxSeqTx(ctx, conn, req.AgentID)
		res.UrgentCount = countUnreadLaneTx(ctx, conn, req.AgentID, LaneUrgent)
		res.JobOfferCount = countUnreadLaneTx(ctx, conn, req.AgentID, LaneJobOffer)
		res.OriginRelayCount = countUnreadLaneTx(ctx, conn, req.AgentID, LaneOriginRelay)
		res.RoutineCount, res.RoutineNudge = s.buildRoutineNudgeTx(ctx, conn, req.AgentID)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// AgentStop intentionally exits an agent session (B1): sets status=DONE, shutdown_reason="intentional",
// releases all file locks, and terminates the recorded sentinel process if still running.
func (s *Store) AgentStop(ctx context.Context, agentID string) (*AgentStopResult, error) {
	if agentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	nowStr := FormatTime(s.Now())
	var (
		res       AgentStopResult
		sentPID   int
		sentStart int64
	)
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		agent, err := loadAgentTx(ctx, conn, agentID)
		if err != nil {
			return err
		}
		sentPID = agent.SentinelPID
		sentStart = agent.SentinelStartedAtNS

		var lockCount int
		_ = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM file_locks WHERE holder_agent_id = ?", agentID).Scan(&lockCount)
		if err := releaseAllLocksTx(ctx, conn, agentID); err != nil {
			return err
		}

		if _, err := conn.ExecContext(ctx,
			`UPDATE agents SET status = ?, shutdown_reason = ?, sentinel_pid = 0, sentinel_started_at_ns = 0, last_heartbeat = ?
			 WHERE agent_id = ?`,
			StatusDone, ShutdownReasonIntentional, nowStr, agentID); err != nil {
			return err
		}
		res = AgentStopResult{
			AgentID:        agentID,
			Status:         StatusDone,
			ShutdownReason: ShutdownReasonIntentional,
			LocksReleased:  lockCount,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Ring the agent's wake doorbell so any indefinite `swarmctl wait` exits cleanly right away.
	_ = s.Wake.Notify(agentID)
	if sentPID > 0 && ProcessAlive(sentPID, sentStart) {
		if err := StopProcess(sentPID, sentStart); err == nil {
			res.SentinelStopped = true
		}
	}
	return &res, nil
}

// reclaimOwnerJobsTx transitions owner's AWAITING_RECOVERY_CONFIRM jobs back to CONFIRMED when their
// sweeper recovery question is still OPEN (B2 real owner-reclaim path).
func (s *Store) reclaimOwnerJobsTx(ctx context.Context, conn *sql.Conn, agentID, nowStr, leaseExpStr string, wakeAgents *[]string) ([]string, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT j.job_id, q.question_id
		 FROM jobs j
		 JOIN job_questions q ON q.job_id = j.job_id
		 WHERE j.owner_agent_id = ? AND j.status = ? AND q.asked_by = 'sweeper' AND q.status = 'OPEN'`,
		agentID, JobAwaitingRecoveryConfirm)
	if err != nil {
		return nil, err
	}
	type pair struct{ jobID, qID string }
	var toReclaim []pair
	for rows.Next() {
		var p pair
		if rows.Scan(&p.jobID, &p.qID) == nil {
			toReclaim = append(toReclaim, p)
		}
	}
	rows.Close()

	var reclaimed []string
	seen := make(map[string]bool)
	for _, p := range toReclaim {
		if _, err := conn.ExecContext(ctx,
			"UPDATE job_questions SET status = 'DISMISSED', resolved_at = ? WHERE question_id = ? AND status = 'OPEN'",
			nowStr, p.qID); err != nil {
			return nil, err
		}
		if seen[p.jobID] {
			continue
		}
		seen[p.jobID] = true
		if _, err := conn.ExecContext(ctx,
			"UPDATE jobs SET status = ?, lease_expires_at = ?, updated_at = ? WHERE job_id = ? AND status = ?",
			JobConfirmed, leaseExpStr, nowStr, p.jobID, JobAwaitingRecoveryConfirm); err != nil {
			return nil, err
		}
		if _, err := conn.ExecContext(ctx,
			"UPDATE agents SET active_job_count = active_job_count + 1 WHERE agent_id = ?", agentID); err != nil {
			return nil, err
		}
		reclaimed = append(reclaimed, p.jobID)
		if job, err := loadJobTx(ctx, conn, p.jobID); err == nil {
			_ = s.relayOriginTx(ctx, conn, *job, EventMilestone,
				fmt.Sprintf("Owner %s returned; continuing job %s (recovery question %s dismissed)", agentID, p.jobID, p.qID),
				"", nil, "", wakeAgents)
		}
	}
	return reclaimed, nil
}

func loadOwnedJobsTx(ctx context.Context, conn *sql.Conn, agentID string) ([]OwnedJobSummary, error) {
	// P3: Restrict strictly to states representing active/reclaimable ownership (never BLOCKED/OPEN_FOR_TRIAGE/terminal).
	rows, err := conn.QueryContext(ctx,
		`SELECT job_id, parent_job_id, root_job_id, status, fencing_token, workspace_mode, prompt, lease_expires_at
		 FROM jobs
		 WHERE owner_agent_id = ? AND status IN (?, ?, ?, ?)
		 ORDER BY created_at ASC`,
		agentID, JobProvisional, JobConfirmed, JobReadyForSynthesis, JobAwaitingRecoveryConfirm)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OwnedJobSummary
	for rows.Next() {
		var j OwnedJobSummary
		if err := rows.Scan(&j.JobID, &j.ParentJobID, &j.RootJobID, &j.Status, &j.FencingToken, &j.WorkspaceMode, &j.Prompt, &j.LeaseExpiresAt); err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// AgentSetRole persists a role (mapped to tags.json) and announces PRESENCE_ANNOUNCE.
func (s *Store) AgentSetRole(ctx context.Context, agentID string, role RoleSpec) (*AgentProfile, error) {
	if agentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	if role.Source == "" {
		if len(role.Tags) > 0 || role.Title != "" {
			role.Source = RoleHumanDefined
		} else {
			role.Source = RoleUndefined
		}
	}
	role.Tags = normalizeStringSlice(role.Tags)
	role.Exclusions = normalizeStringSlice(role.Exclusions)

	now := s.Now()
	nowStr := FormatTime(now)
	var updated *AgentProfile

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		agent, err := loadAgentTx(ctx, conn, agentID)
		if err != nil {
			return err
		}
		roleJSON, _ := json.Marshal(role)
		_, err = conn.ExecContext(ctx,
			"UPDATE agents SET role_json = ?, role_updated_ns = ? WHERE agent_id = ?",
			string(roleJSON), now.UnixNano(), agentID)
		if err != nil {
			return err
		}
		if role.Source == RoleHumanDefined {
			_ = SaveProfile(s.SwarmHome, agent.Profile, role)
		}
		// Record PRESENCE_ANNOUNCE on board (exempt from Stage 1 scoring).
		postID := NewID("post")
		summary := fmt.Sprintf("Agent %s (%s) role set to %s [%s]",
			agentID, agent.Profile, role.Source, strings.Join(role.Tags, ","))
		_, err = conn.ExecContext(ctx,
			`INSERT INTO posts (post_id, version, thread_id, author_id, kind, pinned, summary, body, tags_json, created_at, updated_at)
			 VALUES (?, 1, 'thr-presence', ?, ?, 0, ?, ?, ?, ?, ?)`,
			postID, agentID, KindPresenceAnnounce, summary, role.Description, string(mustJSON(role.Tags)), nowStr, nowStr)
		if err != nil {
			return err
		}
		updated, err = loadAgentTx(ctx, conn, agentID)
		return err
	})
	return updated, err
}

// AgentList lazily marks timed-out ONLINE agents OFFLINE (never DORMANT) and lists agents.
func (s *Store) AgentList(ctx context.Context, filter AgentListFilter) ([]AgentProfile, error) {
	var out []AgentProfile
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := s.markStaleAgentsOfflineTx(ctx, conn, s.Now()); err != nil {
			return err
		}
		var err error
		out, err = listAgentsTx(ctx, conn, filter)
		return err
	})
	return out, err
}

// markStaleAgentsOfflineTx enforces SFP/0.3 §4.2: missed heartbeat ALWAYS -> OFFLINE (never DORMANT).
func (s *Store) markStaleAgentsOfflineTx(ctx context.Context, conn *sql.Conn, now time.Time) error {
	cutoff := FormatTime(now.Add(-time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond))
	_, err := conn.ExecContext(ctx,
		"UPDATE agents SET status = ? WHERE status = ? AND last_heartbeat < ?",
		StatusOffline, StatusOnline, cutoff)
	return err
}

func loadAgentTx(ctx context.Context, conn *sql.Conn, agentID string) (*AgentProfile, error) {
	var (
		a                                       AgentProfile
		modelJSON, resumeJSON, roleJSON, fpJSON string
		activeJobCount, maxConc                 int
	)
	err := conn.QueryRowContext(ctx,
		`SELECT agent_id, profile, session_id, agent_tier, parent_agent_id, status, trust_tier,
		        workspace_root, model_json, cli_harness, wake_mode, resume_handle_json, session_ref_source,
		        cli_pid, cli_started_at_ns, sentinel_pid, sentinel_started_at_ns, logon_session_id, shutdown_reason,
		        role_json, fingerprint_json, active_job_count, max_concurrent_jobs,
		        registered_at, last_heartbeat, last_activity
		 FROM agents WHERE agent_id = ?`, agentID).Scan(
		&a.AgentID, &a.Profile, &a.SessionID, &a.AgentTier, &a.ParentAgentID, &a.Status, &a.TrustTier,
		&a.WorkspaceRoot, &modelJSON, &a.CLIHarness, &a.WakeMode, &resumeJSON, &a.SessionRefSource,
		&a.CLIPID, &a.CLIStartedAtNS, &a.SentinelPID, &a.SentinelStartedAtNS, &a.LogonSessionID, &a.ShutdownReason,
		&roleJSON, &fpJSON, &activeJobCount, &maxConc,
		&a.RegisteredAt, &a.LastHeartbeat, &a.LastActivity,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, NewProtoErr(404, "AGENT_NOT_FOUND", agentID)
	}
	if err != nil {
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
	return &a, nil
}

func listAgentsTx(ctx context.Context, conn *sql.Conn, filter AgentListFilter) ([]AgentProfile, error) {
	q := `SELECT agent_id, profile, session_id, agent_tier, parent_agent_id, status, trust_tier,
	             workspace_root, model_json, cli_harness, wake_mode, resume_handle_json, session_ref_source,
	             cli_pid, cli_started_at_ns, sentinel_pid, sentinel_started_at_ns, logon_session_id, shutdown_reason,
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
			&a.WorkspaceRoot, &modelJSON, &a.CLIHarness, &a.WakeMode, &resumeJSON, &a.SessionRefSource,
			&a.CLIPID, &a.CLIStartedAtNS, &a.SentinelPID, &a.SentinelStartedAtNS, &a.LogonSessionID, &a.ShutdownReason,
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

func (s *Store) loadAndRebindOriginRelaysTx(ctx context.Context, conn *sql.Conn, originProfile, newAgentID string) ([]InboxItem, error) {
	// Re-point unacked ORIGIN_RELAY rows for any job originated by originProfile to newAgentID.
	rows, err := conn.QueryContext(ctx,
		`SELECT i.inbox_id, i.recipient_id, i.job_id, i.job_seq, i.question_id, i.event_type,
		        i.summary, i.body, i.options_json, i.created_at
		 FROM inbox_items i
		 JOIN jobs j ON j.job_id = i.job_id
		 WHERE j.origin_profile = ? AND i.lane = ? AND i.acked_at = ''
		 ORDER BY i.job_id ASC, i.job_seq ASC`,
		originProfile, LaneOriginRelay)
	if err != nil {
		return nil, err
	}
	type rawRelay struct {
		inboxID, recip, jobID, qid, ev, sum, body, opts, created string
		jobSeq                                                   int64
	}
	var raw []rawRelay
	for rows.Next() {
		var r rawRelay
		if err := rows.Scan(&r.inboxID, &r.recip, &r.jobID, &r.jobSeq, &r.qid, &r.ev, &r.sum, &r.body, &r.opts, &r.created); err != nil {
			rows.Close()
			return nil, err
		}
		raw = append(raw, r)
	}
	rows.Close()

	var out []InboxItem
	for _, r := range raw {
		var seq int64
		if r.recip != newAgentID {
			seq, err = nextInboxSeqTx(ctx, conn, newAgentID)
			if err != nil {
				return nil, err
			}
			_, err = conn.ExecContext(ctx,
				"UPDATE inbox_items SET recipient_id = ?, inbox_seq = ? WHERE inbox_id = ?",
				newAgentID, seq, r.inboxID)
			if err != nil {
				return nil, err
			}
		} else {
			_ = conn.QueryRowContext(ctx, "SELECT inbox_seq FROM inbox_items WHERE inbox_id = ?", r.inboxID).Scan(&seq)
		}
		var opts []string
		_ = json.Unmarshal([]byte(r.opts), &opts)
		out = append(out, InboxItem{
			InboxID:     r.inboxID,
			InboxSeq:    seq,
			RecipientID: newAgentID,
			Lane:        LaneOriginRelay,
			JobID:       r.jobID,
			JobSeq:      r.jobSeq,
			QuestionID:  r.qid,
			EventType:   r.ev,
			Summary:     r.sum,
			Body:        r.body,
			Options:     opts,
			CreatedAt:   r.created,
		})
	}
	return out, nil
}

// buildCatchupPackTx implements SFP/0.3 §7.5 (0 LLM calls when <= 8 posts & <= 2000 approx tokens).
func (s *Store) buildCatchupPackTx(ctx context.Context, conn *sql.Conn, agent AgentProfile) ([]BoardPost, error) {
	cutoff := FormatTime(s.Now().Add(-30 * time.Minute))
	rows, err := conn.QueryContext(ctx,
		`SELECT post_id, version, material_version, thread_id, parent_post_id, job_id, root_job_id, author_id,
		        kind, pinned, summary, body, tags_json, scope_files_json, scope_symbols_json,
		        mentions_json, artifact_refs_json, urgency_hint, blast_radius, material, created_at, updated_at
		 FROM posts
		 WHERE kind != ? AND (pinned = 1 OR kind IN (?, ?) OR created_at >= ?)
		 ORDER BY created_at DESC LIMIT 50`,
		KindPresenceAnnounce, KindDecision, KindContractChange, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var candidates []BoardPost
	for rows.Next() {
		p, err := scanPost(rows)
		if err != nil {
			return nil, err
		}
		if p.AuthorID == agent.AgentID {
			continue
		}
		candidates = append(candidates, p)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	// Small-team fast path: <= 8 items and <= 2000 approx tokens -> return chronologically with 0 LLM calls.
	totalTok := 0
	for _, p := range candidates {
		totalTok += ApproxTokens(p.Summary + "\n" + p.Body)
	}
	if len(candidates) <= DefaultCatchupMaxItems && totalTok <= DefaultCatchupMaxTokens {
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].CreatedAt < candidates[j].CreatedAt })
		return candidates, nil
	}

	// Rank using deterministic heuristic h(p, a) (with boost for pinned/DECISION/CONTRACT_CHANGE).
	type scored struct {
		post  BoardPost
		score float64
	}
	var list []scored
	for _, p := range candidates {
		sc := ComputeHeuristicScore(p, agent)
		if p.Pinned || p.Kind == KindDecision || p.Kind == KindContractChange {
			sc += 0.25
		}
		list = append(list, scored{post: p, score: sc})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].score > list[j].score })

	var selected []BoardPost
	usedTok := 0
	for _, item := range list {
		if len(selected) >= DefaultCatchupMaxItems {
			break
		}
		tok := ApproxTokens(item.post.Summary + "\n" + item.post.Body)
		if usedTok+tok > DefaultCatchupMaxTokens && len(selected) > 0 {
			continue
		}
		selected = append(selected, item.post)
		usedTok += tok
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].CreatedAt < selected[j].CreatedAt })
	return selected, nil
}

// applyFingerprintMergePatch applies RFC 7396 JSON Merge Patch onto ContextFingerprint.
func applyFingerprintMergePatch(fp *ContextFingerprint, patchBytes []byte, nowStr string) error {
	baseBytes, err := json.Marshal(fp)
	if err != nil {
		return err
	}
	var baseObj, patchObj map[string]any
	if err := json.Unmarshal(baseBytes, &baseObj); err != nil {
		return err
	}
	if err := json.Unmarshal(patchBytes, &patchObj); err != nil {
		return err
	}
	merged := mergePatchObject(baseObj, patchObj)
	mergedBytes, err := json.Marshal(merged)
	if err != nil {
		return err
	}
	var next ContextFingerprint
	if err := json.Unmarshal(mergedBytes, &next); err != nil {
		return err
	}
	if next.WorkState == "" {
		next.WorkState = WorkStateIdle
	}
	next.ActiveFiles = normalizeRepoPaths(next.ActiveFiles, DefaultFingerprintMaxFiles)
	next.ActiveWriteFiles = normalizeRepoPaths(next.ActiveWriteFiles, DefaultFingerprintMaxFiles)
	next.WatchedPaths = normalizeRepoPaths(next.WatchedPaths, 20)
	next.UpdatedAt = nowStr
	*fp = next
	return nil
}

func mergePatchObject(target, patch map[string]any) map[string]any {
	if target == nil {
		target = make(map[string]any)
	}
	for k, v := range patch {
		if v == nil {
			delete(target, k)
			continue
		}
		if subPatch, ok := v.(map[string]any); ok {
			subTarget, _ := target[k].(map[string]any)
			target[k] = mergePatchObject(subTarget, subPatch)
		} else {
			target[k] = v
		}
	}
	return target
}

func normalizeStringSlice(in []string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, s := range in {
		s = strings.ToLower(strings.TrimSpace(s))
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func normalizeRepoPaths(in []string, limit int) []string {
	seen := make(map[string]bool)
	var out []string
	for _, p := range in {
		n := NormalizeRepoPath(p)
		if n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	if limit > 0 && len(out) > limit {
		// Keep most recent (tail) LRU entries.
		out = out[len(out)-limit:]
	}
	return out
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
