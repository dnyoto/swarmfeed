package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"
)

// ResumeExecutor executes headless_resume for DORMANT sessions (injectable in Phase 1 tests).
type ResumeExecutor func(ctx context.Context, handle ResumeHandle, prompt string) error

// DefaultResumeExecutor invokes the compiled CLI adapter in headless mode with validated argv and stdin=DEVNULL.
func DefaultResumeExecutor(ctx context.Context, handle ResumeHandle, prompt string) error {
	adapter, err := ResolveAdapter(handle.Harness)
	if err != nil {
		return err
	}
	argv, err := adapter.BuildArgv("headless", handle.SessionRef, prompt)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Stdin = nil // Go sets Stdin=nil to os.DevNull (mandatory on Windows for claude -p!).
	gcfg := LoadGlobalRecoveryConfig()
	cmd.Env = adapter.ScrubEnv(os.Environ(), gcfg.AllowUnsafeEnv)
	return cmd.Start()
}

type SweeperStats struct {
	AcquiredLeadership bool `json:"acquired_leadership"`
	JobsProcessed      int  `json:"jobs_processed"`
	ClaimTimeouts      int  `json:"claim_timeouts"`
	CrashRecoveries    int  `json:"crash_recoveries"`
	StalledAlerts      int  `json:"stalled_alerts"`
	Tier2Fallbacks     int  `json:"tier2_fallbacks"`
}

func (s *Store) coldStartGraceMs() int {
	if s.Cfg.ColdStartGraceMs > 0 {
		return s.Cfg.ColdStartGraceMs
	}
	return DefaultColdStartGraceMs
}

// AcquireSweeperLease acquires or renews the elected sweeper lease (strictly long-lived MCP/sentinel processes).
// B2 Cold-Start Rule: if the previous sweeper_lease.expires_at lapsed by more than LeaseTTLMs (whole swarm was down:
// reboot, sleep/hibernate, or all terminals closed), automatically open a single swarm-level recovery_grace_until window.
func (s *Store) AcquireSweeperLease(ctx context.Context, holderID string) (bool, error) {
	now := s.Now()
	nowStr := FormatTime(now)
	expStr := FormatTime(now.Add(time.Duration(DefaultSweeperTTLMs) * time.Millisecond))
	acquired := false

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var curHolder, curExp, curGrace string
		err := conn.QueryRowContext(ctx, "SELECT holder_id, expires_at, recovery_grace_until FROM sweeper_lease WHERE id = 1").
			Scan(&curHolder, &curExp, &curGrace)
		if errors.Is(err, sql.ErrNoRows) {
			_, err = conn.ExecContext(ctx,
				"INSERT INTO sweeper_lease (id, holder_id, expires_at, recovery_grace_until, updated_at) VALUES (1, ?, ?, '', ?)",
				holderID, expStr, nowStr)
			if err != nil {
				return err
			}
			acquired = true
			return nil
		}
		if err != nil {
			return err
		}
		if curHolder == holderID || curExp <= nowStr {
			nextGrace := curGrace
			// P1: Open cold-start grace window on ANY lapse of a previously active sweeper lease
			// (prev_expires_at < now), covering the 45-55s outage band cleanly.
			if curHolder != "" && curExp != "" && curExp < nowStr {
				cand := FormatTime(now.Add(time.Duration(s.coldStartGraceMs()) * time.Millisecond))
				if cand > nextGrace {
					nextGrace = cand
				}
			}
			_, err = conn.ExecContext(ctx,
				"UPDATE sweeper_lease SET holder_id = ?, expires_at = ?, recovery_grace_until = ?, updated_at = ? WHERE id = 1",
				holderID, expStr, nextGrace, nowStr)
			if err != nil {
				return err
			}
			acquired = true
		}
		return nil
	})
	return acquired, err
}

// ExtendRecoveryGrace advances the swarm-level sweeper_lease.recovery_grace_until window (used by swarmctl recover).
func (s *Store) ExtendRecoveryGrace(ctx context.Context, d time.Duration) (string, error) {
	if d <= 0 {
		d = time.Duration(s.coldStartGraceMs()) * time.Millisecond
	}
	now := s.Now()
	nowStr := FormatTime(now)
	target := FormatTime(now.Add(d))
	var out string
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var curGrace string
		err := conn.QueryRowContext(ctx, "SELECT recovery_grace_until FROM sweeper_lease WHERE id = 1").Scan(&curGrace)
		if errors.Is(err, sql.ErrNoRows) {
			_, err = conn.ExecContext(ctx,
				"INSERT INTO sweeper_lease (id, holder_id, expires_at, recovery_grace_until, updated_at) VALUES (1, '', ?, ?, ?)",
				nowStr, target, nowStr)
			out = target
			return err
		}
		if err != nil {
			return err
		}
		out = target
		if curGrace > out {
			out = curGrace
		}
		_, err = conn.ExecContext(ctx,
			"UPDATE sweeper_lease SET recovery_grace_until = ?, updated_at = ? WHERE id = 1",
			out, nowStr)
		return err
	})
	return out, err
}

func (s *Store) enqueueSweeperJobTx(ctx context.Context, conn *sql.Conn, jobType, dedupKey string, payload any, runAfter string) error {
	nowStr := FormatTime(s.Now())
	if runAfter == "" {
		runAfter = nowStr
	}
	_, err := conn.ExecContext(ctx,
		`INSERT OR IGNORE INTO sweeper_jobs (id, job_type, dedup_key, payload_json, status, attempts, run_after, created_at, updated_at)
		 VALUES (?, ?, ?, ?, 'PENDING', 0, ?, ?, ?)`,
		NewID("swj"), jobType, dedupKey, string(mustJSON(payload)), runAfter, nowStr, nowStr)
	return err
}

func (s *Store) enqueueDormantWakeTx(ctx context.Context, conn *sql.Conn, agentID, jobID, reason string) error {
	// Single-shot idempotency key guarantees a DORMANT session is NEVER double-resumed for the same job/reason!
	dedupKey := fmt.Sprintf("dormant-wake:%s:%s:%s", agentID, jobID, reason)
	return s.enqueueSweeperJobTx(ctx, conn, "WAKE_DORMANT", dedupKey, map[string]any{
		"agent_id": agentID,
		"job_id":   jobID,
		"reason":   reason,
	}, FormatTime(s.Now()))
}

// SweepOnce executes one full elected-sweeper pass: lease checks, timeouts, stalls, and durable sweeper_jobs.
func (s *Store) SweepOnce(ctx context.Context, holderID string, resumeExec ResumeExecutor) (*SweeperStats, error) {
	if resumeExec == nil {
		resumeExec = DefaultResumeExecutor
	}
	stats := &SweeperStats{}
	ok, err := s.AcquireSweeperLease(ctx, holderID)
	if err != nil || !ok {
		return stats, err
	}
	stats.AcquiredLeadership = true

	// 1. Check expired PROVISIONAL claim timeouts, CONFIRMED crashes, and JOB_STALLED timeouts.
	if err := s.sweepJobTimers(ctx, stats); err != nil {
		return stats, err
	}

	// 2. Claim and execute due durable sweeper_jobs (reclaiming expired 15s item leases cleanly!).
	for i := 0; i < 20; i++ {
		job, err := s.claimNextSweeperJob(ctx, holderID)
		if err != nil {
			return stats, err
		}
		if job == nil {
			break
		}
		stats.JobsProcessed++
		runErr := s.executeSweeperJob(ctx, *job, resumeExec, stats)
		_ = s.finishSweeperJob(ctx, job.ID, runErr)
	}
	return stats, nil
}

type sweeperJobRow struct {
	ID          string
	JobType     string
	PayloadJSON string
	Attempts    int
}

func (s *Store) claimNextSweeperJob(ctx context.Context, holderID string) (*sweeperJobRow, error) {
	now := s.Now()
	nowStr := FormatTime(now)
	itemExp := FormatTime(now.Add(time.Duration(DefaultSweeperItemTTLMs) * time.Millisecond))
	var claimed *sweeperJobRow

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// Reclaim timed-out RUNNING jobs; dead-letter any that exhausted max_attempts (3).
		if _, err := conn.ExecContext(ctx,
			`UPDATE sweeper_jobs SET status = 'DEAD_LETTER', updated_at = ?
			 WHERE status = 'RUNNING' AND lease_expires_at <= ? AND attempts >= ?`,
			nowStr, nowStr, DefaultSweeperMaxAttempts); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE sweeper_jobs SET status = 'PENDING', lease_holder = '', lease_expires_at = '', updated_at = ?
			 WHERE status = 'RUNNING' AND lease_expires_at <= ? AND attempts < ?`,
			nowStr, nowStr, DefaultSweeperMaxAttempts); err != nil {
			return err
		}

		var j sweeperJobRow
		err := conn.QueryRowContext(ctx,
			`SELECT id, job_type, payload_json, attempts FROM sweeper_jobs
			 WHERE status = 'PENDING' AND run_after <= ?
			 ORDER BY run_after ASC, created_at ASC LIMIT 1`, nowStr).
			Scan(&j.ID, &j.JobType, &j.PayloadJSON, &j.Attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		_, err = conn.ExecContext(ctx,
			`UPDATE sweeper_jobs SET status = 'RUNNING', attempts = attempts + 1,
			                         lease_holder = ?, lease_expires_at = ?, updated_at = ?
			 WHERE id = ?`,
			holderID, itemExp, nowStr, j.ID)
		if err != nil {
			return err
		}
		j.Attempts++
		claimed = &j
		return nil
	})
	return claimed, err
}

func (s *Store) finishSweeperJob(ctx context.Context, id string, runErr error) error {
	nowStr := FormatTime(s.Now())
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if runErr == nil {
			_, err := conn.ExecContext(ctx,
				"UPDATE sweeper_jobs SET status = 'DONE', lease_holder = '', lease_expires_at = '', updated_at = ? WHERE id = ?",
				nowStr, id)
			return err
		}
		var attempts int
		_ = conn.QueryRowContext(ctx, "SELECT attempts FROM sweeper_jobs WHERE id = ?", id).Scan(&attempts)
		nextStatus := "PENDING"
		if attempts >= DefaultSweeperMaxAttempts {
			nextStatus = "DEAD_LETTER"
		}
		_, err := conn.ExecContext(ctx,
			"UPDATE sweeper_jobs SET status = ?, lease_holder = '', lease_expires_at = '', last_error = ?, updated_at = ? WHERE id = ?",
			nextStatus, runErr.Error(), nowStr, id)
		return err
	})
}

func (s *Store) executeSweeperJob(ctx context.Context, sj sweeperJobRow, resumeExec ResumeExecutor, stats *SweeperStats) error {
	switch sj.JobType {
	case "CLOSE_BID_WINDOW":
		var payload struct {
			JobID string `json:"job_id"`
		}
		if err := json.Unmarshal([]byte(sj.PayloadJSON), &payload); err != nil {
			return err
		}
		var wakeAgents []string
		err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
			_, err := s.closeBidWindowTx(ctx, conn, payload.JobID, &wakeAgents)
			return err
		})
		for _, a := range wakeAgents {
			_ = s.Wake.Notify(a)
		}
		return err

	case "WAKE_DORMANT":
		var payload struct {
			AgentID string `json:"agent_id"`
			JobID   string `json:"job_id"`
			Reason  string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(sj.PayloadJSON), &payload); err != nil {
			return err
		}
		var handle *ResumeHandle
		var status string
		err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
			a, err := loadAgentTx(ctx, conn, payload.AgentID)
			if err != nil {
				return err
			}
			status = a.Status
			handle = a.ResumeHandle
			return nil
		})
		if err != nil || status != StatusDormant || handle == nil {
			// Never resume an ONLINE/OFFLINE/DONE session (§8.2 #2)!
			return nil
		}
		prompt := fmt.Sprintf("[SwarmFeed Wake] You have a %s event for job %s. Call feed_pull(agent_id=%q) and respond or confirm with job_update(CLAIMED).",
			payload.Reason, payload.JobID, payload.AgentID)
		return resumeExec(ctx, *handle, prompt)

	case "SCORE_POST":
		return s.executeScorePostJob(ctx, sj.PayloadJSON, stats)

	default:
		return fmt.Errorf("unknown sweeper_job type %q", sj.JobType)
	}
}

func (s *Store) sweepJobTimers(ctx context.Context, stats *SweeperStats) error {
	now := s.Now()
	nowStr := FormatTime(now)
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := s.markStaleAgentsOfflineTx(ctx, conn, now); err != nil {
			return err
		}

		// B2: During a swarm-level cold-start or coordinated recovery grace window, pause both PROVISIONAL and CONFIRMED expiry.
		var graceUntil string
		_ = conn.QueryRowContext(ctx, "SELECT recovery_grace_until FROM sweeper_lease WHERE id = 1").Scan(&graceUntil)
		inRecoveryGrace := graceUntil != "" && graceUntil > nowStr

		if !inRecoveryGrace {
			// 1. Expired PROVISIONAL claim_timeout -> exclude owner & re-route immediately!
			rows, err := conn.QueryContext(ctx,
				"SELECT job_id, owner_agent_id FROM jobs WHERE status = ? AND claim_expires_at != '' AND claim_expires_at <= ?",
				JobProvisional, nowStr)
			if err != nil {
				return err
			}
			type expRow struct{ jobID, owner string }
			var provExpired []expRow
			for rows.Next() {
				var r expRow
				if rows.Scan(&r.jobID, &r.owner) == nil {
					provExpired = append(provExpired, r)
				}
			}
			rows.Close()

			for _, r := range provExpired {
				stats.ClaimTimeouts++
				addExcludedTx(ctx, conn, r.jobID, r.owner)
				if _, err := conn.ExecContext(ctx,
					`UPDATE jobs SET status = ?, owner_agent_id = '', lease_id = '', claim_expires_at = '',
					                 triage_round = triage_round + 1, updated_at = ?
					 WHERE job_id = ?`,
					JobOpenForTriage, nowStr, r.jobID); err != nil {
					return err
				}
				if _, err := s.triageJobTx(ctx, conn, r.jobID, "", &wakeAgents); err != nil {
					return err
				}
			}

			// 2. Expired CONFIRMED leases (crashed owner):
			//    - worktree mode -> auto re-triage (protected by merge-time job_verify_merge)
			//    - shared mode -> AWAITING_RECOVERY_CONFIRM via NEEDS_HUMAN_INPUT (NO silent steal!)
			rows, err = conn.QueryContext(ctx,
				"SELECT job_id, owner_agent_id, workspace_mode FROM jobs WHERE status = ? AND lease_expires_at != '' AND lease_expires_at <= ?",
				JobConfirmed, nowStr)
			if err != nil {
				return err
			}
			type crashRow struct{ jobID, owner, mode string }
			var crashed []crashRow
			for rows.Next() {
				var r crashRow
				if rows.Scan(&r.jobID, &r.owner, &r.mode) == nil {
					crashed = append(crashed, r)
				}
			}
			rows.Close()

			for _, r := range crashed {
				stats.CrashRecoveries++
				if _, err := conn.ExecContext(ctx,
					"UPDATE agents SET active_job_count = MAX(0, active_job_count - 1) WHERE agent_id = ?", r.owner); err != nil {
					return err
				}
				job, err := loadJobTx(ctx, conn, r.jobID)
				if err != nil {
					continue
				}
				if r.mode == WorkspaceWorktree {
					addExcludedTx(ctx, conn, r.jobID, r.owner)
					if _, err := conn.ExecContext(ctx,
						`UPDATE jobs SET status = ?, owner_agent_id = '', lease_id = '', lease_expires_at = '',
						                 triage_round = triage_round + 1, updated_at = ?
						 WHERE job_id = ?`,
						JobOpenForTriage, nowStr, r.jobID); err != nil {
						return err
					}
					if err := s.relayOriginTx(ctx, conn, *job, EventReassigned,
						fmt.Sprintf("Worktree owner %s lease expired; auto-retrying triage for %s", r.owner, r.jobID),
						"", nil, "", &wakeAgents); err != nil {
						return err
					}
					if _, err := s.triageJobTx(ctx, conn, r.jobID, "", &wakeAgents); err != nil {
						return err
					}
				} else {
					qID := NewID("q")
					opts := []string{"1: Reassign job", "2: Abort job", "3: Owner is back, continue"}
					if _, err := conn.ExecContext(ctx,
						"UPDATE jobs SET status = ?, lease_expires_at = '', updated_at = ? WHERE job_id = ?",
						JobAwaitingRecoveryConfirm, nowStr, r.jobID); err != nil {
						return err
					}
					if _, err := conn.ExecContext(ctx,
						`INSERT INTO job_questions (question_id, job_id, asked_by, prompt, options_json, status, created_at)
						 VALUES (?, ?, 'sweeper', ?, ?, 'OPEN', ?)`,
						qID, r.jobID,
						fmt.Sprintf("Owner %s crashed on shared-workspace job %s. Confirm recovery action:", r.owner, r.jobID),
						string(mustJSON(opts)), nowStr); err != nil {
						return err
					}
					if err := s.relayOriginTx(ctx, conn, *job, EventNeedsHumanInput,
						fmt.Sprintf("[Job %s owner %s expired in shared workspace (%s) — reply '1' to reassign, '2' to abort, or '3' to continue]", r.jobID, r.owner, qID),
						"", opts, qID, &wakeAgents); err != nil {
						return err
					}
				}
			}
		}

		// 3. Progress timeout -> JOB_STALLED (emitted ONCE per stall episode, NEVER steals lease!).
		rows, err := conn.QueryContext(ctx,
			`SELECT j.job_id, j.owner_agent_id, a.last_activity, j.created_at, a.cli_harness
			 FROM jobs j JOIN agents a ON a.agent_id = j.owner_agent_id
			 WHERE j.status = ? AND j.stalled_notified = 0`, JobConfirmed)
		if err != nil {
			return err
		}
		type stallCand struct{ jobID, owner, lastAct, jobCreated, harness string }
		var stallCands []stallCand
		for rows.Next() {
			var c stallCand
			if rows.Scan(&c.jobID, &c.owner, &c.lastAct, &c.jobCreated, &c.harness) == nil {
				stallCands = append(stallCands, c)
			}
		}
		rows.Close()

		for _, c := range stallCands {
			if c.lastAct == "" && c.jobCreated == "" {
				continue
			}
			latest := ParseTime(c.lastAct)
			if jCr := ParseTime(c.jobCreated); jCr.After(latest) {
				latest = jCr
			}
			timeoutMs := s.Cfg.ProgressTimeoutTier1Ms
			if c.harness == "custom" {
				timeoutMs = s.Cfg.ProgressTimeoutTier2Ms
			}
			if now.Sub(latest) >= time.Duration(timeoutMs)*time.Millisecond {
				stats.StalledAlerts++
				if _, err := conn.ExecContext(ctx, "UPDATE jobs SET stalled_notified = 1 WHERE job_id = ?", c.jobID); err != nil {
					return err
				}
				if job, err := loadJobTx(ctx, conn, c.jobID); err == nil {
					if err := s.relayOriginTx(ctx, conn, *job, EventStalled,
						fmt.Sprintf("Job %s has had no activity from %s for %d min (lease still alive)", c.jobID, c.owner, timeoutMs/60000),
						"", nil, "", &wakeAgents); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return err
}

// executeScorePostJob runs Stage 1 scoring with N>20 blast_radius, N>30 High-N pre-filter,
// $/hr global budget guard, Stage 1 URGENT structural guard + 3/min/author cap, and Tier 2 fallback.
func (s *Store) executeScorePostJob(ctx context.Context, payloadJSON string, stats *SweeperStats) error {
	var payload struct {
		PostID          string   `json:"post_id"`
		Version         int      `json:"version"`
		MaterialVersion int      `json:"material_version"`
		IsEdit          bool     `json:"is_edit"`
		MaterialChanged bool     `json:"material_changed"`
		CandidateIDs    []string `json:"candidate_ids"`
	}
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return err
	}

	var post BoardPost
	var candidates []AgentProfile
	var onlineCount int
	var spentLastHourUSD float64

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		p, err := loadPostTx(ctx, conn, payload.PostID)
		if err != nil {
			return err
		}
		// B2: Only supersede if a newer MATERIAL edit replaced this scoring pass; non-material typo edits must NOT drop pending scoring!
		if payload.MaterialVersion > 0 && p.MaterialVersion != payload.MaterialVersion {
			return nil
		}
		post = *p
		allOnline, err := listAgentsTx(ctx, conn, AgentListFilter{Status: StatusOnline})
		if err != nil {
			return err
		}
		onlineCount = len(allOnline)
		candSet := make(map[string]bool)
		for _, id := range payload.CandidateIDs {
			candSet[id] = true
		}
		for _, a := range allOnline {
			if candSet[a.AgentID] {
				candidates = append(candidates, a)
			}
		}
		cutoff := FormatTime(s.Now().Add(-1 * time.Hour))
		_ = conn.QueryRowContext(ctx,
			"SELECT COALESCE(SUM(cost_usd), 0.0) FROM classifier_usage WHERE ts >= ?", cutoff).
			Scan(&spentLastHourUSD)
		return nil
	})
	if err != nil || len(candidates) == 0 {
		return err
	}

	budgetExhausted := spentLastHourUSD >= s.Cfg.MaxUSDPerHour

	// Step A: Post-level blast_radius triage ONLY when N > 20 (§7.2).
	if onlineCount > 20 && post.BlastRadius == "" && !budgetExhausted && s.Classifier != nil {
		if tri, err := s.Classifier.ClassifyPost(ctx, post, s.Tags.Tags); err == nil && tri != nil {
			post.BlastRadius = tri.BlastRadius
			if len(tri.Tags) > 0 {
				post.Tags = normalizeStringSlice(append(post.Tags, tri.Tags...))
			}
			cost := estimateCallCostUSD(s.Cfg.ClassifierPrimary, tri.InputTokens, tri.OutputTokens)
			spentLastHourUSD += cost
			if err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
				if _, err := conn.ExecContext(ctx,
					"UPDATE posts SET blast_radius = ?, tags_json = ? WHERE post_id = ?",
					post.BlastRadius, string(mustJSON(post.Tags)), post.PostID); err != nil {
					return err
				}
				_, err := conn.ExecContext(ctx,
					"INSERT INTO classifier_usage (ts, post_id, post_version, input_tokens, output_tokens, cost_usd, tier) VALUES (?, ?, ?, ?, ?, ?, 'PRIMARY')",
					FormatTime(s.Now()), post.PostID, post.MaterialVersion, tri.InputTokens, tri.OutputTokens, cost)
				return err
			}); err != nil {
				return fmt.Errorf("record classify usage: %w", err)
			}
		}
	}

	// Step A2: Triage-detected blast_radius == global structural bypass (non-CONTRACT_CHANGE):
	// F1: scoped to post.RootJobID when non-empty (workspace-wide only when RootJobID == "");
	// F2: marked explicitly via DeliveryModeTrailerOnly (never display Reason text!), guarded by 3/min/author cap,
	// skipping Stage-1 per-agent batch scoring completely.
	if post.BlastRadius == BlastGlobal && post.Kind != KindContractChange {
		bypassed := false
		if err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
			withinCap, err := s.tryClaimHighBlastQuotaTx(ctx, conn, post.AuthorID, post.PostID, s.Now())
			if err != nil {
				return err
			}
			if !withinCap {
				// Over 3/min author quota: downgrade to module and fall through to normal Stage-1 filtering.
				post.BlastRadius = BlastModule
				_, err := conn.ExecContext(ctx, "UPDATE posts SET blast_radius = ? WHERE post_id = ?", BlastModule, post.PostID)
				return err
			}
			targets := filterGlobalBypassRecipients(post, candidates)
			for _, a := range targets {
				if err := s.upsertPostInboxTx(ctx, conn, a.AgentID, LaneRoutine, post, 0.0, ActionFYI,
					"Global update (triage blast_radius=global)", true, DeliveryModeTrailerOnly, payload.IsEdit, payload.MaterialChanged); err != nil {
					return err
				}
			}
			bypassed = true
			return nil
		}); err != nil {
			return err
		}
		if bypassed {
			return nil
		}
	}

	// Step B: High-N Pre-Filter ONLY when N > 30 and not global (§7.2).
	selected := candidates
	if onlineCount > 30 && post.BlastRadius != BlastGlobal {
		var mustInclude []AgentProfile
		type restItem struct {
			agent AgentProfile
			h     float64
		}
		var rest []restItem
		for _, a := range candidates {
			// Structural bypass: DECISION/CONTRACT_CHANGE in same root_job_id, OR online Main Orchestrators.
			structural := (post.Kind == KindDecision || post.Kind == KindContractChange) && post.RootJobID != "" && agentOnJob(a, "", post.RootJobID)
			if structural || a.AgentTier == TierOrchestrator {
				mustInclude = append(mustInclude, a)
			} else {
				rest = append(rest, restItem{agent: a, h: ComputeHeuristicScore(post, a)})
			}
		}
		sort.Slice(rest, func(i, j int) bool { return rest[i].h > rest[j].h })
		limit := 40
		if len(rest) < limit {
			limit = len(rest)
		}
		selected = mustInclude
		for i := 0; i < limit; i++ {
			selected = append(selected, rest[i].agent)
		}
	}

	// Step C: Score selected agents in batches of 20 (or Tier 2 heuristic if over budget / unavailable).
	const batchSize = 20
	agentByID := make(map[string]AgentProfile, len(selected))
	for _, a := range selected {
		agentByID[a.AgentID] = a
	}

	var allScores []AgentScoreOutput
	usedTier2 := false
	for start := 0; start < len(selected); start += batchSize {
		end := start + batchSize
		if end > len(selected) {
			end = len(selected)
		}
		batch := selected[start:end]

		var batchRes *BatchScoreOutput
		if !budgetExhausted && s.Classifier != nil && spentLastHourUSD < s.Cfg.MaxUSDPerHour {
			r, err := s.Classifier.ScoreBatch(ctx, post, batch)
			if err == nil && r != nil {
				batchRes = r
				ep := s.Cfg.ClassifierPrimary
				if r.Tier == "FALLBACK" && s.Cfg.ClassifierFallback != nil {
					ep = s.Cfg.ClassifierFallback
				}
				cost := estimateCallCostUSD(ep, r.InputTokens, r.OutputTokens)
				spentLastHourUSD += cost
				if err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
					_, err := conn.ExecContext(ctx,
						"INSERT INTO classifier_usage (ts, post_id, post_version, input_tokens, output_tokens, cost_usd, tier) VALUES (?, ?, ?, ?, ?, ?, ?)",
						FormatTime(s.Now()), post.PostID, post.MaterialVersion, r.InputTokens, r.OutputTokens, cost, r.Tier)
					return err
				}); err != nil {
					return fmt.Errorf("record score usage: %w", err)
				}
			}
		}

		if batchRes != nil {
			allScores = append(allScores, batchRes.Scores...)
		} else {
			// Tier 2 deterministic fallback.
			usedTier2 = true
			for _, a := range batch {
				h := ComputeHeuristicScore(post, a)
				if h >= 0.20 || isCriticalPost(post) {
					allScores = append(allScores, AgentScoreOutput{
						AgentID:    a.AgentID,
						Relevance:  h,
						Priority:   LaneRoutine,
						ActionHint: heuristicActionHint(post, a),
						Reason:     "Tier 2 deterministic relevance score",
					})
				}
			}
		}
	}
	if usedTier2 {
		stats.Tier2Fallbacks++
		if err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
			_, err := conn.ExecContext(ctx,
				"INSERT INTO classifier_usage (ts, post_id, post_version, input_tokens, output_tokens, cost_usd, tier) VALUES (?, ?, ?, 0, 0, 0.0, 'TIER2')",
				FormatTime(s.Now()), post.PostID, post.MaterialVersion)
			return err
		}); err != nil {
			return fmt.Errorf("record tier2 usage: %w", err)
		}
	}

	// Step D: Apply Stage 1 URGENT prompt-injection guard + 3 posts/min/author cap + per-agent τ_a filter.
	isCrit := isCriticalPost(post)
	var wakeAgents []string

	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		now := s.Now()
		nowStr := FormatTime(now)
		cutoff := FormatTime(now.Add(-1 * time.Minute))
		if _, err := conn.ExecContext(ctx, "DELETE FROM urgent_escalations WHERE created_at < ?", cutoff); err != nil {
			return err
		}

		var authorEscCount int
		if err := conn.QueryRowContext(ctx,
			"SELECT COUNT(DISTINCT post_id) FROM urgent_escalations WHERE author_id = ?", post.AuthorID).
			Scan(&authorEscCount); err != nil {
			return err
		}
		recordedEscForPost := false

		for _, sc := range allScores {
			a, ok := agentByID[sc.AgentID]
			if !ok {
				continue
			}
			rel := Clamp(sc.Relevance, 0.0, 1.0)
			lane := LaneRoutine

			if strings.EqualFold(sc.Priority, LaneUrgent) {
				// Prompt-injection guard (§7.2): requires Stage 0 structural backing AND <= 3 escalated posts/min/author!
				backed := hasUrgentStructuralBacking(post, a)
				withinCap := recordedEscForPost || authorEscCount < DefaultMaxUrgentEscPerMin
				if backed && withinCap {
					lane = LaneUrgent
					if !recordedEscForPost {
						if _, err := conn.ExecContext(ctx,
							"INSERT INTO urgent_escalations (author_id, post_id, created_at) VALUES (?, ?, ?)",
							post.AuthorID, post.PostID, nowStr); err != nil {
							return err
						}
						recordedEscForPost = true
						authorEscCount++
					}
				} else {
					// Downgrade unbacked / rate-capped escalation cleanly to ROUTINE.
					lane = LaneRoutine
				}
			}

			tau := s.effectiveTauTx(ctx, conn, a.AgentID)
			if lane == LaneRoutine && rel < tau {
				continue
			}
			hint := sc.ActionHint
			if hint == "" {
				hint = ActionFYI
			}
			if err := s.upsertPostInboxTx(ctx, conn, a.AgentID, lane, post, rel, hint, sc.Reason, isCrit || lane == LaneUrgent, DeliveryModeNormal, payload.IsEdit, payload.MaterialChanged); err != nil {
				return err
			}
			if lane == LaneUrgent {
				wakeAgents = append(wakeAgents, a.AgentID)
			}
		}
		return nil
	})
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return err
}
