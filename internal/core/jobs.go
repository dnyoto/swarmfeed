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

const (
	WeightRole         = 0.35
	WeightSkill        = 0.25
	WeightConfidence   = 0.25
	WeightLoad         = 0.15
	WeightOrigin       = 0.02
	WeightEndorsement  = 0.05
	WeightDormant      = 0.08
	FastPathMargin     = 0.15
	HandoffTargetBonus = 0.10
)

type JobSubmitRequest struct {
	RequestID            string   `json:"request_id"`
	JobID                string   `json:"job_id,omitempty"`
	ParentJobID          string   `json:"parent_job_id,omitempty"`
	ParentFencingToken   int64    `json:"parent_fencing_token,omitempty"`
	OriginProfile        string   `json:"origin_profile"`
	OriginSessionID      string   `json:"origin_session_id"`
	OriginAgentID        string   `json:"origin_agent_id"`
	Prompt               string   `json:"prompt"`
	IntentTags           []string `json:"intent_tags,omitempty"`
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
	MinTrustTier         string   `json:"min_trust_tier,omitempty"`
	DependsOnJobIDs      []string `json:"depends_on_job_ids,omitempty"`
	ContextRefs          []string `json:"context_refs,omitempty"`
	ExplicitTarget       string   `json:"explicit_target,omitempty"`
	ComplexityHint       string   `json:"complexity_hint,omitempty"`
	WorkspaceMode        string   `json:"workspace_mode,omitempty"`
}

type JobSubmitResult struct {
	Job           JobEnvelope `json:"job"`
	RoutingPath   string      `json:"routing_path"` // SOLO_ORIGIN | FAST_PATH | NEGOTIATION | WAITING_ON_DEPS | BLOCKED
	AwardedTo     string      `json:"awarded_to,omitempty"`
	CandidateIDs  []string    `json:"candidate_ids,omitempty"`
	BlockedReason string      `json:"blocked_reason,omitempty"`
}

type JobBidResult struct {
	Accepted      bool         `json:"accepted"`
	WindowClosed  bool         `json:"window_closed"`
	Job           *JobEnvelope `json:"job,omitempty"`
}

type JobUpdateRequest struct {
	RequestID    string    `json:"request_id"`
	JobID        string    `json:"job_id"`
	AgentID      string    `json:"agent_id"`
	FencingToken int64     `json:"fencing_token"`
	EventType    string    `json:"event_type"` // CLAIMED | MILESTONE | NEEDS_HUMAN_INPUT | COMPLETED | FAILED | ABORTED
	Summary      string    `json:"summary,omitempty"`
	Body         string    `json:"body,omitempty"`
	PhaseChanged bool      `json:"phase_changed,omitempty"`
	Options      []string  `json:"options,omitempty"`
	ArtifactRefs []string  `json:"artifact_refs,omitempty"`
	MergeRef     *MergeRef `json:"merge_ref,omitempty"`
	TestsResult  string    `json:"tests_result,omitempty"` // pass | fail | none_run
}

type JobUpdateResult struct {
	Job         JobEnvelope `json:"job"`
	JobSeq      int64       `json:"job_seq"`
	QuestionID  string      `json:"question_id,omitempty"`
	Throttled   bool        `json:"throttled,omitempty"`
	UnblockedIDs []string   `json:"unblocked_job_ids,omitempty"`
}

type JobAnswerQuestionRequest struct {
	RequestID   string `json:"request_id"`
	QuestionID  string `json:"question_id"`
	Answer      string `json:"answer"`
	SessionID   string `json:"session_id"`
	AutoCapture bool   `json:"auto_capture,omitempty"` // if true, ignore unrelated free text (§10 safe capture)
}

// MatchPendingQuestionReply implements SFP/0.3 §5.2 #4 & §10 safe auto-capture:
// matches ONLY an explicit 1-based option index, exact option label, or explicit '>' / '/answer' prefix.
// Unrelated human free text returns ("", false) so normal prompts are never hijacked.
func MatchPendingQuestionReply(input string, options []string) (string, bool) {
	s := strings.TrimSpace(input)
	if s == "" {
		return "", false
	}
	if strings.HasPrefix(s, ">") {
		ans := strings.TrimSpace(strings.TrimPrefix(s, ">"))
		if ans != "" {
			return ans, true
		}
		return "", false
	}
	lower := strings.ToLower(s)
	if strings.HasPrefix(lower, "/answer ") {
		ans := strings.TrimSpace(s[len("/answer "):])
		if ans != "" {
			return ans, true
		}
		return "", false
	}
	// Check exact 1-based option number ("1", "2", ...).
	if len(options) > 0 {
		allDigits := true
		val := 0
		for _, r := range s {
			if r < '0' || r > '9' {
				allDigits = false
				break
			}
			val = val*10 + int(r-'0')
		}
		if allDigits && val >= 1 && val <= len(options) {
			return options[val-1], true
		}
		for _, opt := range options {
			if strings.EqualFold(s, strings.TrimSpace(opt)) {
				return opt, true
			}
		}
	}
	return "", false
}

type JobAnswerQuestionResult struct {
	QuestionID string `json:"question_id"`
	JobID      string `json:"job_id"`
	AskedBy    string `json:"asked_by"`
	Resolved   bool   `json:"resolved"`
}

type JobHandoffRequest struct {
	RequestID       string   `json:"request_id"`
	JobID           string   `json:"job_id"`
	AgentID         string   `json:"agent_id"`
	FencingToken    int64    `json:"fencing_token"`
	Reason          string   `json:"reason"`
	ArtifactRefs    []string `json:"artifact_refs,omitempty"`
	SuggestedTarget string   `json:"suggested_target,omitempty"`
}

type JobAttachRequest struct {
	RequestID          string `json:"request_id"`
	JobID              string `json:"job_id"`
	NewOriginProfile   string `json:"new_origin_profile"`
	NewOriginSessionID string `json:"new_origin_session_id"`
	NewOriginAgentID   string `json:"new_origin_agent_id"`
}

type JobRateRequest struct {
	RequestID string  `json:"request_id"`
	JobID     string  `json:"job_id"`
	Score     float64 `json:"score"`
	Note      string  `json:"note,omitempty"`
}

type JobVerifyMergeResult struct {
	Verified     bool   `json:"verified"`
	JobID        string `json:"job_id"`
	FencingToken int64  `json:"fencing_token"`
	Branch       string `json:"branch"`
	HeadSHA      string `json:"head_sha"`
}

// JobSubmit implements SFP/0.3 §5.1 and §6.1.
func (s *Store) JobSubmit(ctx context.Context, req JobSubmitRequest) (*JobSubmitResult, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "prompt is required")
	}
	if req.OriginProfile == "" {
		req.OriginProfile = req.OriginAgentID
	}
	if req.MinTrustTier == "" {
		req.MinTrustTier = TrustStandard
	}
	if req.ComplexityHint == "" {
		req.ComplexityHint = ComplexityMedium
	}
	if req.WorkspaceMode == "" {
		req.WorkspaceMode = WorkspaceShared
	}
	req.IntentTags = normalizeStringSlice(req.IntentTags)
	req.RequiredCapabilities = normalizeStringSlice(req.RequiredCapabilities)
	req.ContextRefs = normalizeRepoPaths(req.ContextRefs, 32)

	scopeKey := req.OriginAgentID
	if scopeKey == "" {
		scopeKey = req.OriginSessionID
	}
	reqHash := payloadHash(req)

	var res JobSubmitResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		now := s.Now()
		nowStr := FormatTime(now)
		if err := s.markStaleAgentsOfflineTx(ctx, conn, now); err != nil {
			return err
		}

		jobID := req.JobID
		if jobID == "" {
			jobID = NewID("job")
		}
		rootJobID := jobID
		originProfile := req.OriginProfile
		originSession := req.OriginSessionID
		originAgent := req.OriginAgentID

		if req.ParentJobID != "" {
			parent, err := loadJobTx(ctx, conn, req.ParentJobID)
			if err != nil {
				return err
			}
			// Validate parent fencing token if parent already holds a lease.
			if parent.FencingToken > 0 && req.ParentFencingToken > 0 && req.ParentFencingToken != parent.FencingToken {
				return NewProtoErr(409, "FENCING_TOKEN_STALE", "parent_fencing_token mismatch")
			}
			rootJobID = parent.RootJobID
			// Child jobs roll up ORIGIN_RELAY to the root/parent origin.
			if originProfile == "" {
				originProfile = parent.OriginProfile
			}
			if originSession == "" {
				originSession = parent.OriginSessionID
			}
			if originAgent == "" {
				originAgent = parent.OriginAgentID
			}
		}

		// Validate depends_on_job_ids belong to same root_job_id and are acyclic.
		initialStatus := JobOpenForTriage
		var inheritedRefs []string
		hasFailedDep := false
		hasIncompleteDep := false
		for _, depID := range req.DependsOnJobIDs {
			if depID == jobID {
				return NewProtoErr(400, "INVALID_DEPENDENCY_CYCLE", "job cannot depend on itself")
			}
			dep, err := loadJobTx(ctx, conn, depID)
			if err != nil {
				return NewProtoErr(404, "DEPENDENCY_NOT_FOUND", fmt.Sprintf("dependency %s not found", depID))
			}
			if dep.RootJobID != rootJobID {
				return NewProtoErr(400, "INVALID_DEPENDENCY_SCOPE", "depends_on_job_ids must belong to the same root_job_id")
			}
			if hasCycleTx(ctx, conn, depID, jobID) {
				return NewProtoErr(400, "INVALID_DEPENDENCY_CYCLE", "dependency cycle detected")
			}
			switch dep.Status {
			case JobCompleted:
				inheritedRefs = append(inheritedRefs, dep.ArtifactRefs...)
			case JobFailed, JobAborted:
				hasFailedDep = true
			default:
				hasIncompleteDep = true
			}
		}
		if hasFailedDep {
			initialStatus = JobBlocked
		} else if hasIncompleteDep {
			initialStatus = JobWaitingOnDeps
		}

		allContextRefs := append([]string{}, req.ContextRefs...)
		allContextRefs = append(allContextRefs, inheritedRefs...)

		_, err := conn.ExecContext(ctx,
			`INSERT INTO jobs (
				job_id, parent_job_id, root_job_id, origin_profile, origin_session_id, origin_agent_id,
				prompt, intent_tags_json, required_capabilities_json, min_trust_tier,
				depends_on_json, context_refs_json, explicit_target, complexity_hint,
				workspace_mode, status, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			jobID, req.ParentJobID, rootJobID, originProfile, originSession, originAgent,
			req.Prompt, string(mustJSON(req.IntentTags)), string(mustJSON(req.RequiredCapabilities)), req.MinTrustTier,
			string(mustJSON(req.DependsOnJobIDs)), string(mustJSON(allContextRefs)), req.ExplicitTarget, req.ComplexityHint,
			req.WorkspaceMode, initialStatus, nowStr, nowStr)
		if err != nil {
			return err
		}

		if initialStatus == JobWaitingOnDeps {
			job, _ := loadJobTx(ctx, conn, jobID)
			res = JobSubmitResult{Job: *job, RoutingPath: "WAITING_ON_DEPS"}
			return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
		}
		if initialStatus == JobBlocked {
			job, _ := loadJobTx(ctx, conn, jobID)
			_ = s.relayOriginTx(ctx, conn, *job, EventBlocked, "Blocked: upstream dependency failed", "", nil, "", &wakeAgents)
			res = JobSubmitResult{Job: *job, RoutingPath: "BLOCKED", BlockedReason: "UPSTREAM_FAILED"}
			return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
		}

		tr, err := s.triageJobTx(ctx, conn, jobID, "", &wakeAgents)
		if err != nil {
			return err
		}
		res = *tr
		return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// triageJobTx runs deterministic Pre-Bid + Fast-Path or opens Step 3 Negotiation.
func (s *Store) triageJobTx(ctx context.Context, conn *sql.Conn, jobID, suggestedTarget string, wakeAgents *[]string) (*JobSubmitResult, error) {
	job, err := loadJobTx(ctx, conn, jobID)
	if err != nil {
		return nil, err
	}
	now := s.Now()
	nowStr := FormatTime(now)

	excluded := loadExcludedSetTx(ctx, conn, jobID)
	allOrchs, err := listAgentsTx(ctx, conn, AgentListFilter{AgentTier: TierOrchestrator})
	if err != nil {
		return nil, err
	}

	// Explicit target bypass (§5.1 #1).
	if job.ExplicitTarget != "" {
		var target *AgentProfile
		for i := range allOrchs {
			if allOrchs[i].AgentID == job.ExplicitTarget || allOrchs[i].Profile == job.ExplicitTarget {
				target = &allOrchs[i]
				break
			}
		}
		if target == nil || (target.Status != StatusOnline && target.Status != StatusDormant) {
			return s.markJobBlockedTx(ctx, conn, *job, fmt.Sprintf("explicit_target %q is not ONLINE or DORMANT", job.ExplicitTarget), wakeAgents)
		}
		if reason := checkEligibility(*target, *job); reason != "" {
			return s.markJobBlockedTx(ctx, conn, *job, fmt.Sprintf("explicit_target %q ineligible: %s", target.AgentID, reason), wakeAgents)
		}
		return s.awardJobTx(ctx, conn, *job, *target, "FAST_PATH", wakeAgents)
	}

	type scoredCandidate struct {
		agent AgentProfile
		r     float64
		qHat  float64
		kappa float64
		score float64
	}
	var cands []scoredCandidate
	for _, a := range allOrchs {
		if a.Status != StatusOnline && a.Status != StatusDormant {
			continue
		}
		if excluded[a.AgentID] {
			continue
		}
		if checkEligibility(a, *job) != "" {
			continue
		}
		r := computeRoleMatch(a, *job)
		qHat, err := s.computeMultiTagQHatTx(ctx, conn, a, job.IntentTags)
		if err != nil {
			return nil, err
		}
		kappa, err := s.ComputeConfidenceCalibrationTx(ctx, conn, a.AgentID)
		if err != nil {
			return nil, err
		}
		load := Clamp(float64(a.Capacity.ActiveJobCount)/float64(maxInt(1, a.Capacity.MaxConcurrentJobs)), 0, 1)
		sc := WeightRole*r + WeightSkill*qHat + WeightConfidence*(kappa*qHat) - WeightLoad*load
		if a.AgentID == job.OriginAgentID {
			sc += WeightOrigin
		}
		if a.Status == StatusDormant {
			sc -= WeightDormant
		}
		if suggestedTarget != "" && (a.AgentID == suggestedTarget || a.Profile == suggestedTarget) {
			sc += HandoffTargetBonus
		}
		cands = append(cands, scoredCandidate{agent: a, r: r, qHat: qHat, kappa: kappa, score: sc})
	}

	if len(cands) == 0 {
		return s.markJobBlockedTx(ctx, conn, *job, "no eligible ONLINE/DORMANT orchestrators match required capabilities/exclusions", wakeAgents)
	}

	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score != cands[j].score {
			return cands[i].score > cands[j].score
		}
		if cands[i].agent.AgentID == job.OriginAgentID {
			return true
		}
		if cands[j].agent.AgentID == job.OriginAgentID {
			return false
		}
		return cands[i].agent.AgentID < cands[j].agent.AgentID
	})

	top := cands[0]
	marginOK := len(cands) == 1 || (top.score-cands[1].score >= FastPathMargin)
	underCap := top.agent.Capacity.ActiveJobCount < maxInt(1, top.agent.Capacity.MaxConcurrentJobs)
	wakeable := top.agent.WakeMode != WakeModeManual || top.agent.AgentID == job.OriginAgentID
	if marginOK && underCap && wakeable && job.ComplexityHint != ComplexityMultiDomain {
		return s.awardJobTx(ctx, conn, *job, top.agent, "FAST_PATH", wakeAgents)
	}

	// Open Step 3 Bounded Negotiation Window.
	deadlineStr := FormatTime(now.Add(time.Duration(s.Cfg.BidDeadlineMs) * time.Millisecond))
	_, err = conn.ExecContext(ctx,
		"UPDATE jobs SET status = ?, bid_deadline_at = ?, updated_at = ? WHERE job_id = ?",
		JobOpenForTriage, deadlineStr, nowStr, job.JobID)
	if err != nil {
		return nil, err
	}

	var candIDs []string
	for _, c := range cands {
		candIDs = append(candIDs, c.agent.AgentID)
		if err := s.enqueueInboxTx(ctx, conn, InboxItem{
			RecipientID: c.agent.AgentID,
			Lane:        LaneJobOffer,
			JobID:       job.JobID,
			EventType:   "JOB_OFFER",
			Relevance:   1.0,
			Summary:     fmt.Sprintf("Job offer %s (tags: %s)", job.JobID, strings.Join(job.IntentTags, ",")),
			Body:        job.Prompt,
			Critical:    true,
		}); err != nil {
			return nil, err
		}
		*wakeAgents = append(*wakeAgents, c.agent.AgentID)
		if c.agent.Status == StatusDormant && s.Cfg.WakeDormantForBids {
			_ = s.enqueueDormantWakeTx(ctx, conn, c.agent.AgentID, job.JobID, "JOB_OFFER")
		}
	}

	// Schedule durable sweeper bid-close job.
	var round int
	_ = conn.QueryRowContext(ctx, "SELECT triage_round FROM jobs WHERE job_id = ?", job.JobID).Scan(&round)
	_ = s.enqueueSweeperJobTx(ctx, conn, "CLOSE_BID_WINDOW",
		fmt.Sprintf("bid-close:%s:%d", job.JobID, round),
		map[string]any{"job_id": job.JobID, "triage_round": round}, deadlineStr)

	updated, _ := loadJobTx(ctx, conn, job.JobID)
	return &JobSubmitResult{
		Job:          *updated,
		RoutingPath:  "NEGOTIATION",
		CandidateIDs: candIDs,
	}, nil
}

// JobBid submits a single-round structured bid and closes the window early if all awake peers have bid.
func (s *Store) JobBid(ctx context.Context, bid JobBid) (*JobBidResult, error) {
	if bid.JobID == "" || bid.AgentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "job_id and agent_id are required")
	}
	switch bid.Stance {
	case StanceAccept, StanceAssist, StanceDefer, StanceDecline:
	default:
		return nil, NewProtoErr(400, "INVALID_STANCE", "stance must be ACCEPT, ASSIST, DEFER, or DECLINE")
	}
	bid.Confidence = Clamp(bid.Confidence, 0.0, 1.0)
	if bid.ProposedMode == "" {
		bid.ProposedMode = ProposedSolo
	}
	reqHash := payloadHash(bid)
	var res JobBidResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, bid.AgentID, bid.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		job, err := loadJobTx(ctx, conn, bid.JobID)
		if err != nil {
			return err
		}
		if job.Status != JobOpenForTriage {
			return NewProtoErr(409, "BID_WINDOW_CLOSED", fmt.Sprintf("job %s status is %s", job.JobID, job.Status))
		}
		now := s.Now()
		if job.BidDeadlineAt != "" && now.After(ParseTime(job.BidDeadlineAt)) {
			return NewProtoErr(409, "BID_WINDOW_CLOSED", "bid_deadline_at has passed")
		}

		var round int
		_ = conn.QueryRowContext(ctx, "SELECT triage_round FROM jobs WHERE job_id = ?", job.JobID).Scan(&round)

		_, err = conn.ExecContext(ctx,
			`INSERT INTO job_bids (
				job_id, triage_round, agent_id, request_id, stance, confidence,
				proposed_mode, needed_co_json, rationale, estimated_steps, defer_to, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(job_id, triage_round, agent_id) DO NOTHING`,
			bid.JobID, round, bid.AgentID, bid.RequestID, bid.Stance, bid.Confidence,
			bid.ProposedMode, string(mustJSON(bid.NeededCoSpecialities)), bid.Rationale, bid.EstimatedSteps, bid.DeferTo, FormatTime(now))
		if err != nil {
			return err
		}

		// Early-close check: have all eligible ONLINE (plus woken DORMANT) orchestrators bid?
		allResponded, err := s.allExpectedBiddersRespondedTx(ctx, conn, *job, round)
		if err != nil {
			return err
		}
		res = JobBidResult{Accepted: true}
		if allResponded {
			awarded, err := s.closeBidWindowTx(ctx, conn, job.JobID, &wakeAgents)
			if err != nil {
				return err
			}
			res.WindowClosed = true
			res.Job = &awarded.Job
		}
		return s.saveIdempotencyTx(ctx, conn, bid.AgentID, bid.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

func (s *Store) allExpectedBiddersRespondedTx(ctx context.Context, conn *sql.Conn, job JobEnvelope, round int) (bool, error) {
	excluded := loadExcludedSetTx(ctx, conn, job.JobID)
	orchs, err := listAgentsTx(ctx, conn, AgentListFilter{AgentTier: TierOrchestrator})
	if err != nil {
		return false, err
	}
	bidded := make(map[string]bool)
	rows, err := conn.QueryContext(ctx,
		"SELECT agent_id FROM job_bids WHERE job_id = ? AND triage_round = ?", job.JobID, round)
	if err != nil {
		return false, err
	}
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil {
			bidded[id] = true
		}
	}
	rows.Close()

	for _, a := range orchs {
		if excluded[a.AgentID] || checkEligibility(a, job) != "" {
			continue
		}
		if a.Status == StatusOnline || (a.Status == StatusDormant && s.Cfg.WakeDormantForBids) {
			if !bidded[a.AgentID] {
				return false, nil
			}
		}
	}
	return true, nil
}

// closeBidWindowTx implements SFP/0.3 §6.1 Step 3.2 (stance precedence, E_{a,j}, Human-Supremacy Guardrail, clamped Thompson).
func (s *Store) closeBidWindowTx(ctx context.Context, conn *sql.Conn, jobID string, wakeAgents *[]string) (*JobSubmitResult, error) {
	job, err := loadJobTx(ctx, conn, jobID)
	if err != nil {
		return nil, err
	}
	if job.Status != JobOpenForTriage {
		return &JobSubmitResult{Job: *job, RoutingPath: "ALREADY_CLOSED"}, nil
	}

	var round int
	_ = conn.QueryRowContext(ctx, "SELECT triage_round FROM jobs WHERE job_id = ?", jobID).Scan(&round)
	excluded := loadExcludedSetTx(ctx, conn, jobID)

	orchs, err := listAgentsTx(ctx, conn, AgentListFilter{AgentTier: TierOrchestrator})
	if err != nil {
		return nil, err
	}
	eligible := make(map[string]AgentProfile)
	for _, a := range orchs {
		if (a.Status == StatusOnline || a.Status == StatusDormant) && !excluded[a.AgentID] && checkEligibility(a, *job) == "" {
			eligible[a.AgentID] = a
		}
	}

	bids := make(map[string]JobBid)
	rows, err := conn.QueryContext(ctx,
		`SELECT agent_id, stance, confidence, proposed_mode, defer_to FROM job_bids WHERE job_id = ? AND triage_round = ?`,
		jobID, round)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var b JobBid
		if rows.Scan(&b.AgentID, &b.Stance, &b.Confidence, &b.ProposedMode, &b.DeferTo) == nil {
			bids[b.AgentID] = b
		}
	}
	rows.Close()

	// Peer endorsements E_{a,j}: fraction of other eligible peers setting DEFER.defer_to == a.
	endorseCounts := make(map[string]int)
	for _, b := range bids {
		if b.Stance == StanceDefer && b.DeferTo != "" {
			endorseCounts[b.DeferTo]++
		}
	}

	// Build Pool 1 (ACCEPT) and check if all awake responders bid DECLINE.
	var pool1 []AgentProfile
	var pool2 []AgentProfile
	awakeResponders := 0
	awakeDeclines := 0
	for id, a := range eligible {
		if b, ok := bids[id]; ok {
			awakeResponders++
			switch b.Stance {
			case StanceAccept:
				pool1 = append(pool1, a)
			case StanceAssist, StanceDefer:
				pool2 = append(pool2, a)
			case StanceDecline:
				awakeDeclines++
			}
		} else {
			// Non-responder: eligible for Pool 2 only if wakeable (and not all awake peers declined).
			if a.WakeMode != WakeModeManual || a.AgentID == job.OriginAgentID {
				pool2 = append(pool2, a)
			}
		}
	}

	var activePool []AgentProfile
	if len(pool1) > 0 {
		activePool = pool1
	} else if awakeResponders > 0 && awakeDeclines == awakeResponders {
		// All awake responders explicitly declined -> do NOT let a silent non-responder override!
		return s.markJobBlockedTx(ctx, conn, *job, "all responding orchestrators declined this job", wakeAgents)
	} else if len(pool2) > 0 {
		activePool = pool2
	} else {
		return s.markJobBlockedTx(ctx, conn, *job, "no accepting or fallback orchestrators available", wakeAgents)
	}

	// Exact Human-Supremacy Guardrail (§6.1 Step 3.2):
	// Disable Thompson sampling if ANY eligible human_defined specialist with R >= 0.85 is in Pool 1 (ACCEPT).
	disableThompson := false
	for _, a := range pool1 {
		if a.Role.Source == RoleHumanDefined && computeRoleMatch(a, *job) >= 0.85 {
			disableThompson = true
			break
		}
	}

	type negScored struct {
		agent AgentProfile
		score float64
	}
	var scored []negScored
	otherPeers := float64(maxInt(1, len(eligible)-1))

	for _, a := range activePool {
		r := computeRoleMatch(a, *job)
		qHat, err := s.computeMultiTagQHatTx(ctx, conn, a, job.IntentTags)
		if err != nil {
			return nil, err
		}
		qUsed := qHat
		if _, hasBid := bids[a.AgentID]; hasBid && !disableThompson {
			qSample, err := s.sampleMultiTagQTx(ctx, conn, a, job.IntentTags, qHat)
			if err != nil {
				return nil, err
			}
			qUsed = qSample
		}
		kappa, err := s.ComputeConfidenceCalibrationTx(ctx, conn, a.AgentID)
		if err != nil {
			return nil, err
		}
		conf := qHat
		if b, ok := bids[a.AgentID]; ok {
			conf = b.Confidence
		}
		load := Clamp(float64(a.Capacity.ActiveJobCount)/float64(maxInt(1, a.Capacity.MaxConcurrentJobs)), 0, 1)
		eScore := 0.0
		if len(eligible) > 1 {
			eScore = float64(endorseCounts[a.AgentID]) / otherPeers
		}
		sc := WeightRole*r + WeightSkill*qUsed + WeightConfidence*(kappa*conf) - WeightLoad*load + WeightEndorsement*eScore
		if a.AgentID == job.OriginAgentID {
			sc += WeightOrigin
		}
		if a.Status == StatusDormant {
			sc -= WeightDormant
		}
		scored = append(scored, negScored{agent: a, score: sc})
	}

	sort.Slice(scored, func(i, j int) bool {
		if scored[i].score != scored[j].score {
			return scored[i].score > scored[j].score
		}
		if scored[i].agent.AgentID == job.OriginAgentID {
			return true
		}
		if scored[j].agent.AgentID == job.OriginAgentID {
			return false
		}
		return scored[i].agent.AgentID < scored[j].agent.AgentID
	})

	return s.awardJobTx(ctx, conn, *job, scored[0].agent, "NEGOTIATION", wakeAgents)
}

func (s *Store) awardJobTx(ctx context.Context, conn *sql.Conn, job JobEnvelope, winner AgentProfile, path string, wakeAgents *[]string) (*JobSubmitResult, error) {
	now := s.Now()
	nowStr := FormatTime(now)
	leaseID := NewID("lease")
	newToken := job.FencingToken + 1

	// Solo-Origin inline CONFIRMED vs Cross-CLI PROVISIONAL (§6.1 Step 4).
	if winner.AgentID == job.OriginAgentID {
		leaseExp := FormatTime(now.Add(time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond))
		_, err := conn.ExecContext(ctx,
			`UPDATE jobs SET owner_agent_id = ?, lease_id = ?, fencing_token = ?,
			                 lease_expires_at = ?, claim_expires_at = '', status = ?, updated_at = ?
			 WHERE job_id = ?`,
			winner.AgentID, leaseID, newToken, leaseExp, JobConfirmed, nowStr, job.JobID)
		if err != nil {
			return nil, err
		}
		_, _ = conn.ExecContext(ctx, "UPDATE agents SET active_job_count = active_job_count + 1, last_activity = ? WHERE agent_id = ?", nowStr, winner.AgentID)
		_, _ = s.appendJobEventTx(ctx, conn, job.JobID, EventClaimed, winner.AgentID, map[string]any{"owner": winner.AgentID, "inline": true})
		updated, _ := loadJobTx(ctx, conn, job.JobID)
		return &JobSubmitResult{Job: *updated, RoutingPath: "SOLO_ORIGIN", AwardedTo: winner.AgentID}, nil
	}

	claimExp := FormatTime(now.Add(time.Duration(s.Cfg.ClaimTimeoutMs) * time.Millisecond))
	_, err := conn.ExecContext(ctx,
		`UPDATE jobs SET owner_agent_id = ?, lease_id = ?, fencing_token = ?,
		                 lease_expires_at = '', claim_expires_at = ?, status = ?, updated_at = ?
		 WHERE job_id = ?`,
		winner.AgentID, leaseID, newToken, claimExp, JobProvisional, nowStr, job.JobID)
	if err != nil {
		return nil, err
	}
	if err := s.enqueueInboxTx(ctx, conn, InboxItem{
		RecipientID: winner.AgentID,
		Lane:        LaneUrgent,
		JobID:       job.JobID,
		EventType:   "JOB_AWARDED",
		Relevance:   1.0,
		ActionHint:  ActionRespond,
		Reason:      fmt.Sprintf("PROVISIONAL lease granted (fencing_token=%d); confirm with job_update(CLAIMED) within %ds", newToken, s.Cfg.ClaimTimeoutMs/1000),
		Summary:     fmt.Sprintf("Awarded job %s (fencing_token=%d)", job.JobID, newToken),
		Body:        job.Prompt,
		Critical:    true,
	}); err != nil {
		return nil, err
	}
	*wakeAgents = append(*wakeAgents, winner.AgentID)

	if winner.Status == StatusDormant {
		_ = s.enqueueDormantWakeTx(ctx, conn, winner.AgentID, job.JobID, "JOB_AWARDED")
	}

	updated, _ := loadJobTx(ctx, conn, job.JobID)
	_ = s.relayOriginTx(ctx, conn, *updated, EventClaimed,
		fmt.Sprintf("Routed %s to %s (%s) — awaiting claim confirmation", job.JobID, winner.AgentID, winner.Role.Title),
		"", nil, "", wakeAgents)
	return &JobSubmitResult{Job: *updated, RoutingPath: path, AwardedTo: winner.AgentID}, nil
}

// JobUpdate implements CLAIMED confirmation, MILESTONE throttling, NEEDS_HUMAN_INPUT, and terminal transitions + DAG unblocking.
func (s *Store) JobUpdate(ctx context.Context, req JobUpdateRequest) (*JobUpdateResult, error) {
	if req.JobID == "" || req.EventType == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "job_id and event_type are required")
	}
	scopeKey := req.AgentID
	if scopeKey == "" {
		scopeKey = req.JobID
	}
	reqHash := payloadHash(req)

	var res JobUpdateResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		job, err := loadJobTx(ctx, conn, req.JobID)
		if err != nil {
			return err
		}
		now := s.Now()
		nowStr := FormatTime(now)

		// Validate fencing_token & lazy lease expiry.
		if req.FencingToken != job.FencingToken || job.FencingToken == 0 {
			return NewProtoErr(409, "FENCING_TOKEN_STALE",
				fmt.Sprintf("expected fencing_token=%d, got %d", job.FencingToken, req.FencingToken))
		}
		if req.AgentID != "" && job.OwnerAgentID != "" && req.AgentID != job.OwnerAgentID {
			return NewProtoErr(409, "FENCING_TOKEN_STALE", "caller is not the current lease owner")
		}

		if req.EventType == EventClaimed {
			if job.Status != JobProvisional {
				if job.Status == JobConfirmed {
					// Idempotent confirm if already confirmed with same fencing token.
					res = JobUpdateResult{Job: *job}
					return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
				}
				return NewProtoErr(409, "INVALID_STATE", fmt.Sprintf("cannot CLAIM job in status %s", job.Status))
			}
			if job.ClaimExpiresAt != "" && now.After(ParseTime(job.ClaimExpiresAt)) {
				return NewProtoErr(409, "FENCING_TOKEN_STALE", "PROVISIONAL claim_timeout expired")
			}
			leaseExp := FormatTime(now.Add(time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond))
			_, err = conn.ExecContext(ctx,
				`UPDATE jobs SET status = ?, lease_expires_at = ?, claim_expires_at = '', updated_at = ? WHERE job_id = ?`,
				JobConfirmed, leaseExp, nowStr, job.JobID)
			if err != nil {
				return err
			}
			_, _ = conn.ExecContext(ctx,
				"UPDATE agents SET active_job_count = active_job_count + 1, last_activity = ? WHERE agent_id = ?",
				nowStr, job.OwnerAgentID)
			jSeq, _ := s.appendJobEventTx(ctx, conn, job.JobID, EventClaimed, job.OwnerAgentID, map[string]any{"summary": req.Summary})
			updated, _ := loadJobTx(ctx, conn, job.JobID)
			_ = s.relayOriginTx(ctx, conn, *updated, EventClaimed,
				fmt.Sprintf("Job %s claimed by %s", job.JobID, job.OwnerAgentID), req.Summary, nil, "", &wakeAgents)
			res = JobUpdateResult{Job: *updated, JobSeq: jSeq}
			return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
		}

		// Non-CLAIMED updates require active CONFIRMED or READY_FOR_SYNTHESIS lease.
		if job.Status != JobConfirmed && job.Status != JobReadyForSynthesis {
			return NewProtoErr(409, "INVALID_STATE", fmt.Sprintf("job %s is in status %s", job.JobID, job.Status))
		}
		if job.LeaseExpiresAt != "" && now.After(ParseTime(job.LeaseExpiresAt)) {
			return NewProtoErr(409, "FENCING_TOKEN_STALE", "CONFIRMED lease has expired")
		}

		// Touch activity timestamp and clear stalled flag.
		_, _ = conn.ExecContext(ctx, "UPDATE agents SET last_activity = ? WHERE agent_id = ?", nowStr, job.OwnerAgentID)
		_, _ = conn.ExecContext(ctx, "UPDATE jobs SET stalled_notified = 0, updated_at = ? WHERE job_id = ?", nowStr, job.JobID)

		switch req.EventType {
		case EventMilestone:
			jSeq, _ := s.appendJobEventTx(ctx, conn, job.JobID, EventMilestone, job.OwnerAgentID, map[string]any{"summary": req.Summary, "body": req.Body})
			var lastMs string
			_ = conn.QueryRowContext(ctx, "SELECT last_milestone_at FROM jobs WHERE job_id = ?", job.JobID).Scan(&lastMs)
			throttled := false
			if !req.PhaseChanged && lastMs != "" && now.Sub(ParseTime(lastMs)) < time.Duration(DefaultMilestoneThrottleS)*time.Second {
				throttled = true
			} else {
				_, _ = conn.ExecContext(ctx, "UPDATE jobs SET last_milestone_at = ? WHERE job_id = ?", nowStr, job.JobID)
				if job.OwnerAgentID != job.OriginAgentID || job.ParentJobID != "" {
					_ = s.relayOriginTx(ctx, conn, *job, EventMilestone, req.Summary, req.Body, nil, "", &wakeAgents)
				}
			}
			updated, _ := loadJobTx(ctx, conn, job.JobID)
			res = JobUpdateResult{Job: *updated, JobSeq: jSeq, Throttled: throttled}

		case EventNeedsHumanInput:
			qID := NewID("q")
			_, err = conn.ExecContext(ctx,
				`INSERT INTO job_questions (question_id, job_id, asked_by, prompt, options_json, status, created_at)
				 VALUES (?, ?, ?, ?, ?, 'OPEN', ?)`,
				qID, job.JobID, job.OwnerAgentID, req.Summary, string(mustJSON(req.Options)), nowStr)
			if err != nil {
				return err
			}
			jSeq, _ := s.appendJobEventTx(ctx, conn, job.JobID, EventNeedsHumanInput, job.OwnerAgentID,
				map[string]any{"question_id": qID, "prompt": req.Summary, "options": req.Options})
			hint := fmt.Sprintf("[Job %s asks (%s): %s — reply with option number or '> <answer>']", job.JobID, qID, req.Summary)
			_ = s.relayOriginTx(ctx, conn, *job, EventNeedsHumanInput, hint, req.Body, req.Options, qID, &wakeAgents)
			updated, _ := loadJobTx(ctx, conn, job.JobID)
			res = JobUpdateResult{Job: *updated, JobSeq: jSeq, QuestionID: qID}

		case EventCompleted, EventFailed, EventAborted:
			newStatus := JobCompleted
			if req.EventType == EventFailed {
				newStatus = JobFailed
			} else if req.EventType == EventAborted {
				newStatus = JobAborted
			}
			mergeJSON := ""
			if req.MergeRef != nil {
				mergeJSON = string(mustJSON(req.MergeRef))
			}
			testsRes := req.TestsResult
			if testsRes == "" {
				testsRes = "none_run"
			}
			_, err = conn.ExecContext(ctx,
				`UPDATE jobs SET status = ?, result_summary = ?, artifact_refs_json = ?,
				                 merge_ref_json = ?, tests_result = ?, updated_at = ?
				 WHERE job_id = ?`,
				newStatus, req.Summary, string(mustJSON(req.ArtifactRefs)), mergeJSON, testsRes, nowStr, job.JobID)
			if err != nil {
				return err
			}
			_, _ = conn.ExecContext(ctx,
				"UPDATE agents SET active_job_count = MAX(0, active_job_count - 1) WHERE agent_id = ?",
				job.OwnerAgentID)
			// Dismiss any open questions on this job.
			_, _ = conn.ExecContext(ctx,
				"UPDATE job_questions SET status = 'DISMISSED', resolved_at = ? WHERE job_id = ? AND status = 'OPEN'",
				nowStr, job.JobID)

			jSeq, _ := s.appendJobEventTx(ctx, conn, job.JobID, req.EventType, job.OwnerAgentID,
				map[string]any{"summary": req.Summary, "artifacts": req.ArtifactRefs, "merge_ref": req.MergeRef})
			updated, _ := loadJobTx(ctx, conn, job.JobID)

			// Record empirical CoordinationEpisode (§6.3).
			if err := s.recordEpisodeTx(ctx, conn, *updated, testsRes, newStatus); err != nil {
				return err
			}
			// Relay terminal event to origin (skip only if solo-origin root job).
			if updated.OwnerAgentID != updated.OriginAgentID || updated.ParentJobID != "" {
				_ = s.relayOriginTx(ctx, conn, *updated, req.EventType, req.Summary, req.Body, nil, "", &wakeAgents)
			}

			// Propagate DAG dependencies (§5.1 #5).
			unblocked, err := s.propagateDependenciesTx(ctx, conn, *updated, &wakeAgents)
			if err != nil {
				return err
			}
			// Check parent synthesis readiness.
			if updated.ParentJobID != "" {
				_ = s.checkParentSynthesisTx(ctx, conn, updated.ParentJobID, &wakeAgents)
			}
			res = JobUpdateResult{Job: *updated, JobSeq: jSeq, UnblockedIDs: unblocked}

		default:
			return NewProtoErr(400, "INVALID_EVENT_TYPE", req.EventType)
		}

		return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// JobAnswerQuestion atomically resolves an OPEN NEEDS_HUMAN_INPUT question and wakes asked_by.
func (s *Store) JobAnswerQuestion(ctx context.Context, req JobAnswerQuestionRequest) (*JobAnswerQuestionResult, error) {
	if req.QuestionID == "" || strings.TrimSpace(req.Answer) == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "question_id and answer are required")
	}
	scopeKey := req.SessionID
	if scopeKey == "" {
		scopeKey = req.QuestionID
	}
	reqHash := payloadHash(req)
	var res JobAnswerQuestionResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		var jobID, askedBy, qStatus, optsJSON string
		err := conn.QueryRowContext(ctx,
			"SELECT job_id, asked_by, status, options_json FROM job_questions WHERE question_id = ?", req.QuestionID).
			Scan(&jobID, &askedBy, &qStatus, &optsJSON)
		if errors.Is(err, sql.ErrNoRows) {
			return NewProtoErr(404, "QUESTION_NOT_FOUND", req.QuestionID)
		}
		if err != nil {
			return err
		}
		if qStatus != "OPEN" {
			return NewProtoErr(409, "QUESTION_ALREADY_RESOLVED", fmt.Sprintf("question %s is %s", req.QuestionID, qStatus))
		}

		answerText := req.Answer
		if req.AutoCapture {
			var opts []string
			_ = json.Unmarshal([]byte(optsJSON), &opts)
			matchedAns, ok := MatchPendingQuestionReply(req.Answer, opts)
			if !ok {
				// Unrelated free text: leave question OPEN and return Resolved=false (§10).
				res = JobAnswerQuestionResult{QuestionID: req.QuestionID, JobID: jobID, AskedBy: askedBy, Resolved: false}
				return nil
			}
			answerText = matchedAns
		}

		nowStr := FormatTime(s.Now())
		_, err = conn.ExecContext(ctx,
			"UPDATE job_questions SET status = 'RESOLVED', answer = ?, answered_by_session = ?, resolved_at = ? WHERE question_id = ?",
			answerText, req.SessionID, nowStr, req.QuestionID)
		if err != nil {
			return err
		}

		job, err := loadJobTx(ctx, conn, jobID)
		if err == nil && job.Status == JobAwaitingRecoveryConfirm && askedBy == "sweeper" {
			// P2: Exact whole-string match against 1/2/3 or canonical option labels (never substring-match free text!).
			ans := strings.ToLower(strings.TrimSpace(answerText))
			switch ans {
			case "1", "reassign", "reassign job", "1: reassign job":
				// P3: Clear owner_agent_id & lease fields on reassign (matching worktree path) so excluded owner is no longer listed as owner.
				addExcludedTx(ctx, conn, jobID, job.OwnerAgentID)
				_, _ = conn.ExecContext(ctx,
					`UPDATE jobs SET status = ?, owner_agent_id = '', lease_id = '', lease_expires_at = '',
					                 triage_round = triage_round + 1, updated_at = ?
					 WHERE job_id = ?`,
					JobOpenForTriage, nowStr, jobID)
				_, _ = s.triageJobTx(ctx, conn, jobID, "", &wakeAgents)
			case "2", "abort", "abort job", "2: abort job":
				_, _ = conn.ExecContext(ctx, "UPDATE jobs SET status = ?, updated_at = ? WHERE job_id = ?",
					JobAborted, nowStr, jobID)
				updated, _ := loadJobTx(ctx, conn, jobID)
				_ = s.recordEpisodeTx(ctx, conn, *updated, "none_run", JobAborted)
				_ = s.relayOriginTx(ctx, conn, *updated, EventAborted, "Job aborted by human after owner crash", "", nil, "", &wakeAgents)
			case "3", "continue", "owner is back, continue", "3: owner is back, continue":
				leaseExpStr := FormatTime(s.Now().Add(time.Duration(s.Cfg.LeaseTTLMs) * time.Millisecond))
				_, _ = conn.ExecContext(ctx,
					"UPDATE jobs SET status = ?, lease_expires_at = ?, updated_at = ? WHERE job_id = ?",
					JobConfirmed, leaseExpStr, nowStr, jobID)
				_, _ = conn.ExecContext(ctx,
					"UPDATE agents SET active_job_count = active_job_count + 1 WHERE agent_id = ?",
					job.OwnerAgentID)
				if job.OwnerAgentID != "" {
					_ = s.enqueueInboxTx(ctx, conn, InboxItem{
						RecipientID: job.OwnerAgentID,
						Lane:        LaneUrgent,
						JobID:       jobID,
						QuestionID:  req.QuestionID,
						EventType:   "QUESTION_ANSWERED",
						Relevance:   1.0,
						ActionHint:  ActionUnblock,
						Reason:      "Human confirmed owner continuation after crash",
						Summary:     fmt.Sprintf("Continue job %s (human confirmed option 3)", jobID),
						Body:        answerText,
						Critical:    true,
					})
					wakeAgents = append(wakeAgents, job.OwnerAgentID)
				}
			default:
				// B2/P2: Never silently abort or accept ambiguous free text; roll back and keep question OPEN.
				return NewProtoErr(400, "INVALID_RECOVERY_ANSWER",
					fmt.Sprintf("unrecognized recovery answer %q; reply '1' (reassign), '2' (abort), or '3' (continue)", answerText))
			}
		} else if askedBy != "" && askedBy != "sweeper" {
			// Wake waiting worker with URGENT unblock answer.
			_ = s.enqueueInboxTx(ctx, conn, InboxItem{
				RecipientID: askedBy,
				Lane:        LaneUrgent,
				JobID:       jobID,
				QuestionID:  req.QuestionID,
				EventType:   "QUESTION_ANSWERED",
				Relevance:   1.0,
				ActionHint:  ActionUnblock,
				Reason:      fmt.Sprintf("Human answered question %s", req.QuestionID),
				Summary:     fmt.Sprintf("Answer to %s: %s", req.QuestionID, answerText),
				Body:        answerText,
				Critical:    true,
			})
			wakeAgents = append(wakeAgents, askedBy)
		}

		// Dismiss mirror notifications.
		if job != nil && job.OriginAgentID != "" {
			_ = s.enqueueInboxTx(ctx, conn, InboxItem{
				RecipientID: job.OriginAgentID,
				Lane:        LaneOriginRelay,
				JobID:       jobID,
				QuestionID:  req.QuestionID,
				EventType:   "QUESTION_DISMISSED",
				Summary:     fmt.Sprintf("Question %s resolved", req.QuestionID),
			})
		}

		res = JobAnswerQuestionResult{QuestionID: req.QuestionID, JobID: jobID, AskedBy: askedBy, Resolved: true}
		return s.saveIdempotencyTx(ctx, conn, scopeKey, req.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// JobHandoff gracefully transfers an active job to a better-suited peer.
func (s *Store) JobHandoff(ctx context.Context, req JobHandoffRequest) (*JobSubmitResult, error) {
	if req.JobID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "job_id is required")
	}
	reqHash := payloadHash(req)
	var res JobSubmitResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, req.AgentID, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		job, err := loadJobTx(ctx, conn, req.JobID)
		if err != nil {
			return err
		}
		if req.FencingToken != job.FencingToken {
			return NewProtoErr(409, "FENCING_TOKEN_STALE", "fencing_token mismatch")
		}
		nowStr := FormatTime(s.Now())
		if job.Status == JobConfirmed {
			_, _ = conn.ExecContext(ctx,
				"UPDATE agents SET active_job_count = MAX(0, active_job_count - 1) WHERE agent_id = ?", job.OwnerAgentID)
		}
		addExcludedTx(ctx, conn, job.JobID, job.OwnerAgentID)
		mergedRefs := append([]string{}, job.ArtifactRefs...)
		mergedRefs = append(mergedRefs, req.ArtifactRefs...)
		_, err = conn.ExecContext(ctx,
			`UPDATE jobs SET status = ?, owner_agent_id = '', lease_id = '', lease_expires_at = '', claim_expires_at = '',
			                 handoff_count = handoff_count + 1, triage_round = triage_round + 1,
			                 artifact_refs_json = ?, updated_at = ?
			 WHERE job_id = ?`,
			JobOpenForTriage, string(mustJSON(mergedRefs)), nowStr, job.JobID)
		if err != nil {
			return err
		}
		_, _ = s.appendJobEventTx(ctx, conn, job.JobID, EventReassigned, req.AgentID,
			map[string]any{"reason": req.Reason, "suggested_target": req.SuggestedTarget})
		_ = s.relayOriginTx(ctx, conn, *job, EventReassigned,
			fmt.Sprintf("Job %s handed off by %s: %s", job.JobID, job.OwnerAgentID, req.Reason), "", nil, "", &wakeAgents)

		tr, err := s.triageJobTx(ctx, conn, job.JobID, req.SuggestedTarget, &wakeAgents)
		if err != nil {
			return err
		}
		res = *tr
		return s.saveIdempotencyTx(ctx, conn, req.AgentID, req.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// JobAttach atomically transfers ORIGIN_RELAY for job_id and all active descendant children.
func (s *Store) JobAttach(ctx context.Context, req JobAttachRequest) (*JobEnvelope, error) {
	if req.JobID == "" || req.NewOriginProfile == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "job_id and new_origin_profile are required")
	}
	reqHash := payloadHash(req)
	var updated JobEnvelope
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, req.NewOriginAgentID, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &updated)
		}
		if _, err := loadJobTx(ctx, conn, req.JobID); err != nil {
			return err
		}
		nowStr := FormatTime(s.Now())
		// Cascade to job_id and all active descendants via recursive CTE.
		_, err := conn.ExecContext(ctx,
			`WITH RECURSIVE tree(id) AS (
				SELECT job_id FROM jobs WHERE job_id = ?
				UNION ALL
				SELECT j.job_id FROM jobs j JOIN tree t ON j.parent_job_id = t.id
			)
			UPDATE jobs
			SET origin_profile = ?, origin_session_id = ?, origin_agent_id = ?, updated_at = ?
			WHERE job_id IN (SELECT id FROM tree) AND status NOT IN (?, ?, ?)`,
			req.JobID, req.NewOriginProfile, req.NewOriginSessionID, req.NewOriginAgentID, nowStr,
			JobCompleted, JobFailed, JobAborted)
		if err != nil {
			return err
		}
		if req.NewOriginAgentID != "" {
			_, _ = s.loadAndRebindOriginRelaysTx(ctx, conn, req.NewOriginProfile, req.NewOriginAgentID)
		}
		j, err := loadJobTx(ctx, conn, req.JobID)
		if err != nil {
			return err
		}
		updated = *j
		return s.saveIdempotencyTx(ctx, conn, req.NewOriginAgentID, req.RequestID, reqHash, updated)
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// JobRate overrides the job episode's outcome_score and refreshes emergent role posteriors.
func (s *Store) JobRate(ctx context.Context, req JobRateRequest) error {
	if req.JobID == "" {
		return NewProtoErr(400, "INVALID_ARGUMENT", "job_id is required")
	}
	score := Clamp(req.Score, 0.0, 1.0)
	reqHash := payloadHash(req)

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, ok, err := s.checkIdempotencyTx(ctx, conn, "rate:"+req.JobID, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return nil
		}
		r, err := conn.ExecContext(ctx,
			"UPDATE coordination_episodes SET override_score = ?, note = ? WHERE job_id = ?",
			score, req.Note, req.JobID)
		if err != nil {
			return err
		}
		n, _ := r.RowsAffected()
		if n == 0 {
			return NewProtoErr(404, "EPISODE_NOT_FOUND", fmt.Sprintf("no completed episode for job %s", req.JobID))
		}
		var agentID string
		if err := conn.QueryRowContext(ctx, "SELECT agent_id FROM coordination_episodes WHERE job_id = ? LIMIT 1", req.JobID).Scan(&agentID); err == nil {
			if agent, err := loadAgentTx(ctx, conn, agentID); err == nil {
				_ = s.refreshEmergentRoleTx(ctx, conn, agent)
			}
		}
		return s.saveIdempotencyTx(ctx, conn, "rate:"+req.JobID, req.RequestID, reqHash, map[string]any{"ok": true})
	})
}

// JobVerifyMerge enforces SFP/0.3 §8.3 merge-time fencing check (0 merges from stale/fenced-out owners).
func (s *Store) JobVerifyMerge(ctx context.Context, jobID string, fencingToken int64, headSHA string) (*JobVerifyMergeResult, error) {
	if jobID == "" || headSHA == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "job_id and head_sha are required")
	}
	var out JobVerifyMergeResult
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		job, err := loadJobTx(ctx, conn, jobID)
		if err != nil {
			return err
		}
		if job.FencingToken != fencingToken || fencingToken == 0 {
			return NewProtoErr(409, "STALE_MERGE_REJECTED",
				fmt.Sprintf("branch fencing_token=%d does not match current job fencing_token=%d", fencingToken, job.FencingToken))
		}
		if job.MergeRef == nil || job.MergeRef.HeadSHA != headSHA {
			return NewProtoErr(409, "STALE_MERGE_REJECTED", "head_sha does not match recorded job merge_ref")
		}
		out = JobVerifyMergeResult{
			Verified:     true,
			JobID:        job.JobID,
			FencingToken: job.FencingToken,
			Branch:       job.MergeRef.Branch,
			HeadSHA:      job.MergeRef.HeadSHA,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// --- Internal helpers ---

func (s *Store) propagateDependenciesTx(ctx context.Context, conn *sql.Conn, completed JobEnvelope, wakeAgents *[]string) ([]string, error) {
	rows, err := conn.QueryContext(ctx,
		"SELECT job_id, depends_on_json, context_refs_json, prompt FROM jobs WHERE root_job_id = ? AND status = ?",
		completed.RootJobID, JobWaitingOnDeps)
	if err != nil {
		return nil, err
	}
	type waitingRow struct {
		id, depsJSON, refsJSON, prompt string
	}
	var waiting []waitingRow
	for rows.Next() {
		var w waitingRow
		if rows.Scan(&w.id, &w.depsJSON, &w.refsJSON, &w.prompt) == nil {
			waiting = append(waiting, w)
		}
	}
	rows.Close()

	var unblocked []string
	nowStr := FormatTime(s.Now())

	// Transitive UPSTREAM_FAILED propagation across A -> B -> C (E2E-3b / §5.1).
	if completed.Status == JobFailed || completed.Status == JobAborted {
		failedQueue := []string{completed.JobID}
		blockedSet := map[string]bool{completed.JobID: true}
		var blockedIDs []string

		for len(failedQueue) > 0 {
			curFailed := failedQueue[0]
			failedQueue = failedQueue[1:]
			for _, w := range waiting {
				if blockedSet[w.id] {
					continue
				}
				var deps []string
				_ = json.Unmarshal([]byte(w.depsJSON), &deps)
				if !containsString(deps, curFailed) {
					continue
				}
				blockedSet[w.id] = true
				blockedIDs = append(blockedIDs, w.id)
				failedQueue = append(failedQueue, w.id)

				reason := fmt.Sprintf("UPSTREAM_FAILED: upstream dependency %s %s", curFailed, completed.Status)
				_, _ = conn.ExecContext(ctx,
					"UPDATE jobs SET status = ?, result_summary = ?, updated_at = ? WHERE job_id = ?",
					JobBlocked, reason, nowStr, w.id)
				child, _ := loadJobTx(ctx, conn, w.id)
				if child != nil {
					_ = s.relayOriginTx(ctx, conn, *child, EventBlocked, reason, "", nil, "", wakeAgents)
				}
			}
		}
		// Wake parent owner via URGENT when upstream failure blocks downstream child jobs.
		if len(blockedIDs) > 0 && completed.ParentJobID != "" {
			if parent, err := loadJobTx(ctx, conn, completed.ParentJobID); err == nil && parent.OwnerAgentID != "" {
				_ = s.enqueueInboxTx(ctx, conn, InboxItem{
					RecipientID: parent.OwnerAgentID,
					Lane:        LaneUrgent,
					JobID:       parent.JobID,
					EventType:   "UPSTREAM_FAILED",
					Relevance:   1.0,
					ActionHint:  ActionRespond,
					Reason:      fmt.Sprintf("Upstream child %s %s; blocked downstream: %s", completed.JobID, completed.Status, strings.Join(blockedIDs, ", ")),
					Summary:     fmt.Sprintf("UPSTREAM_FAILED on %s: blocked [%s]", completed.JobID, strings.Join(blockedIDs, ", ")),
					Critical:    true,
				})
				*wakeAgents = append(*wakeAgents, parent.OwnerAgentID)
			}
		}
		return nil, nil
	}

	for _, w := range waiting {
		var deps []string
		_ = json.Unmarshal([]byte(w.depsJSON), &deps)
		if !containsString(deps, completed.JobID) {
			continue
		}

		// Check whether ALL dependencies are now COMPLETED and inherit artifact_refs + completion summaries (§5.1).
		allDone := true
		var inheritedRefs []string
		var upstreamSummaries []string
		_ = json.Unmarshal([]byte(w.refsJSON), &inheritedRefs)
		for _, d := range deps {
			depJob, err := loadJobTx(ctx, conn, d)
			if err != nil || depJob.Status != JobCompleted {
				allDone = false
				break
			}
			inheritedRefs = append(inheritedRefs, depJob.ArtifactRefs...)
			if strings.TrimSpace(depJob.ResultSummary) != "" {
				upstreamSummaries = append(upstreamSummaries, fmt.Sprintf("[Upstream %s]: %s", depJob.JobID, depJob.ResultSummary))
			}
		}
		if allDone {
			newPrompt := w.prompt
			if len(upstreamSummaries) > 0 {
				newPrompt = newPrompt + "\n" + strings.Join(upstreamSummaries, "\n")
			}
			_, _ = conn.ExecContext(ctx,
				"UPDATE jobs SET status = ?, context_refs_json = ?, prompt = ?, updated_at = ? WHERE job_id = ?",
				JobOpenForTriage, string(mustJSON(normalizeStringSlice(inheritedRefs))), newPrompt, nowStr, w.id)
			_, _ = s.triageJobTx(ctx, conn, w.id, "", wakeAgents)
			unblocked = append(unblocked, w.id)
		}
	}
	return unblocked, nil
}

func (s *Store) checkParentSynthesisTx(ctx context.Context, conn *sql.Conn, parentJobID string, wakeAgents *[]string) error {
	var remaining int
	err := conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM jobs WHERE parent_job_id = ? AND status NOT IN (?, ?, ?)",
		parentJobID, JobCompleted, JobFailed, JobAborted).Scan(&remaining)
	if err != nil || remaining > 0 {
		return err
	}
	parent, err := loadJobTx(ctx, conn, parentJobID)
	if err != nil || IsTerminalJobStatus(parent.Status) {
		return err
	}
	_, err = conn.ExecContext(ctx, "UPDATE jobs SET status = ?, updated_at = ? WHERE job_id = ?",
		JobReadyForSynthesis, FormatTime(s.Now()), parentJobID)
	if err != nil {
		return err
	}
	if parent.OwnerAgentID != "" {
		_ = s.enqueueInboxTx(ctx, conn, InboxItem{
			RecipientID: parent.OwnerAgentID,
			Lane:        LaneUrgent,
			JobID:       parentJobID,
			EventType:   "READY_FOR_SYNTHESIS",
			Relevance:   1.0,
			ActionHint:  ActionRespond,
			Reason:      "All child jobs reached terminal state; verify merges and finalize parent job",
			Summary:     fmt.Sprintf("Parent job %s is READY_FOR_SYNTHESIS", parentJobID),
			Critical:    true,
		})
		*wakeAgents = append(*wakeAgents, parent.OwnerAgentID)
	}
	return nil
}

func (s *Store) markJobBlockedTx(ctx context.Context, conn *sql.Conn, job JobEnvelope, reason string, wakeAgents *[]string) (*JobSubmitResult, error) {
	_, err := conn.ExecContext(ctx, "UPDATE jobs SET status = ?, result_summary = ?, updated_at = ? WHERE job_id = ?",
		JobBlocked, reason, FormatTime(s.Now()), job.JobID)
	if err != nil {
		return nil, err
	}
	updated, _ := loadJobTx(ctx, conn, job.JobID)
	_ = s.relayOriginTx(ctx, conn, *updated, EventBlocked, reason, "", nil, "", wakeAgents)
	return &JobSubmitResult{Job: *updated, RoutingPath: "BLOCKED", BlockedReason: reason}, nil
}

func (s *Store) appendJobEventTx(ctx context.Context, conn *sql.Conn, jobID, eventType, actorID string, payload any) (int64, error) {
	jSeq, err := nextJobSeqTx(ctx, conn, jobID)
	if err != nil {
		return 0, err
	}
	_, err = conn.ExecContext(ctx,
		"INSERT INTO job_events (job_id, job_seq, event_type, actor_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?)",
		jobID, jSeq, eventType, actorID, string(mustJSON(payload)), FormatTime(s.Now()))
	return jSeq, err
}

func (s *Store) relayOriginTx(ctx context.Context, conn *sql.Conn, job JobEnvelope, eventType, summary, body string, options []string, questionID string, wakeAgents *[]string) error {
	recip := job.OriginAgentID
	if recip == "" {
		return nil
	}
	jSeq, _ := nextJobSeqTx(ctx, conn, job.JobID)
	if err := s.enqueueInboxTx(ctx, conn, InboxItem{
		RecipientID: recip,
		Lane:        LaneOriginRelay,
		JobID:       job.JobID,
		JobSeq:      jSeq,
		QuestionID:  questionID,
		EventType:   eventType,
		Relevance:   1.0,
		Summary:     summary,
		Body:        body,
		Options:     options,
		Critical:    true,
	}); err != nil {
		return err
	}
	*wakeAgents = append(*wakeAgents, recip)
	return nil
}

func checkEligibility(a AgentProfile, job JobEnvelope) string {
	if TrustRank(a.TrustTier) < TrustRank(job.MinTrustTier) {
		return "trust_tier too low"
	}
	caps := make(map[string]bool)
	for _, c := range a.Model.Capabilities {
		caps[strings.ToLower(c)] = true
	}
	for _, req := range job.RequiredCapabilities {
		if !caps[strings.ToLower(req)] {
			return fmt.Sprintf("missing capability %q", req)
		}
	}
	excl := make(map[string]bool)
	for _, e := range a.Role.Exclusions {
		excl[strings.ToLower(e)] = true
	}
	for _, t := range job.IntentTags {
		if excl[strings.ToLower(t)] {
			return fmt.Sprintf("excluded tag %q", t)
		}
	}
	return ""
}

// computeRoleMatch implements SFP/0.3 §6.1:
// human_defined = O, emergent = max(0.45, 0.75*O), undefined = 0.45; empty T_j -> O = 0.45.
func computeRoleMatch(a AgentProfile, job JobEnvelope) float64 {
	if a.Role.Source == RoleUndefined {
		return 0.45
	}
	if len(job.IntentTags) == 0 {
		return 0.45
	}
	agentTags := make(map[string]bool)
	for _, t := range a.Role.Tags {
		agentTags[strings.ToLower(t)] = true
	}
	hits := 0
	for _, t := range job.IntentTags {
		if agentTags[strings.ToLower(t)] {
			hits++
		}
	}
	overlap := float64(hits) / float64(len(job.IntentTags))
	if a.Role.Source == RoleEmergent {
		if v := 0.75 * overlap; v > 0.45 {
			return v
		}
		return 0.45
	}
	return overlap
}

func (s *Store) computeMultiTagQHatTx(ctx context.Context, conn *sql.Conn, a AgentProfile, tags []string) (float64, error) {
	if len(tags) == 0 {
		return 0.50, nil
	}
	posteriors, err := s.ComputeTagPosteriorsTx(ctx, conn, a.AgentID, a.Model.Name)
	if err != nil {
		return 0.50, err
	}
	sum := 0.0
	for _, t := range tags {
		if p, ok := posteriors[strings.ToLower(t)]; ok {
			sum += p.QHat
		} else {
			sum += 0.50
		}
	}
	return sum / float64(len(tags)), nil
}

func (s *Store) sampleMultiTagQTx(ctx context.Context, conn *sql.Conn, a AgentProfile, tags []string, qHat float64) (float64, error) {
	if len(tags) == 0 {
		return Clamp(s.SampleBeta(2.0, 2.0), qHat-0.15, qHat+0.20), nil
	}
	posteriors, err := s.ComputeTagPosteriorsTx(ctx, conn, a.AgentID, a.Model.Name)
	if err != nil {
		return qHat, err
	}
	sum := 0.0
	for _, t := range tags {
		if p, ok := posteriors[strings.ToLower(t)]; ok {
			sum += s.SampleBeta(p.Alpha, p.Beta)
		} else {
			sum += s.SampleBeta(2.0, 2.0)
		}
	}
	avg := sum / float64(len(tags))
	return Clamp(avg, Clamp(qHat-0.15, 0, 1), Clamp(qHat+0.20, 0, 1)), nil
}

func loadJobTx(ctx context.Context, conn *sql.Conn, jobID string) (*JobEnvelope, error) {
	var (
		j                                                                JobEnvelope
		tagsJSON, capsJSON, depsJSON, ctxJSON, artJSON, mergeJSON        string
	)
	err := conn.QueryRowContext(ctx,
		`SELECT job_id, parent_job_id, root_job_id, origin_profile, origin_session_id, origin_agent_id,
		        owner_agent_id, lease_id, fencing_token, lease_expires_at, claim_expires_at, bid_deadline_at,
		        prompt, intent_tags_json, required_capabilities_json, min_trust_tier,
		        depends_on_json, context_refs_json, explicit_target, complexity_hint,
		        workspace_mode, status, result_summary, artifact_refs_json, merge_ref_json,
		        created_at, updated_at
		 FROM jobs WHERE job_id = ?`, jobID).Scan(
		&j.JobID, &j.ParentJobID, &j.RootJobID, &j.OriginProfile, &j.OriginSessionID, &j.OriginAgentID,
		&j.OwnerAgentID, &j.LeaseID, &j.FencingToken, &j.LeaseExpiresAt, &j.ClaimExpiresAt, &j.BidDeadlineAt,
		&j.Prompt, &tagsJSON, &capsJSON, &j.MinTrustTier,
		&depsJSON, &ctxJSON, &j.ExplicitTarget, &j.ComplexityHint,
		&j.WorkspaceMode, &j.Status, &j.ResultSummary, &artJSON, &mergeJSON,
		&j.CreatedAt, &j.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, NewProtoErr(404, "JOB_NOT_FOUND", jobID)
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(tagsJSON), &j.IntentTags)
	_ = json.Unmarshal([]byte(capsJSON), &j.RequiredCapabilities)
	_ = json.Unmarshal([]byte(depsJSON), &j.DependsOnJobIDs)
	_ = json.Unmarshal([]byte(ctxJSON), &j.ContextRefs)
	_ = json.Unmarshal([]byte(artJSON), &j.ArtifactRefs)
	if mergeJSON != "" {
		var mr MergeRef
		if json.Unmarshal([]byte(mergeJSON), &mr) == nil && mr.HeadSHA != "" {
			j.MergeRef = &mr
		}
	}
	return &j, nil
}

func (s *Store) GetJob(ctx context.Context, jobID string) (*JobEnvelope, error) {
	var out *JobEnvelope
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var err error
		out, err = loadJobTx(ctx, conn, jobID)
		return err
	})
	return out, err
}

func hasCycleTx(ctx context.Context, conn *sql.Conn, startDepID, targetJobID string) bool {
	visited := make(map[string]bool)
	queue := []string{startDepID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur == targetJobID {
			return true
		}
		if visited[cur] {
			continue
		}
		visited[cur] = true
		var depsJSON string
		if conn.QueryRowContext(ctx, "SELECT depends_on_json FROM jobs WHERE job_id = ?", cur).Scan(&depsJSON) == nil {
			var deps []string
			_ = json.Unmarshal([]byte(depsJSON), &deps)
			queue = append(queue, deps...)
		}
	}
	return false
}

func loadExcludedSetTx(ctx context.Context, conn *sql.Conn, jobID string) map[string]bool {
	set := make(map[string]bool)
	var raw string
	if conn.QueryRowContext(ctx, "SELECT excluded_agents_json FROM jobs WHERE job_id = ?", jobID).Scan(&raw) == nil {
		var list []string
		_ = json.Unmarshal([]byte(raw), &list)
		for _, id := range list {
			set[id] = true
		}
	}
	return set
}

func addExcludedTx(ctx context.Context, conn *sql.Conn, jobID, agentID string) {
	if agentID == "" {
		return
	}
	set := loadExcludedSetTx(ctx, conn, jobID)
	set[agentID] = true
	var list []string
	for id := range set {
		list = append(list, id)
	}
	_, _ = conn.ExecContext(ctx, "UPDATE jobs SET excluded_agents_json = ? WHERE job_id = ?", string(mustJSON(list)), jobID)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
