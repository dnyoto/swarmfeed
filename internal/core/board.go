package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"strings"
	"time"
)

type BoardPostRequest struct {
	RequestID    string   `json:"request_id"`
	PostID       string   `json:"post_id,omitempty"`
	ThreadID     string   `json:"thread_id,omitempty"`
	ParentPostID string   `json:"parent_post_id,omitempty"`
	JobID        string   `json:"job_id,omitempty"`
	RootJobID    string   `json:"root_job_id,omitempty"`
	AuthorID     string   `json:"author_id"`
	Kind         string   `json:"kind"`
	Pinned       bool     `json:"pinned,omitempty"`
	Summary      string   `json:"summary"`
	Body         string   `json:"body"`
	Tags         []string `json:"tags,omitempty"`
	ScopeFiles   []string `json:"scope_files,omitempty"`
	ScopeSymbols []string `json:"scope_symbols,omitempty"`
	Mentions     []string `json:"mentions,omitempty"`
	ArtifactRefs []string `json:"artifact_refs,omitempty"`
	UrgencyHint  string   `json:"urgency_hint,omitempty"`
	BlastRadius  string   `json:"blast_radius,omitempty"`
}

type BoardPostResult struct {
	Post             BoardPost `json:"post"`
	UrgentRecipients []string  `json:"urgent_recipients,omitempty"`
	Stage1Queued     bool      `json:"stage1_queued"`
	InlineTier2Count int       `json:"inline_tier2_count,omitempty"`
}

type BoardEditRequest struct {
	RequestID    string   `json:"request_id"`
	PostID       string   `json:"post_id"`
	AuthorID     string   `json:"author_id"`
	Summary      *string  `json:"summary,omitempty"`
	Body         *string  `json:"body,omitempty"`
	Kind         *string  `json:"kind,omitempty"`
	Pinned       *bool    `json:"pinned,omitempty"`
	Tags         []string `json:"tags,omitempty"`
	ScopeFiles   []string `json:"scope_files,omitempty"`
	ScopeSymbols []string `json:"scope_symbols,omitempty"`
	Mentions     []string `json:"mentions,omitempty"`
	Material     bool     `json:"material,omitempty"`
}

// filterGlobalBypassRecipients implements F1: when post.RootJobID is non-empty, scope the global bypass strictly
// to ONLINE candidates working on that root_job_id; only fan out workspace-wide when post.RootJobID == "".
func filterGlobalBypassRecipients(post BoardPost, candidates []AgentProfile) []AgentProfile {
	if post.RootJobID == "" {
		return candidates
	}
	var out []AgentProfile
	for _, a := range candidates {
		if agentOnJob(a, "", post.RootJobID) {
			out = append(out, a)
		}
	}
	return out
}

// tryClaimHighBlastQuotaTx enforces the 3 posts/min/author cap shared across Stage-1 URGENT escalations
// and blast_radius==global structural broadcasts (returning false if author is over quota).
func (s *Store) tryClaimHighBlastQuotaTx(ctx context.Context, conn *sql.Conn, authorID, postID string, now time.Time) (bool, error) {
	nowStr := FormatTime(now)
	cutoff := FormatTime(now.Add(-1 * time.Minute))
	if _, err := conn.ExecContext(ctx, "DELETE FROM urgent_escalations WHERE created_at < ?", cutoff); err != nil {
		return false, err
	}
	var already int
	if err := conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM urgent_escalations WHERE author_id = ? AND post_id = ?",
		authorID, postID).Scan(&already); err != nil {
		return false, err
	}
	if already > 0 {
		return true, nil
	}
	var authorCount int
	if err := conn.QueryRowContext(ctx,
		"SELECT COUNT(DISTINCT post_id) FROM urgent_escalations WHERE author_id = ?",
		authorID).Scan(&authorCount); err != nil {
		return false, err
	}
	if authorCount >= DefaultMaxUrgentEscPerMin {
		return false, nil
	}
	if _, err := conn.ExecContext(ctx,
		"INSERT INTO urgent_escalations (author_id, post_id, created_at) VALUES (?, ?, ?)",
		authorID, postID, nowStr); err != nil {
		return false, err
	}
	return true, nil
}

// BoardPost publishes a versioned structured post, runs inline Stage 0, and queues Stage 1 when needed.
func (s *Store) BoardPost(ctx context.Context, req BoardPostRequest) (*BoardPostResult, error) {
	if req.AuthorID == "" || strings.TrimSpace(req.Summary) == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "author_id and summary are required")
	}
	if req.Kind == "" {
		req.Kind = KindStatus
	}
	if req.UrgencyHint == "" {
		req.UrgencyHint = "NORMAL"
	}
	req.Tags = normalizeStringSlice(req.Tags)
	req.ScopeFiles = normalizeRepoPaths(req.ScopeFiles, 64)

	reqHash := payloadHash(req)
	var res BoardPostResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, req.AuthorID, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		now := s.Now()
		nowStr := FormatTime(now)
		if err := s.markStaleAgentsOfflineTx(ctx, conn, now); err != nil {
			return err
		}

		// Per-worker post rate limit (10 posts/min; ABORT, CONFLICT_ALERT, ANSWER exempt).
		if req.Kind != KindAbort && req.Kind != KindConflictAlert && req.Kind != KindAnswer {
			if author, err := loadAgentTx(ctx, conn, req.AuthorID); err == nil && author.AgentTier == TierWorker {
				cutoff := FormatTime(now.Add(-1 * time.Minute))
				_, _ = conn.ExecContext(ctx, "DELETE FROM post_rate_log WHERE created_at < ?", cutoff)
				var cnt int
				_ = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM post_rate_log WHERE author_id = ?", req.AuthorID).Scan(&cnt)
				if cnt >= DefaultMaxPostRatePerMin {
					return NewProtoErr(429, "RATE_LIMITED", "worker post rate limit (10/min) exceeded")
				}
				_, _ = conn.ExecContext(ctx, "INSERT INTO post_rate_log (author_id, created_at) VALUES (?, ?)", req.AuthorID, nowStr)
			}
		}

		postID := req.PostID
		if postID == "" {
			postID = NewID("post")
		}
		threadID := req.ThreadID
		if threadID == "" {
			if req.JobID != "" {
				threadID = "thr-" + req.JobID
			} else {
				threadID = "thr-" + postID
			}
		}
		rootJobID := req.RootJobID
		if rootJobID == "" && req.JobID != "" {
			if j, err := loadJobTx(ctx, conn, req.JobID); err == nil {
				rootJobID = j.RootJobID
			} else {
				rootJobID = req.JobID
			}
		}

		pinnedInt := 0
		if req.Pinned {
			pinnedInt = 1
		}
		_, err := conn.ExecContext(ctx,
			`INSERT INTO posts (
				post_id, version, material_version, thread_id, parent_post_id, job_id, root_job_id, author_id,
				kind, pinned, summary, body, tags_json, scope_files_json, scope_symbols_json,
				mentions_json, artifact_refs_json, urgency_hint, blast_radius, material, created_at, updated_at
			) VALUES (?, 1, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)`,
			postID, threadID, req.ParentPostID, req.JobID, rootJobID, req.AuthorID,
			req.Kind, pinnedInt, req.Summary, req.Body,
			string(mustJSON(req.Tags)), string(mustJSON(req.ScopeFiles)), string(mustJSON(req.ScopeSymbols)),
			string(mustJSON(req.Mentions)), string(mustJSON(req.ArtifactRefs)),
			req.UrgencyHint, req.BlastRadius, nowStr, nowStr)
		if err != nil {
			return err
		}

		// Touch author activity.
		_, _ = conn.ExecContext(ctx, "UPDATE agents SET last_activity = ? WHERE agent_id = ?", nowStr, req.AuthorID)

		post, err := loadPostTx(ctx, conn, postID)
		if err != nil {
			return err
		}

		urgentRecips, stage1Queued, inlineT2, err := s.runStage0Tx(ctx, conn, *post, false, true, nil, &wakeAgents)
		if err != nil {
			return err
		}
		res = BoardPostResult{
			Post:             *post,
			UrgentRecipients: urgentRecips,
			Stage1Queued:     stage1Queued,
			InlineTier2Count: inlineT2,
		}
		return s.saveIdempotencyTx(ctx, conn, req.AuthorID, req.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// BoardEdit implements SFP/0.3 §7.1: auth check, immediate Stage 0 triggers, unread coalescing with escalation seq bump, deterministic material re-delivery.
func (s *Store) BoardEdit(ctx context.Context, req BoardEditRequest) (*BoardPostResult, error) {
	if req.PostID == "" || req.AuthorID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "post_id and author_id are required")
	}
	reqHash := payloadHash(req)
	var res BoardPostResult
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if cached, ok, err := s.checkIdempotencyTx(ctx, conn, req.AuthorID, req.RequestID, reqHash); err != nil {
			return err
		} else if ok {
			return json.Unmarshal([]byte(cached), &res)
		}

		oldPost, err := loadPostTx(ctx, conn, req.PostID)
		if err != nil {
			return err
		}

		// Auth: only post.author_id or job's current CONFIRMED Lead may edit.
		authorized := oldPost.AuthorID == req.AuthorID
		if !authorized && oldPost.JobID != "" {
			if j, err := loadJobTx(ctx, conn, oldPost.JobID); err == nil && j.OwnerAgentID == req.AuthorID && j.Status == JobConfirmed {
				authorized = true
			}
		}
		if !authorized {
			return NewProtoErr(403, "FORBIDDEN", "only post author or current job lead may edit post")
		}

		materialChanged := req.Material
		newSummary := oldPost.Summary
		if req.Summary != nil && *req.Summary != oldPost.Summary {
			newSummary = *req.Summary
			materialChanged = true
		}
		newBody := oldPost.Body
		if req.Body != nil {
			newBody = *req.Body
		}
		newKind := oldPost.Kind
		if req.Kind != nil && *req.Kind != oldPost.Kind {
			newKind = *req.Kind
			materialChanged = true
		}
		newPinned := oldPost.Pinned
		if req.Pinned != nil {
			newPinned = *req.Pinned
		}
		newTags := oldPost.Tags
		if req.Tags != nil {
			newTags = normalizeStringSlice(req.Tags)
		}
		newScopeFiles := oldPost.ScopeFiles
		if req.ScopeFiles != nil {
			norm := normalizeRepoPaths(req.ScopeFiles, 64)
			if !stringSliceEqual(norm, oldPost.ScopeFiles) {
				newScopeFiles = norm
				materialChanged = true
			}
		}
		newScopeSymbols := oldPost.ScopeSymbols
		if req.ScopeSymbols != nil {
			if !stringSliceEqual(req.ScopeSymbols, oldPost.ScopeSymbols) {
				newScopeSymbols = req.ScopeSymbols
				materialChanged = true
			}
		}

		oldMentionSet := make(map[string]bool)
		for _, m := range oldPost.Mentions {
			oldMentionSet[m] = true
		}
		newMentions := oldPost.Mentions
		var newlyAddedMentions []string
		if req.Mentions != nil {
			newMentions = req.Mentions
			for _, m := range newMentions {
				if !oldMentionSet[m] {
					newlyAddedMentions = append(newlyAddedMentions, m)
					materialChanged = true
				}
			}
		}

		now := s.Now()
		nowStr := FormatTime(now)
		newVer := oldPost.Version + 1
		newMatVer := oldPost.MaterialVersion
		if materialChanged {
			newMatVer++
		}
		pinnedInt := 0
		if newPinned {
			pinnedInt = 1
		}
		matInt := 0
		if materialChanged {
			matInt = 1
		}

		_, err = conn.ExecContext(ctx,
			`UPDATE posts SET version = ?, material_version = ?, kind = ?, pinned = ?, summary = ?, body = ?,
			                  tags_json = ?, scope_files_json = ?, scope_symbols_json = ?,
			                  mentions_json = ?, material = ?, updated_at = ?
			 WHERE post_id = ?`,
			newVer, newMatVer, newKind, pinnedInt, newSummary, newBody,
			string(mustJSON(newTags)), string(mustJSON(newScopeFiles)), string(mustJSON(newScopeSymbols)),
			string(mustJSON(newMentions)), matInt, nowStr, oldPost.PostID)
		if err != nil {
			return err
		}

		// Coalesce unpulled (undelivered) inbox items in-place!
		_, _ = conn.ExecContext(ctx,
			`UPDATE inbox_items SET post_version = ?, summary = ?, body = ?
			 WHERE post_id = ? AND delivered_at = '' AND acked_at = ''`,
			newVer, newSummary, newBody, oldPost.PostID)

		updatedPost, err := loadPostTx(ctx, conn, oldPost.PostID)
		if err != nil {
			return err
		}

		urgentRecips, stage1Queued, inlineT2, err := s.runStage0Tx(ctx, conn, *updatedPost, true, materialChanged, newlyAddedMentions, &wakeAgents)
		if err != nil {
			return err
		}
		res = BoardPostResult{
			Post:             *updatedPost,
			UrgentRecipients: urgentRecips,
			Stage1Queued:     stage1Queued,
			InlineTier2Count: inlineT2,
		}
		return s.saveIdempotencyTx(ctx, conn, req.AuthorID, req.RequestID, reqHash, res)
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return &res, nil
}

// runStage0Tx implements SFP/0.3 §7.2 Stage 0 deterministic routing, parent redirect, and Stage 1 queueing.
func (s *Store) runStage0Tx(ctx context.Context, conn *sql.Conn, post BoardPost, isEdit, materialChanged bool, newlyAddedMentions []string, wakeAgents *[]string) (urgentRecips []string, stage1Queued bool, inlineT2 int, err error) {
	if post.Kind == KindPresenceAnnounce {
		return nil, false, 0, nil
	}

	allAgents, err := listAgentsTx(ctx, conn, AgentListFilter{})
	if err != nil {
		return nil, false, 0, err
	}
	agentByID := make(map[string]AgentProfile, len(allAgents))
	onlineCount := 0
	for _, a := range allAgents {
		agentByID[a.AgentID] = a
		if a.Status == StatusOnline {
			onlineCount++
		}
	}

	// Lookup parent post author for direct-reply URGENT detection.
	var parentAuthor string
	if post.ParentPostID != "" {
		_ = conn.QueryRowContext(ctx, "SELECT author_id FROM posts WHERE post_id = ?", post.ParentPostID).Scan(&parentAuthor)
	}

	mentionSet := make(map[string]bool)
	for _, m := range post.Mentions {
		mentionSet[m] = true
	}
	newMentionSet := make(map[string]bool)
	for _, m := range newlyAddedMentions {
		newMentionSet[m] = true
	}

	urgentDelivered := make(map[string]bool)
	var stage1Candidates []AgentProfile

	for _, a := range allAgents {
		if a.AgentID == post.AuthorID {
			continue
		}

		// Step 2: Check Stage 0 URGENT bypass BEFORE DONE/OFFLINE suppression so workers redirect to parent_agent_id!
		isUrgent := false
		urgentReason := ""
		actionHint := ActionRespond

		if mentionSet[a.AgentID] && (!isEdit || newMentionSet[a.AgentID] || materialChanged) {
			isUrgent = true
			urgentReason = fmt.Sprintf("Directly @mentioned by %s", post.AuthorID)
		} else if parentAuthor == a.AgentID && (post.Kind == KindAnswer || post.Kind == KindQuestion || post.Kind == KindReview || post.Kind == KindConflictAlert) && (!isEdit || materialChanged) {
			isUrgent = true
			urgentReason = fmt.Sprintf("Direct %s reply from %s", post.Kind, post.AuthorID)
			if post.Kind == KindAnswer {
				actionHint = ActionUnblock
			}
		} else if post.Kind == KindAbort && agentOnJob(a, post.JobID, post.RootJobID) {
			isUrgent = true
			urgentReason = fmt.Sprintf("Job %s ABORTED", post.JobID)
			actionHint = ActionStopDuplicate
		} else if post.Kind == KindConflictAlert && hasFileOverlap(post.ScopeFiles, a.Fingerprint.ActiveWriteFiles) {
			isUrgent = true
			urgentReason = "Write/write file conflict alert"
			actionHint = ActionStopDuplicate
		}

		if isUrgent {
			destID := a.AgentID
			if a.Status != StatusOnline {
				// Redirect DONE/OFFLINE worker URGENT alert to ONLINE parent_agent_id (§7.2 Step 2, §8.4).
				if a.ParentAgentID != "" {
					if parent, ok := agentByID[a.ParentAgentID]; ok && parent.Status == StatusOnline {
						destID = parent.AgentID
						urgentReason = fmt.Sprintf("[Escalated from %s worker %s] %s", a.Status, a.AgentID, urgentReason)
					} else {
						continue
					}
				} else {
					continue
				}
			}
			if !urgentDelivered[destID] {
				if err := s.upsertPostInboxTx(ctx, conn, destID, LaneUrgent, post, 1.0, actionHint, urgentReason, true, DeliveryModeNormal, isEdit, materialChanged); err != nil {
					return nil, false, 0, err
				}
				urgentDelivered[destID] = true
				urgentRecips = append(urgentRecips, destID)
				*wakeAgents = append(*wakeAgents, destID)
			}
			continue
		}

		// Step 3: Suppress non-ONLINE or muted threads (unless @mentioned/ABORT, handled above).
		if a.Status != StatusOnline {
			continue
		}
		if containsString(a.Fingerprint.MutedThreads, post.ThreadID) {
			continue
		}

		// For non-material edits on already-delivered posts, skip re-scoring.
		if isEdit && !materialChanged {
			continue
		}
		stage1Candidates = append(stage1Candidates, a)
	}

	// Step 4: Zero-candidate short-circuit (0 LLM calls!).
	if len(stage1Candidates) == 0 {
		return urgentRecips, false, 0, nil
	}

	// Step 4b: Author-declared blast_radius == global structural bypass (non-CONTRACT_CHANGE):
	// F1: scoped to post.RootJobID when non-empty (workspace-wide only when RootJobID == "");
	// F2: marked explicitly via DeliveryModeTrailerOnly (never display Reason text!), guarded by 3/min/author cap.
	if post.BlastRadius == BlastGlobal && post.Kind != KindContractChange {
		withinCap, err := s.tryClaimHighBlastQuotaTx(ctx, conn, post.AuthorID, post.PostID, s.Now())
		if err != nil {
			return nil, false, 0, err
		}
		if withinCap {
			targets := filterGlobalBypassRecipients(post, stage1Candidates)
			for _, a := range targets {
				if err := s.upsertPostInboxTx(ctx, conn, a.AgentID, LaneRoutine, post, 0.0, ActionFYI,
					"Global update (author-declared)", true, DeliveryModeTrailerOnly, isEdit, materialChanged); err != nil {
					return nil, false, 0, err
				}
			}
			return urgentRecips, false, len(targets), nil
		}
		// Over 3/min author quota: downgrade blast_radius to module and fall through to normal scoring.
		post.BlastRadius = BlastModule
		if _, err := conn.ExecContext(ctx, "UPDATE posts SET blast_radius = ? WHERE post_id = ?", BlastModule, post.PostID); err != nil {
			return nil, false, 0, err
		}
	}

	// Small-team zero-LLM short-circuit if N < classifier_min_agents.
	if onlineCount < s.Cfg.ClassifierMinAgents {
		isCrit := isCriticalPost(post)
		for _, a := range stage1Candidates {
			score := ComputeHeuristicScore(post, a)
			tau := s.effectiveTauTx(ctx, conn, a.AgentID)
			if score >= tau || (isCrit && score >= 0.15) {
				hint := heuristicActionHint(post, a)
				if err := s.upsertPostInboxTx(ctx, conn, a.AgentID, LaneRoutine, post, score, hint, "Deterministic small-team match", isCrit, DeliveryModeNormal, isEdit, materialChanged); err != nil {
					return nil, false, 0, err
				}
				inlineT2++
			}
		}
		return urgentRecips, false, inlineT2, nil
	}

	// Queue durable Stage 1 scoring job (with 2s debounce on edits; immediate on new posts).
	runAfter := s.Now()
	if isEdit {
		runAfter = runAfter.Add(2 * time.Second)
	}
	var candIDs []string
	for _, a := range stage1Candidates {
		candIDs = append(candIDs, a.AgentID)
	}
	dedupKey := fmt.Sprintf("score:%s:m%d", post.PostID, post.MaterialVersion)
	err = s.enqueueSweeperJobTx(ctx, conn, "SCORE_POST", dedupKey, map[string]any{
		"post_id":          post.PostID,
		"version":          post.Version,
		"material_version": post.MaterialVersion,
		"is_edit":          isEdit,
		"material_changed": materialChanged,
		"candidate_ids":    candIDs,
	}, FormatTime(runAfter))
	if err != nil {
		return nil, false, 0, err
	}
	return urgentRecips, true, 0, nil
}

// upsertPostInboxTx coalesces unpulled drafts (bumping inbox_seq on lane escalation) or inserts fresh rows.
func (s *Store) upsertPostInboxTx(ctx context.Context, conn *sql.Conn, recipientID, lane string, post BoardPost, relevance float64, actionHint, reason string, critical bool, deliveryMode string, isEdit, materialChanged bool) error {
	now := s.Now()
	expStr := ""
	if lane == LaneRoutine && !critical {
		expStr = FormatTime(now.Add(time.Duration(DefaultRoutineTTLMin) * time.Minute))
	}
	critInt := 0
	if critical {
		critInt = 1
	}

	// Check if an unpulled row for (recipient, post_id) exists.
	var existingID, existingLane string
	err := conn.QueryRowContext(ctx,
		`SELECT inbox_id, lane FROM inbox_items
		 WHERE recipient_id = ? AND post_id = ? AND delivered_at = '' AND acked_at = ''
		 LIMIT 1`, recipientID, post.PostID).Scan(&existingID, &existingLane)
	if err == nil {
		// Coalesce in-place; if escalating ROUTINE -> URGENT, bump inbox_seq so wait --after-seq wakes!
		if existingLane == LaneRoutine && lane == LaneUrgent {
			newSeq, err := nextInboxSeqTx(ctx, conn, recipientID)
			if err != nil {
				return err
			}
			_, err = conn.ExecContext(ctx,
				`UPDATE inbox_items
				 SET inbox_seq = ?, lane = ?, post_version = ?, relevance = ?, action_hint = ?,
				     reason = ?, summary = ?, body = ?, critical = ?, delivery_mode = ?, expires_at = ''
				 WHERE inbox_id = ?`,
				newSeq, lane, post.Version, relevance, actionHint, reason, post.Summary, post.Body, critInt, DeliveryModeNormal, existingID)
			return err
		}
		_, err = conn.ExecContext(ctx,
			`UPDATE inbox_items
			 SET post_version = ?, relevance = ?, action_hint = ?, reason = ?,
			     summary = ?, body = ?, critical = MAX(critical, ?), delivery_mode = ?
			 WHERE inbox_id = ?`,
			post.Version, relevance, actionHint, reason, post.Summary, post.Body, critInt, deliveryMode, existingID)
		return err
	}

	// If edit is non-material and recipient already pulled earlier version, skip re-delivery.
	if isEdit && !materialChanged {
		var alreadyPulled int
		_ = conn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM inbox_items WHERE recipient_id = ? AND post_id = ?",
			recipientID, post.PostID).Scan(&alreadyPulled)
		if alreadyPulled > 0 {
			return nil
		}
	}

	err = s.enqueueInboxTx(ctx, conn, InboxItem{
		RecipientID:  recipientID,
		Lane:         lane,
		PostID:       post.PostID,
		PostVersion:  post.Version,
		JobID:        post.JobID,
		EventType:    post.Kind,
		Relevance:    relevance,
		ActionHint:   actionHint,
		Reason:       reason,
		Summary:      post.Summary,
		Body:         post.Body,
		Critical:     critical,
		DeliveryMode: deliveryMode,
		ExpiresAt:    expStr,
	})
	if err != nil {
		return err
	}

	// Enforce routine buffer eviction cap (10 regular items; critical items NEVER silently evicted!).
	if lane == LaneRoutine {
		_ = s.evictRoutineOverflowTx(ctx, conn, recipientID)
	}
	return nil
}

// ComputeHeuristicScore implements the concrete SFP/0.3 §7.2 formula h(p, a) in [0, 1].
func ComputeHeuristicScore(post BoardPost, agent AgentProfile) float64 {
	pathScore := 0.0
	if hasFileOverlap(post.ScopeFiles, agent.Fingerprint.ActiveFiles) || hasFileOverlap(post.ScopeFiles, agent.Fingerprint.ActiveWriteFiles) {
		pathScore = 1.0
	} else if matchesWatchedPaths(post.ScopeFiles, agent.Fingerprint.WatchedPaths) {
		pathScore = 0.6
	}

	symScore := tokenOverlap(post.Summary+" "+strings.Join(post.ScopeSymbols, " "), agent.Fingerprint.CurrentTask)

	tagScore := 0.0
	if len(post.Tags) > 0 && len(agent.Role.Tags) > 0 {
		aTags := make(map[string]bool)
		for _, t := range agent.Role.Tags {
			aTags[strings.ToLower(t)] = true
		}
		hits := 0
		for _, t := range post.Tags {
			if aTags[strings.ToLower(t)] {
				hits++
			}
		}
		tagScore = float64(hits) / float64(len(post.Tags))
	}

	jobThreadScore := 0.0
	if containsString(agent.Fingerprint.SubscribedThreads, post.ThreadID) || agentOnExactJob(agent, post.JobID) {
		jobThreadScore = 1.0
	} else if post.RootJobID != "" && agentOnJob(agent, "", post.RootJobID) {
		jobThreadScore = 0.5
	}

	depScore := 0.0
	for _, dep := range agent.Fingerprint.Dependencies {
		if (dep.AgentID != "" && dep.AgentID == post.AuthorID) || (dep.JobID != "" && dep.JobID == post.JobID) {
			depScore = 1.0
			break
		}
	}

	return Clamp(0.40*pathScore+0.20*symScore+0.20*tagScore+0.15*jobThreadScore+0.05*depScore, 0.0, 1.0)
}

func heuristicActionHint(post BoardPost, agent AgentProfile) string {
	if post.Kind == KindContractChange && (hasFileOverlap(post.ScopeFiles, agent.Fingerprint.ActiveFiles) || hasFileOverlap(post.ScopeFiles, agent.Fingerprint.ActiveWriteFiles)) {
		return ActionRebase
	}
	if post.Kind == KindReview {
		return ActionReview
	}
	if agent.Fingerprint.WorkState == WorkStateBlocked && (containsString(agent.Fingerprint.SubscribedThreads, post.ThreadID) || agentOnExactJob(agent, post.JobID)) {
		return ActionUnblock
	}
	return ActionFYI
}

func isCriticalPost(post BoardPost) bool {
	return post.Kind == KindDecision || post.Kind == KindContractChange || post.BlastRadius == BlastGlobal
}

func hasFileOverlap(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	set := make(map[string]bool, len(b))
	for _, p := range b {
		if k := NormalizeConflictKey(p); k != "" {
			set[k] = true
		}
	}
	for _, p := range a {
		if set[NormalizeConflictKey(p)] {
			return true
		}
	}
	return false
}

func matchesWatchedPaths(files, globs []string) bool {
	if len(files) == 0 || len(globs) == 0 {
		return false
	}
	for _, f := range files {
		nf := NormalizeConflictKey(f)
		for _, g := range globs {
			ng := NormalizeConflictKey(g)
			if strings.HasSuffix(ng, "/**") {
				prefix := strings.TrimSuffix(ng, "/**")
				if nf == prefix || strings.HasPrefix(nf, prefix+"/") {
					return true
				}
			} else if ok, _ := path.Match(ng, nf); ok {
				return true
			}
		}
	}
	return false
}

func tokenOverlap(a, b string) float64 {
	ta := tokenize(a)
	tb := tokenize(b)
	if len(ta) == 0 || len(tb) == 0 {
		return 0.0
	}
	hits := 0
	for k := range tb {
		if ta[k] {
			hits++
		}
	}
	denom := math.Sqrt(float64(len(ta) * len(tb)))
	if denom == 0 {
		return 0.0
	}
	return Clamp(float64(hits)/denom, 0.0, 1.0)
}

func tokenize(s string) map[string]bool {
	out := make(map[string]bool)
	cur := strings.Builder{}
	flush := func() {
		if cur.Len() >= 3 {
			out[strings.ToLower(cur.String())] = true
		}
		cur.Reset()
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return out
}

func agentOnExactJob(a AgentProfile, jobID string) bool {
	if jobID == "" {
		return false
	}
	for _, aj := range a.Fingerprint.ActiveJobs {
		if aj.JobID == jobID {
			return true
		}
	}
	return false
}

func agentOnJob(a AgentProfile, jobID, rootJobID string) bool {
	for _, aj := range a.Fingerprint.ActiveJobs {
		if (jobID != "" && aj.JobID == jobID) || (rootJobID != "" && aj.RootJobID == rootJobID) {
			return true
		}
	}
	return false
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func stringSliceEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func loadPostTx(ctx context.Context, conn *sql.Conn, postID string) (*BoardPost, error) {
	row := conn.QueryRowContext(ctx,
		`SELECT post_id, version, material_version, thread_id, parent_post_id, job_id, root_job_id, author_id,
		        kind, pinned, summary, body, tags_json, scope_files_json, scope_symbols_json,
		        mentions_json, artifact_refs_json, urgency_hint, blast_radius, material, created_at, updated_at
		 FROM posts WHERE post_id = ?`, postID)
	p, err := scanPost(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, NewProtoErr(404, "POST_NOT_FOUND", postID)
	}
	if err != nil {
		return nil, err
	}
	return &p, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanPost(sc rowScanner) (BoardPost, error) {
	var (
		p                                                    BoardPost
		pinnedInt, matInt                                    int
		tagsJSON, filesJSON, symsJSON, mentionsJSON, artJSON string
	)
	err := sc.Scan(
		&p.PostID, &p.Version, &p.MaterialVersion, &p.ThreadID, &p.ParentPostID, &p.JobID, &p.RootJobID, &p.AuthorID,
		&p.Kind, &pinnedInt, &p.Summary, &p.Body, &tagsJSON, &filesJSON, &symsJSON,
		&mentionsJSON, &artJSON, &p.UrgencyHint, &p.BlastRadius, &matInt, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		return p, err
	}
	p.Pinned = pinnedInt != 0
	p.Material = matInt != 0
	_ = json.Unmarshal([]byte(tagsJSON), &p.Tags)
	_ = json.Unmarshal([]byte(filesJSON), &p.ScopeFiles)
	_ = json.Unmarshal([]byte(symsJSON), &p.ScopeSymbols)
	_ = json.Unmarshal([]byte(mentionsJSON), &p.Mentions)
	_ = json.Unmarshal([]byte(artJSON), &p.ArtifactRefs)
	return p, nil
}
