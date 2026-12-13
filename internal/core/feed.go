package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
)

type FeedPullRequest struct {
	AgentID  string         `json:"agent_id"`
	Lane     string         `json:"lane,omitempty"` // URGENT | JOB_OFFER | ORIGIN_RELAY | ROUTINE | "" (all)
	MaxItems int            `json:"max_items,omitempty"`
	AckIDs   []string       `json:"ack_ids,omitempty"`
	AutoAck  bool           `json:"auto_ack,omitempty"`
	Feedback []FeedbackItem `json:"feedback,omitempty"`
}

type CriticalTrailer struct {
	Count   int      `json:"count"`
	PostIDs []string `json:"post_ids"`
	InboxIDs []string `json:"inbox_ids"`
	Message string   `json:"message"`
}

type FeedPullResult struct {
	Items            []InboxItem      `json:"items"`
	CriticalTrailer  *CriticalTrailer `json:"critical_trailer,omitempty"`
	OverflowRoutine  int              `json:"overflow_routine,omitempty"`
	CurrentInboxSeq  int64            `json:"current_inbox_seq"`
	EffectiveTau     float64          `json:"effective_tau"`
}

type BoardSearchRequest struct {
	AgentID    string   `json:"agent_id"`
	Query      string   `json:"query,omitempty"`
	ThreadID   string   `json:"thread_id,omitempty"`
	JobID      string   `json:"job_id,omitempty"`
	RootJobID  string   `json:"root_job_id,omitempty"`
	Kind       string   `json:"kind,omitempty"`
	Tags       []string `json:"tags,omitempty"`
	ScopeFiles []string `json:"scope_files,omitempty"`
	Limit      int      `json:"limit,omitempty"`
}

type BoardSearchResult struct {
	Posts          []BoardPost `json:"posts"`
	LateDiscoveries int        `json:"late_discoveries"`
}

func (s *Store) enqueueInboxTx(ctx context.Context, conn *sql.Conn, item InboxItem) error {
	if item.InboxID == "" {
		item.InboxID = NewID("inb")
	}
	seq, err := nextInboxSeqTx(ctx, conn, item.RecipientID)
	if err != nil {
		return err
	}
	item.InboxSeq = seq
	if item.CreatedAt == "" {
		item.CreatedAt = FormatTime(s.Now())
	}
	critInt := 0
	if item.Critical {
		critInt = 1
	}
	_, err = conn.ExecContext(ctx,
		`INSERT INTO inbox_items (
			inbox_id, inbox_seq, recipient_id, lane, post_id, post_version,
			job_id, job_seq, question_id, event_type, relevance, action_hint,
			reason, summary, body, options_json, critical, delivery_mode, created_at, expires_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		item.InboxID, item.InboxSeq, item.RecipientID, item.Lane, item.PostID, item.PostVersion,
		item.JobID, item.JobSeq, item.QuestionID, item.EventType, item.Relevance, item.ActionHint,
		item.Reason, item.Summary, item.Body, string(mustJSON(item.Options)), critInt, item.DeliveryMode, item.CreatedAt, item.ExpiresAt)
	return err
}

// FeedPull implements SFP/0.3 §5.2 #1 (per-row ack_ids[]), §7.3 (ranked K_max=5 with 2^(-Δt/T_half), non-evictable critical trailer, disjoint-batch precision feedback).
func (s *Store) FeedPull(ctx context.Context, req FeedPullRequest) (*FeedPullResult, error) {
	if req.AgentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	maxItems := req.MaxItems
	if maxItems <= 0 {
		maxItems = DefaultRoutineKMax
	}

	now := s.Now()
	nowStr := FormatTime(now)
	var res FeedPullResult

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// 1. Ack explicitly specified inbox_ids[] (strictly per-row; never cross-lane watermark wipeout!).
		for _, id := range req.AckIDs {
			_, _ = conn.ExecContext(ctx,
				"UPDATE inbox_items SET acked_at = ?, delivered_at = CASE WHEN delivered_at='' THEN ? ELSE delivered_at END WHERE inbox_id = ? AND recipient_id = ?",
				nowStr, nowStr, id, req.AgentID)
		}

		// 2. Apply piggybacked feedback[] verdicts.
		if len(req.Feedback) > 0 {
			if err := s.applyFeedbackTx(ctx, conn, req.AgentID, req.Feedback); err != nil {
				return err
			}
		}

		// 3. Evict expired non-critical routine items (critical items are NEVER silently evicted!).
		_, _ = conn.ExecContext(ctx,
			"DELETE FROM inbox_items WHERE recipient_id = ? AND lane = ? AND critical = 0 AND acked_at = '' AND expires_at != '' AND expires_at <= ?",
			req.AgentID, LaneRoutine, nowStr)

		// 4. Fetch unacked items for requested lane(s).
		q := `SELECT inbox_id, inbox_seq, recipient_id, lane, post_id, post_version,
		             job_id, job_seq, question_id, event_type, relevance, action_hint,
		             reason, summary, body, options_json, critical, delivery_mode, delivered_at, acked_at, created_at, expires_at
		      FROM inbox_items
		      WHERE recipient_id = ? AND acked_at = ''`
		args := []any{req.AgentID}
		if req.Lane != "" {
			q += " AND lane = ?"
			args = append(args, req.Lane)
		}
		q += " ORDER BY inbox_seq ASC"

		rows, err := conn.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		var all []InboxItem
		for rows.Next() {
			it, err := scanInboxItem(rows)
			if err != nil {
				rows.Close()
				return err
			}
			all = append(all, it)
		}
		rows.Close()

		// Partition FIFO wake lanes vs ranked ROUTINE lane.
		var fifoItems []InboxItem
		var routineItems []InboxItem
		for _, it := range all {
			if it.Lane == LaneRoutine {
				routineItems = append(routineItems, it)
			} else {
				fifoItems = append(fifoItems, it)
			}
		}

		// Sort ORIGIN_RELAY by (job_id, job_seq) when pulling ORIGIN_RELAY specifically.
		if req.Lane == LaneOriginRelay {
			sort.Slice(fifoItems, func(i, j int) bool {
				if fifoItems[i].JobID != fifoItems[j].JobID {
					return fifoItems[i].JobID < fifoItems[j].JobID
				}
				return fifoItems[i].JobSeq < fifoItems[j].JobSeq
			})
		}

		// Separate global structural-bypass items (which ALWAYS collapse into the sticky CriticalTrailer outside K_max)
		// from regular ranked ROUTINE items.
		type rankedRoutine struct {
			item  InboxItem
			score float64
		}
		var ranked []rankedRoutine
		var globalTrailerItems []InboxItem
		for _, it := range routineItems {
			// F2: Route sticky-trailer-only items strictly on the structured delivery_mode column (never LLM/display Reason text!).
			if it.DeliveryMode == DeliveryModeTrailerOnly {
				globalTrailerItems = append(globalTrailerItems, it)
				continue
			}
			ageMin := math.Max(0, now.Sub(ParseTime(it.CreatedAt)).Minutes())
			decayed := it.Relevance * math.Pow(2.0, -ageMin/DefaultHalfLifeMin)
			ranked = append(ranked, rankedRoutine{item: it, score: decayed})
		}
		sort.Slice(ranked, func(i, j int) bool {
			if ranked[i].score != ranked[j].score {
				return ranked[i].score > ranked[j].score
			}
			return ranked[i].item.InboxSeq > ranked[j].item.InboxSeq
		})

		kCap := maxItems
		if req.Lane == "" || req.Lane == LaneRoutine {
			if kCap > DefaultRoutineKMax {
				kCap = DefaultRoutineKMax
			}
		}

		var selectedRoutine []InboxItem
		var overflowCritical []InboxItem
		overflowRegular := 0

		for idx, r := range ranked {
			if idx < kCap {
				selectedRoutine = append(selectedRoutine, r.item)
			} else if r.item.Critical {
				overflowCritical = append(overflowCritical, r.item)
			} else {
				overflowRegular++
			}
		}

		// Critical retention rule (§7.3 #2):
		// - Global structural-bypass items ALWAYS collapse into CriticalTrailer (outside K_max) so they never consume K_max slots.
		// - Regular overflow critical items collapse into CriticalTrailer if >2 overflow; 1-2 return directly outside K_max.
		var trailerItems []InboxItem
		trailerItems = append(trailerItems, globalTrailerItems...)
		if len(overflowCritical) > 2 {
			trailerItems = append(trailerItems, overflowCritical...)
		} else {
			selectedRoutine = append(selectedRoutine, overflowCritical...)
		}

		var trailer *CriticalTrailer
		if len(trailerItems) > 0 {
			var pIDs, iIDs []string
			for _, c := range trailerItems {
				if c.PostID != "" {
					pIDs = append(pIDs, c.PostID)
				}
				iIDs = append(iIDs, c.InboxID)
				_, _ = conn.ExecContext(ctx,
					"UPDATE inbox_items SET delivered_at = ? WHERE inbox_id = ? AND delivered_at = ''",
					nowStr, c.InboxID)
			}
			trailer = &CriticalTrailer{
				Count:    len(trailerItems),
				PostIDs:  pIDs,
				InboxIDs: iIDs,
				Message:  fmt.Sprintf("%d unread critical updates — post IDs: [%s]", len(trailerItems), strings.Join(pIDs, ", ")),
			}
		}

		finalItems := append(fifoItems, selectedRoutine...)
		for i := range finalItems {
			finalItems[i].DeliveredAt = nowStr
			if req.AutoAck {
				finalItems[i].AckedAt = nowStr
				_, _ = conn.ExecContext(ctx,
					"UPDATE inbox_items SET delivered_at = ?, acked_at = ? WHERE inbox_id = ?",
					nowStr, nowStr, finalItems[i].InboxID)
			} else {
				_, _ = conn.ExecContext(ctx,
					"UPDATE inbox_items SET delivered_at = ? WHERE inbox_id = ? AND delivered_at = ''",
					nowStr, finalItems[i].InboxID)
			}
		}

		curSeq, _ := currentInboxSeqTx(ctx, conn, req.AgentID)
		res = FeedPullResult{
			Items:           finalItems,
			CriticalTrailer: trailer,
			OverflowRoutine: overflowRegular,
			CurrentInboxSeq: curSeq,
			EffectiveTau:    s.effectiveTauTx(ctx, conn, req.AgentID),
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &res, nil
}

// evictRoutineOverflowTx enforces the 10-item regular buffer cap while NEVER evicting critical items.
func (s *Store) evictRoutineOverflowTx(ctx context.Context, conn *sql.Conn, agentID string) error {
	rows, err := conn.QueryContext(ctx,
		`SELECT inbox_id, relevance, created_at FROM inbox_items
		 WHERE recipient_id = ? AND lane = ? AND critical = 0 AND acked_at = ''
		 ORDER BY relevance DESC, inbox_seq DESC`,
		agentID, LaneRoutine)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id, created string
		var rel float64
		if rows.Scan(&id, &rel, &created) == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	if len(ids) <= DefaultRoutineBufferMax {
		return nil
	}
	for _, evictID := range ids[DefaultRoutineBufferMax:] {
		_, _ = conn.ExecContext(ctx, "DELETE FROM inbox_items WHERE inbox_id = ?", evictID)
	}
	return nil
}

// applyFeedbackTx updates the disjoint-batch symmetric precision tracker (§7.3 #1).
// Steps δ_a once after the first 5 non-FYI verdicts, then once per disjoint batch of 10 verdicts.
func (s *Store) applyFeedbackTx(ctx context.Context, conn *sql.Conn, agentID string, items []FeedbackItem) error {
	var delta float64
	var batchCount, totalCount int
	var posW, negW float64
	if err := conn.QueryRowContext(ctx,
		"SELECT delta_tau, verdict_batch_count, verdict_total_count, verdict_pos_weight, verdict_neg_weight FROM agents WHERE agent_id = ?",
		agentID).Scan(&delta, &batchCount, &totalCount, &posW, &negW); err != nil {
		return err
	}

	for _, fb := range items {
		// Look up matching inbox item to check FYI exemption and prevent double-finalizing.
		var inboxID, actionHint string
		var finalized int
		var err error
		if fb.InboxID != "" {
			err = conn.QueryRowContext(ctx,
				"SELECT inbox_id, action_hint, verdict_finalized FROM inbox_items WHERE inbox_id = ? AND recipient_id = ?",
				fb.InboxID, agentID).Scan(&inboxID, &actionHint, &finalized)
		} else if fb.PostID != "" {
			err = conn.QueryRowContext(ctx,
				"SELECT inbox_id, action_hint, verdict_finalized FROM inbox_items WHERE post_id = ? AND recipient_id = ? ORDER BY inbox_seq DESC LIMIT 1",
				fb.PostID, agentID).Scan(&inboxID, &actionHint, &finalized)
		} else {
			continue
		}
		if err != nil || finalized != 0 {
			continue
		}

		// Exempt FYI from implicit DISMISSED negative credit (§7.3 #1).
		if fb.Verdict == VerdictDismissed && actionHint == ActionFYI {
			_, _ = conn.ExecContext(ctx, "UPDATE inbox_items SET verdict = ?, verdict_finalized = 1 WHERE inbox_id = ?", fb.Verdict, inboxID)
			continue
		}

		var w float64
		isPos := false
		switch fb.Verdict {
		case VerdictActed, VerdictUseful:
			w = 1.0
			isPos = true
		case VerdictNotRelevant:
			w = 1.0
		case VerdictDismissed:
			w = 0.3
		default:
			continue
		}

		_, _ = conn.ExecContext(ctx,
			"UPDATE inbox_items SET verdict = ?, verdict_weight = ?, verdict_finalized = 1 WHERE inbox_id = ?",
			fb.Verdict, w, inboxID)

		if isPos {
			posW += w
		} else {
			negW += w
		}
		batchCount++
		totalCount++

		// Step once at cold-start 5 verdicts, then once per disjoint batch of 10!
		shouldStep := (totalCount == 5 && batchCount == 5) || (batchCount >= 10)
		if shouldStep && (posW+negW) > 0 {
			pHat := posW / (posW + negW)
			delta = Clamp(delta+DefaultPrecisionStep*(DefaultTargetPrecision-pHat), DefaultDeltaMin, DefaultDeltaMax)
			batchCount = 0
			posW = 0
			negW = 0
		}
	}

	_, err := conn.ExecContext(ctx,
		`UPDATE agents SET delta_tau = ?, verdict_batch_count = ?, verdict_total_count = ?,
		                   verdict_pos_weight = ?, verdict_neg_weight = ?
		 WHERE agent_id = ?`,
		delta, batchCount, totalCount, posW, negW, agentID)
	return err
}

func (s *Store) effectiveTauTx(ctx context.Context, conn *sql.Conn, agentID string) float64 {
	var delta float64
	if conn.QueryRowContext(ctx, "SELECT delta_tau FROM agents WHERE agent_id = ?", agentID).Scan(&delta) != nil {
		return DefaultTauFloor
	}
	return Clamp(DefaultTauFloor+delta, DefaultTauMin, DefaultTauMax)
}

// BoardSearch implements SFP/0.3 §9.2 #18 (explicit escape hatch + deduplicated LATE_DISCOVERY).
func (s *Store) BoardSearch(ctx context.Context, req BoardSearchRequest) (*BoardSearchResult, error) {
	if req.Limit <= 0 {
		req.Limit = 25
	}
	var res BoardSearchResult
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		q := `SELECT post_id, version, material_version, thread_id, parent_post_id, job_id, root_job_id, author_id,
		             kind, pinned, summary, body, tags_json, scope_files_json, scope_symbols_json,
		             mentions_json, artifact_refs_json, urgency_hint, blast_radius, material, created_at, updated_at
		      FROM posts WHERE kind != ?`
		args := []any{KindPresenceAnnounce}
		if req.ThreadID != "" {
			q += " AND thread_id = ?"
			args = append(args, req.ThreadID)
		}
		if req.JobID != "" {
			q += " AND job_id = ?"
			args = append(args, req.JobID)
		}
		if req.RootJobID != "" {
			q += " AND root_job_id = ?"
			args = append(args, req.RootJobID)
		}
		if req.Kind != "" {
			q += " AND kind = ?"
			args = append(args, req.Kind)
		}
		if strings.TrimSpace(req.Query) != "" {
			like := "%" + strings.ToLower(strings.TrimSpace(req.Query)) + "%"
			q += " AND (LOWER(summary) LIKE ? OR LOWER(body) LIKE ? OR LOWER(scope_symbols_json) LIKE ?)"
			args = append(args, like, like, like)
		}
		q += " ORDER BY created_at DESC LIMIT ?"
		args = append(args, req.Limit*2)

		rows, err := conn.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		var posts []BoardPost
		for rows.Next() {
			p, err := scanPost(rows)
			if err != nil {
				rows.Close()
				return err
			}
			if len(req.Tags) > 0 && !anyStringOverlap(p.Tags, req.Tags) {
				continue
			}
			if len(req.ScopeFiles) > 0 && !hasFileOverlap(p.ScopeFiles, req.ScopeFiles) {
				continue
			}
			posts = append(posts, p)
			if len(posts) >= req.Limit {
				break
			}
		}
		rows.Close()
		res.Posts = posts

		// Deduplicated LATE_DISCOVERY detection (at most ONE -0.04 step per board_search call!).
		if req.AgentID != "" && len(posts) > 0 {
			agent, err := loadAgentTx(ctx, conn, req.AgentID)
			if err == nil {
				regTime := ParseTime(agent.RegisteredAt)
				nowStr := FormatTime(s.Now())
				newLate := 0
				for _, p := range posts {
					if p.AuthorID == req.AgentID || ParseTime(p.CreatedAt).Before(regTime) {
						continue
					}
					var delivered int
					_ = conn.QueryRowContext(ctx,
						"SELECT COUNT(*) FROM inbox_items WHERE recipient_id = ? AND post_id = ?",
						req.AgentID, p.PostID).Scan(&delivered)
					if delivered > 0 {
						continue
					}
					r, err := conn.ExecContext(ctx,
						"INSERT OR IGNORE INTO late_discoveries (agent_id, post_id, created_at) VALUES (?, ?, ?)",
						req.AgentID, p.PostID, nowStr)
					if err == nil {
						if n, _ := r.RowsAffected(); n > 0 {
							newLate++
						}
					}
				}
				if newLate > 0 {
					res.LateDiscoveries = newLate
					var delta float64
					if conn.QueryRowContext(ctx, "SELECT delta_tau FROM agents WHERE agent_id = ?", req.AgentID).Scan(&delta) == nil {
						delta = Clamp(delta-0.04, DefaultDeltaMin, DefaultDeltaMax)
						_, _ = conn.ExecContext(ctx, "UPDATE agents SET delta_tau = ? WHERE agent_id = ?", delta, req.AgentID)
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &res, nil
}

func (s *Store) buildRoutineNudgeTx(ctx context.Context, conn *sql.Conn, agentID string) (int, string) {
	rows, err := conn.QueryContext(ctx,
		`SELECT event_type, summary, action_hint, relevance FROM inbox_items
		 WHERE recipient_id = ? AND lane = ? AND acked_at = ''
		 ORDER BY relevance DESC, inbox_seq DESC LIMIT 5`,
		agentID, LaneRoutine)
	if err != nil {
		return 0, ""
	}
	defer rows.Close()
	type nudgeRow struct {
		ev, sum, hint string
		rel           float64
	}
	var items []nudgeRow
	topRel := 0.0
	for rows.Next() {
		var r nudgeRow
		if rows.Scan(&r.ev, &r.sum, &r.hint, &r.rel) == nil {
			if r.rel > topRel {
				topRel = r.rel
			}
			items = append(items, r)
		}
	}
	if len(items) == 0 {
		return 0, ""
	}
	total := countUnreadLaneTx(ctx, conn, agentID, LaneRoutine)

	// Enforce SFP/0.3 §7.4 compact nudge budget: <= 45 approx tokens (<= 180 bytes)!
	const maxBytes = 180
	prefix := fmt.Sprintf("[For You: %d updates (top %.2f) — ", total, topRel)
	suffix := ". Call feed_pull() when ready.]"
	budget := maxBytes - len(prefix) - len(suffix)
	if budget < 20 {
		return total, fmt.Sprintf("[For You: %d updates (top %.2f). Call feed_pull() when ready.]", total, topRel)
	}

	var parts []string
	used := 0
	for i, it := range items {
		sum := strings.TrimSpace(it.sum)
		if len(sum) > 36 {
			sum = sum[:33] + "..."
		}
		part := fmt.Sprintf("(%d) %s: %s [%s]", i+1, it.ev, sum, it.hint)
		sep := 0
		if len(parts) > 0 {
			sep = 2 // "; "
		}
		if used+sep+len(part) <= budget {
			parts = append(parts, part)
			used += sep + len(part)
		} else if len(parts) == 0 {
			// Fit at least the top item within the 45-token cap.
			avail := budget - len(fmt.Sprintf("(1) %s:  [%s]", it.ev, it.hint))
			if avail > 6 && len(sum) > avail {
				sum = sum[:avail-3] + "..."
				parts = append(parts, fmt.Sprintf("(1) %s: %s [%s]", it.ev, sum, it.hint))
			}
			break
		} else {
			break
		}
	}
	if len(parts) == 0 {
		return total, fmt.Sprintf("[For You: %d updates (top %.2f). Call feed_pull() when ready.]", total, topRel)
	}
	return total, prefix + strings.Join(parts, "; ") + suffix
}

func countUnreadLaneTx(ctx context.Context, conn *sql.Conn, agentID, lane string) int {
	var c int
	_ = conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM inbox_items WHERE recipient_id = ? AND lane = ? AND acked_at = ''",
		agentID, lane).Scan(&c)
	return c
}

func anyStringOverlap(a, b []string) bool {
	set := make(map[string]bool)
	for _, s := range b {
		set[strings.ToLower(s)] = true
	}
	for _, s := range a {
		if set[strings.ToLower(s)] {
			return true
		}
	}
	return false
}

func scanInboxItem(sc rowScanner) (InboxItem, error) {
	var (
		it       InboxItem
		optsJSON string
		critInt  int
	)
	err := sc.Scan(
		&it.InboxID, &it.InboxSeq, &it.RecipientID, &it.Lane, &it.PostID, &it.PostVersion,
		&it.JobID, &it.JobSeq, &it.QuestionID, &it.EventType, &it.Relevance, &it.ActionHint,
		&it.Reason, &it.Summary, &it.Body, &optsJSON, &critInt, &it.DeliveryMode, &it.DeliveredAt, &it.AckedAt,
		&it.CreatedAt, &it.ExpiresAt,
	)
	if err != nil {
		return it, err
	}
	it.Critical = critInt != 0
	_ = json.Unmarshal([]byte(optsJSON), &it.Options)
	return it, nil
}
