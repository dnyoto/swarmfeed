package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	SwarmHealthOK             = "ok"
	SwarmHealthMissing        = "missing"
	SwarmHealthDirNotWritable = "dir_not_writable"
	SwarmHealthSchemaTooNew   = "schema_too_new"
	SwarmHealthError          = "error"

	defaultSnapshotReadTimeout = 2 * time.Second
	defaultSnapshotMaxDoneJobs = 200
	defaultSnapshotMaxPosts    = 100
	defaultSnapshotMaxEvents   = 100
	defaultSnapshotMaxClosedQ  = 50
	detailMaxEvents            = 500
	detailMaxQuestions         = 200
	detailMaxChildJobs         = 200
	detailMaxEpisodes          = 100
	detailMaxLinkedPosts       = 100
)

// SwarmStatSig captures file-level stat signatures for zero-side-effect stat-gated polling (D4).
type SwarmStatSig struct {
	DBExists   bool  `json:"db_exists"`
	DBSize     int64 `json:"db_size"`
	DBMtimeNS  int64 `json:"db_mtime_ns"`
	WALExists  bool  `json:"wal_exists"`
	WALSize    int64 `json:"wal_size"`
	WALMtimeNS int64 `json:"wal_mtime_ns"`
	SHMExists  bool  `json:"shm_exists"`
}

// StatSwarmFiles inspects swarm.db, swarm.db-wal, and swarm.db-shm without opening SQLite.
func StatSwarmFiles(dbPath string) SwarmStatSig {
	native := filepath.FromSlash(dbPath)
	var sig SwarmStatSig
	if st, err := os.Stat(native); err == nil && !st.IsDir() {
		sig.DBExists = true
		sig.DBSize = st.Size()
		sig.DBMtimeNS = st.ModTime().UTC().UnixNano()
	}
	if st, err := os.Stat(native + "-wal"); err == nil && !st.IsDir() {
		sig.WALExists = true
		sig.WALSize = st.Size()
		sig.WALMtimeNS = st.ModTime().UTC().UnixNano()
	}
	if st, err := os.Stat(native + "-shm"); err == nil && !st.IsDir() {
		sig.SHMExists = true
	}
	return sig
}

// CanUseImmutableFastPath returns true ONLY when swarm.db exists and both -wal and -shm are absent.
// Enforces the verified G0-1b gate so immutable=1 can never read stale uncheckpointed WAL data.
func CanUseImmutableFastPath(sig SwarmStatSig) bool {
	return sig.DBExists && !sig.WALExists && !sig.SHMExists
}

// AgentHeartbeatSample caches minimal per-agent liveness info for wall-clock heartbeat_stale checks.
type AgentHeartbeatSample struct {
	AgentID       string `json:"-"`
	Status        string `json:"-"`
	LastHeartbeat string `json:"-"`
}

// SwarmOverviewItem summarizes one workspace for the All Swarms Overview card.
type SwarmOverviewItem struct {
	ID                   string                 `json:"id"`
	Name                 string                 `json:"name"`
	WorkspaceRoot        string                 `json:"workspace_root"`
	SwarmHome            string                 `json:"swarm_home"`
	DBPath               string                 `json:"db_path"`
	Health               string                 `json:"health"`
	HealthMessage        string                 `json:"health_message,omitempty"`
	SchemaVersion        int                    `json:"schema_version,omitempty"`
	LeaseTTLMs           int                    `json:"lease_ttl_ms,omitempty"`
	AgentsTotal          int                    `json:"agents_total"`
	AgentsOnline         int                    `json:"agents_online"`
	AgentsStaleHeartbeat int                    `json:"agents_stale_heartbeat"`
	JobsActive           int                    `json:"jobs_active"`
	JobsNeedingInput     int                    `json:"jobs_needing_input"`
	OpenQuestions        int                    `json:"open_questions"`
	ActiveLocks          int                    `json:"active_locks"`
	LastActivityAt       string                 `json:"last_activity_at,omitempty"`
	UsedImmutableRead    bool                   `json:"-"`
	StatSig              SwarmStatSig           `json:"-"`
	AgentSamples         []AgentHeartbeatSample `json:"-"`
	LockExpiresAt        []string               `json:"-"`
}

// ApplyOverviewWallClock re-evaluates wall-clock heartbeat_stale and active lock counts without opening SQLite (N4/R1).
func ApplyOverviewWallClock(item *SwarmOverviewItem, now time.Time) bool {
	if item == nil || item.Health != SwarmHealthOK {
		return false
	}
	ttlMs := item.LeaseTTLMs
	if ttlMs <= 0 {
		ttlMs = DefaultLeaseTTLMs
	}
	cutoff := now.Add(-time.Duration(ttlMs) * time.Millisecond)
	stale := 0
	for _, a := range item.AgentSamples {
		if a.Status == StatusOnline {
			hb := ParseTime(a.LastHeartbeat)
			if hb.IsZero() || hb.Before(cutoff) {
				stale++
			}
		}
	}
	activeLocks := 0
	for _, exp := range item.LockExpiresAt {
		if ParseTime(exp).After(now) {
			activeLocks++
		}
	}
	changed := stale != item.AgentsStaleHeartbeat || activeLocks != item.ActiveLocks
	item.AgentsStaleHeartbeat = stale
	item.ActiveLocks = activeLocks
	return changed
}

// UIAgent is the read-only dashboard projection of an agent.
// Intentionally omits raw resume_handle.session_ref from JSON while keeping it in unexported fields for backend observers.
type UIAgent struct {
	ID                  string             `json:"id"`
	AgentID             string             `json:"agent_id"`
	Profile             string             `json:"profile"`
	SessionID           string             `json:"session_id"`
	AgentTier           string             `json:"agent_tier"`
	ParentAgentID       string             `json:"parent_agent_id,omitempty"`
	Status              string             `json:"status"`
	EffectiveStatus     string             `json:"effective_status"`
	HeartbeatStale      bool               `json:"heartbeat_stale"`
	TrustTier           string             `json:"trust_tier"`
	WorkspaceRoot       string             `json:"workspace_root,omitempty"`
	Model               ModelInfo          `json:"model"`
	CLIHarness          string             `json:"cli_harness"`
	WakeMode            string             `json:"wake_mode"`
	HasResumeHandle     bool               `json:"has_resume_handle"`
	ResumeHarness       string             `json:"resume_harness,omitempty"`
	SessionRefSource    string             `json:"session_ref_source,omitempty"`
	CLIPID              int                `json:"cli_pid,omitempty"`
	CLIStartedAtNS      int64              `json:"cli_started_at_ns,omitempty"`
	SentinelPID         int                `json:"sentinel_pid,omitempty"`
	SentinelStartedAtNS int64              `json:"sentinel_started_at_ns,omitempty"`
	LogonSessionID      string             `json:"logon_session_id,omitempty"`
	ShutdownReason      string             `json:"shutdown_reason,omitempty"`
	Role                RoleSpec           `json:"role"`
	Fingerprint         ContextFingerprint `json:"fingerprint"`
	Capacity            CapacityInfo       `json:"capacity"`
	DeltaTau            float64            `json:"delta_tau"`
	VerdictTotalCount   int                `json:"verdict_total_count"`
	RegisteredAt        string             `json:"registered_at"`
	LastHeartbeat       string             `json:"last_heartbeat"`
	LastActivity        string             `json:"last_activity,omitempty"`
	Redacted            bool               `json:"redacted,omitempty"`

	// Unexported raw handle retained strictly in Go RAM for Phase 2 backend sub-agent observers (never serialized to UI JSON).
	RawResumeHandle *ResumeHandle `json:"-"`
}

// UIJob is the read-only dashboard projection of a job (intentionally omits lease_id).
type UIJob struct {
	ID                   string    `json:"id"`
	JobID                string    `json:"job_id"`
	ParentJobID          string    `json:"parent_job_id,omitempty"`
	RootJobID            string    `json:"root_job_id"`
	OriginProfile        string    `json:"origin_profile"`
	OriginSessionID      string    `json:"origin_session_id"`
	OriginAgentID        string    `json:"origin_agent_id"`
	OwnerAgentID         string    `json:"owner_agent_id,omitempty"`
	FencingToken         int64     `json:"fencing_token"`
	LeaseExpiresAt       string    `json:"lease_expires_at,omitempty"`
	ClaimExpiresAt       string    `json:"claim_expires_at,omitempty"`
	BidDeadlineAt        string    `json:"bid_deadline_at,omitempty"`
	TriageRound          int       `json:"triage_round"`
	Prompt               string    `json:"prompt"`
	IntentTags           []string  `json:"intent_tags"`
	RequiredCapabilities []string  `json:"required_capabilities"`
	MinTrustTier         string    `json:"min_trust_tier"`
	DependsOnJobIDs      []string  `json:"depends_on_job_ids"`
	ContextRefs          []string  `json:"context_refs"`
	ExplicitTarget       string    `json:"explicit_target,omitempty"`
	ComplexityHint       string    `json:"complexity_hint"`
	WorkspaceMode        string    `json:"workspace_mode"`
	Status               string    `json:"status"`
	ResultSummary        string    `json:"result_summary,omitempty"`
	ArtifactRefs         []string  `json:"artifact_refs"`
	MergeRef             *MergeRef `json:"merge_ref,omitempty"`
	HandoffCount         int       `json:"handoff_count"`
	StalledNotified      bool      `json:"stalled_notified"`
	LastMilestoneAt      string    `json:"last_milestone_at,omitempty"`
	TestsResult          string    `json:"tests_result,omitempty"`
	CreatedAt            string    `json:"created_at"`
	UpdatedAt            string    `json:"updated_at"`
	Redacted             bool      `json:"redacted,omitempty"`
}

type UIJobBid struct {
	ID                   string   `json:"id"`
	JobID                string   `json:"job_id"`
	TriageRound          int      `json:"triage_round"`
	AgentID              string   `json:"agent_id"`
	Stance               string   `json:"stance"`
	Confidence           float64  `json:"confidence"`
	ProposedMode         string   `json:"proposed_mode,omitempty"`
	NeededCoSpecialities []string `json:"needed_co_specialities"`
	Rationale            string   `json:"rationale,omitempty"`
	EstimatedSteps       int      `json:"estimated_steps,omitempty"`
	DeferTo              string   `json:"defer_to,omitempty"`
	CreatedAt            string   `json:"created_at,omitempty"`
	Redacted             bool     `json:"redacted,omitempty"`
}

type UIJobEvent struct {
	ID          int64  `json:"id"`
	JobID       string `json:"job_id"`
	JobSeq      int64  `json:"job_seq"`
	EventType   string `json:"event_type"`
	ActorID     string `json:"actor_id,omitempty"`
	PayloadJSON string `json:"payload_json"`
	CreatedAt   string `json:"created_at"`
	Redacted    bool   `json:"redacted,omitempty"`
}

type UIJobQuestion struct {
	ID                string   `json:"id"`
	QuestionID        string   `json:"question_id"`
	JobID             string   `json:"job_id"`
	AskedBy           string   `json:"asked_by"`
	Prompt            string   `json:"prompt"`
	Options           []string `json:"options"`
	Status            string   `json:"status"`
	Answer            string   `json:"answer,omitempty"`
	AnsweredBySession string   `json:"answered_by_session,omitempty"`
	CreatedAt         string   `json:"created_at"`
	ResolvedAt        string   `json:"resolved_at,omitempty"`
	Redacted          bool     `json:"redacted,omitempty"`
}

type UIBoardPost struct {
	ID              string   `json:"id"`
	PostID          string   `json:"post_id"`
	Version         int      `json:"version"`
	MaterialVersion int      `json:"material_version"`
	ThreadID        string   `json:"thread_id"`
	ParentPostID    string   `json:"parent_post_id,omitempty"`
	JobID           string   `json:"job_id,omitempty"`
	RootJobID       string   `json:"root_job_id,omitempty"`
	AuthorID        string   `json:"author_id"`
	Kind            string   `json:"kind"`
	Pinned          bool     `json:"pinned"`
	Summary         string   `json:"summary"`
	Body            string   `json:"body"`
	Tags            []string `json:"tags"`
	ScopeFiles      []string `json:"scope_files"`
	ScopeSymbols    []string `json:"scope_symbols"`
	Mentions        []string `json:"mentions"`
	ArtifactRefs    []string `json:"artifact_refs"`
	UrgencyHint     string   `json:"urgency_hint"`
	BlastRadius     string   `json:"blast_radius,omitempty"`
	Material        bool     `json:"material,omitempty"`
	CreatedAt       string   `json:"created_at"`
	UpdatedAt       string   `json:"updated_at"`
	Redacted        bool     `json:"redacted,omitempty"`
}

type UIInboxItem struct {
	ID           string   `json:"id"`
	InboxID      string   `json:"inbox_id"`
	InboxSeq     int64    `json:"inbox_seq"`
	RecipientID  string   `json:"recipient_id"`
	Lane         string   `json:"lane"`
	PostID       string   `json:"post_id,omitempty"`
	PostVersion  int      `json:"post_version,omitempty"`
	JobID        string   `json:"job_id,omitempty"`
	JobSeq       int64    `json:"job_seq,omitempty"`
	QuestionID   string   `json:"question_id,omitempty"`
	EventType    string   `json:"event_type,omitempty"`
	Relevance    float64  `json:"relevance"`
	ActionHint   string   `json:"action_hint,omitempty"`
	Reason       string   `json:"reason,omitempty"`
	Summary      string   `json:"summary,omitempty"`
	Body         string   `json:"body,omitempty"`
	Options      []string `json:"options"`
	Critical     bool     `json:"critical"`
	DeliveryMode string   `json:"delivery_mode,omitempty"`
	DeliveredAt  string   `json:"delivered_at,omitempty"`
	AckedAt      string   `json:"acked_at,omitempty"`
	CreatedAt    string   `json:"created_at"`
	ExpiresAt    string   `json:"expires_at,omitempty"`
	Redacted     bool     `json:"redacted,omitempty"`
}

type UIFileLock struct {
	ID            string `json:"id"`
	WorktreeRoot  string `json:"worktree_root"`
	ConflictKey   string `json:"conflict_key"`
	RepoPath      string `json:"repo_path"`
	HolderAgentID string `json:"holder_agent_id"`
	ExpiresAt     string `json:"expires_at"`
	CreatedAt     string `json:"created_at"`
}

type UISweeperLease struct {
	HolderID           string `json:"holder_id"`
	ExpiresAt          string `json:"expires_at"`
	RecoveryGraceUntil string `json:"recovery_grace_until,omitempty"`
	UpdatedAt          string `json:"updated_at"`
}

// UIRecoveryLaunch intentionally omits the raw single-use trampoline token so it is never leaked to the UI.
type UIRecoveryLaunch struct {
	ID         string `json:"id"`
	AgentID    string `json:"agent_id"`
	Harness    string `json:"harness"`
	Mode       string `json:"mode"`
	CreatedAt  string `json:"created_at"`
	ExpiresAt  string `json:"expires_at"`
	ConsumedAt string `json:"consumed_at,omitempty"`
}

type UIClassifierSummary struct {
	Calls1h        int     `json:"calls_1h"`
	InputTokens1h  int64   `json:"input_tokens_1h"`
	OutputTokens1h int64   `json:"output_tokens_1h"`
	CostUSD1h      float64 `json:"cost_usd_1h"`
	Calls24h       int     `json:"calls_24h"`
	CostUSD24h     float64 `json:"cost_usd_24h"`
	MaxUSDPerHour  float64 `json:"max_usd_per_hour"`
}

type UIRateStats struct {
	UrgentEscalations1h  int `json:"urgent_escalations_1h"`
	PostRateCount1h      int `json:"post_rate_count_1h"`
	LateDiscoveriesTotal int `json:"late_discoveries_total"`
}

type UICoordinationEpisode struct {
	ID                string   `json:"id"`
	EpisodeID         string   `json:"episode_id"`
	JobID             string   `json:"job_id"`
	AgentID           string   `json:"agent_id"`
	ModelName         string   `json:"model_name,omitempty"`
	Tags              []string `json:"tags"`
	HadModelBid       bool     `json:"had_model_bid"`
	ClaimedConfidence float64  `json:"claimed_confidence"`
	TestsResult       string   `json:"tests_result,omitempty"`
	HandoffCount      int      `json:"handoff_count"`
	HumanAccepted     bool     `json:"human_accepted"`
	OverrideScore     *float64 `json:"override_score,omitempty"`
	OutcomeScore      float64  `json:"outcome_score"`
	FinalStatus       string   `json:"final_status"`
	Note              string   `json:"note,omitempty"`
	CreatedAt         string   `json:"created_at"`
	Redacted          bool     `json:"redacted,omitempty"`
}

// UISnapshot is a consistent read-only point-in-time snapshot of one SwarmFeed database.
type UISnapshot struct {
	SwarmID             string              `json:"swarm_id"`
	Name                string              `json:"name"`
	WorkspaceRoot       string              `json:"workspace_root"`
	SwarmHome           string              `json:"swarm_home"`
	SchemaVersion       int                 `json:"schema_version"`
	Health              string              `json:"health"`
	HealthMessage       string              `json:"health_message,omitempty"`
	LeaseTTLMs          int                 `json:"lease_ttl_ms"`
	Agents              []UIAgent           `json:"agents"`
	Jobs                []UIJob             `json:"jobs"`
	Bids                []UIJobBid          `json:"bids"`
	RecentEvents        []UIJobEvent        `json:"recent_events"`
	Questions           []UIJobQuestion     `json:"questions"`
	Posts               []UIBoardPost       `json:"posts"`
	Locks               []UIFileLock        `json:"locks"`
	Sweeper             *UISweeperLease     `json:"sweeper,omitempty"`
	PendingRecoveries   []UIRecoveryLaunch  `json:"pending_recoveries"`
	Classifier          UIClassifierSummary `json:"classifier"`
	Rates               UIRateStats         `json:"rates"`
	ServerTime          string              `json:"server_time"`
	SnapshotGeneratedAt string              `json:"snapshot_generated_at"`
	SemanticHash        string              `json:"semantic_hash"`

	UsedImmutableRead bool               `json:"-"`
	StatSig           SwarmStatSig       `json:"-"`
	rawLocks          []UIFileLock       // retained for wall-clock re-evaluation without SQLite re-read
	rawRecoveries     []UIRecoveryLaunch // retained for wall-clock expiry filtering without SQLite re-read
}

type UIJobDetail struct {
	ServerTime     string                  `json:"server_time"`
	Job            UIJob                   `json:"job"`
	Bids           []UIJobBid              `json:"bids"`
	Events         []UIJobEvent            `json:"events"`
	Questions      []UIJobQuestion         `json:"questions"`
	LinkedPosts    []UIBoardPost           `json:"linked_posts"`
	ChildJobs      []UIJob                 `json:"child_jobs"`
	DependencyJobs []UIJob                 `json:"dependency_jobs"`
	Episodes       []UICoordinationEpisode `json:"episodes"`
}

type UIAgentInboxPage struct {
	ServerTime      string        `json:"server_time"`
	AgentID         string        `json:"agent_id"`
	Items           []UIInboxItem `json:"items"`
	NextCursor      string        `json:"next_cursor,omitempty"`
	LateDiscoveries int           `json:"late_discoveries"`
}

type UIPostsPage struct {
	ServerTime string        `json:"server_time"`
	Posts      []UIBoardPost `json:"posts"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

type postsCursorPayload struct {
	CreatedAt string `json:"t"`
	PostID    string `json:"id"`
}

type inboxCursorPayload struct {
	Seq int64 `json:"seq"`
}

func encodeOpaqueCursor(v any) string {
	b, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeOpaqueCursor(raw string, out any) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return NewProtoErr(400, "INVALID_CURSOR", "malformed cursor encoding")
	}
	if err := json.Unmarshal(b, out); err != nil {
		return NewProtoErr(400, "INVALID_CURSOR", "malformed cursor payload")
	}
	return nil
}

func clampPageLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	if limit > 100 {
		return 100
	}
	return limit
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

// ReadSwarmOverviewItem reads a lightweight overview card for one swarm entry strictly read-only.
// P1 fix: each read attempt writes into a fresh local struct and only commits on success, so
// immutable->WAL-safe fallback retries can never double counts or duplicate samples.
func ReadSwarmOverviewItem(ctx context.Context, entry SwarmRegistryEntry, now time.Time) SwarmOverviewItem {
	if now.IsZero() {
		now = NowUTC()
	}
	cfg, _ := LoadConfig(filepath.FromSlash(entry.SwarmHome))
	leaseTTL := cfg.LeaseTTLMs
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTLMs
	}

	base := SwarmOverviewItem{
		ID:            entry.ID,
		Name:          entry.Name,
		WorkspaceRoot: entry.WorkspaceRoot,
		SwarmHome:     entry.SwarmHome,
		DBPath:        entry.DBPath,
		Health:        SwarmHealthOK,
		LeaseTTLMs:    leaseTTL,
	}
	var committed SwarmOverviewItem
	var hasCommitted bool

	schemaVer, health, healthMsg, usedImmutable, sig, _ := withReadOnlyUIQuery(ctx, entry.DBPath, func(qctx context.Context, conn *sql.Conn, ver int) error {
		attempt := base
		attempt.AgentSamples = nil
		attempt.LockExpiresAt = nil

		// Agents summary + heartbeat samples.
		rows, err := conn.QueryContext(qctx, "SELECT agent_id, status, last_heartbeat, last_activity FROM agents ORDER BY agent_id ASC")
		if err != nil {
			return err
		}
		for rows.Next() {
			var aid, st, hb, act string
			if err := rows.Scan(&aid, &st, &hb, &act); err != nil {
				rows.Close()
				return err
			}
			attempt.AgentsTotal++
			if st == StatusOnline {
				attempt.AgentsOnline++
			}
			attempt.AgentSamples = append(attempt.AgentSamples, AgentHeartbeatSample{
				AgentID: aid, Status: st, LastHeartbeat: hb,
			})
			if act > attempt.LastActivityAt {
				attempt.LastActivityAt = act
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		// Active jobs & jobs needing input.
		jRows, err := conn.QueryContext(qctx, "SELECT status, updated_at FROM jobs")
		if err != nil {
			return err
		}
		for jRows.Next() {
			var st, upd string
			if err := jRows.Scan(&st, &upd); err != nil {
				jRows.Close()
				return err
			}
			if !IsTerminalJobStatus(st) {
				attempt.JobsActive++
			}
			if st == JobAwaitingRecoveryConfirm || st == JobBlocked {
				attempt.JobsNeedingInput++
			}
			if upd > attempt.LastActivityAt {
				attempt.LastActivityAt = upd
			}
		}
		if err := jRows.Err(); err != nil {
			jRows.Close()
			return err
		}
		jRows.Close()

		// Open questions count.
		if err := conn.QueryRowContext(qctx, "SELECT COUNT(*) FROM job_questions WHERE status = 'OPEN'").Scan(&attempt.OpenQuestions); err != nil {
			return err
		}

		// Latest post timestamp.
		var latestPost sql.NullString
		if err := conn.QueryRowContext(qctx, "SELECT MAX(updated_at) FROM posts").Scan(&latestPost); err != nil {
			return err
		}
		if latestPost.Valid && latestPost.String > attempt.LastActivityAt {
			attempt.LastActivityAt = latestPost.String
		}

		// File locks expiration timestamps for wall-clock active lock count.
		lRows, err := conn.QueryContext(qctx, "SELECT expires_at FROM file_locks")
		if err != nil {
			return err
		}
		for lRows.Next() {
			var exp string
			if err := lRows.Scan(&exp); err != nil {
				lRows.Close()
				return err
			}
			attempt.LockExpiresAt = append(attempt.LockExpiresAt, exp)
		}
		if err := lRows.Err(); err != nil {
			lRows.Close()
			return err
		}
		lRows.Close()

		committed = attempt
		hasCommitted = true
		return nil
	})

	item := base
	if hasCommitted && health == SwarmHealthOK {
		item = committed
	}
	item.SchemaVersion = schemaVer
	item.Health = health
	item.HealthMessage = healthMsg
	item.UsedImmutableRead = usedImmutable
	item.StatSig = sig
	if item.Health == SwarmHealthOK {
		ApplyOverviewWallClock(&item, now)
	}
	return item
}

// ReadSwarmSnapshot reads a bounded, consistent, cross-version (v1/v2/v3+) read-only snapshot.
// Known workspace health states (missing, schema_too_new, dir_not_writable, error) are returned
// cleanly in snap.Health with empty non-nil slices and a nil Go error so callers can render status cards.
func ReadSwarmSnapshot(ctx context.Context, entry SwarmRegistryEntry, now time.Time) (*UISnapshot, error) {
	if now.IsZero() {
		now = NowUTC()
	}
	cfg, _ := LoadConfig(filepath.FromSlash(entry.SwarmHome))
	leaseTTL := cfg.LeaseTTLMs
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTLMs
	}
	nowStr := FormatTime(now)
	emptySnap := func() *UISnapshot {
		return &UISnapshot{
			SwarmID:             entry.ID,
			Name:                entry.Name,
			WorkspaceRoot:       entry.WorkspaceRoot,
			SwarmHome:           entry.SwarmHome,
			Health:              SwarmHealthOK,
			LeaseTTLMs:          leaseTTL,
			Agents:              []UIAgent{},
			Jobs:                []UIJob{},
			Bids:                []UIJobBid{},
			RecentEvents:        []UIJobEvent{},
			Questions:           []UIJobQuestion{},
			Posts:               []UIBoardPost{},
			Locks:               []UIFileLock{},
			PendingRecoveries:   []UIRecoveryLaunch{},
			ServerTime:          nowStr,
			SnapshotGeneratedAt: nowStr,
			Classifier:          UIClassifierSummary{MaxUSDPerHour: cfg.MaxUSDPerHour},
		}
	}

	var committed *UISnapshot
	schemaVer, health, healthMsg, usedImmutable, sig, _ := withReadOnlyUIQuery(ctx, entry.DBPath, func(qctx context.Context, conn *sql.Conn, ver int) error {
		attempt := emptySnap()
		var err error
		attempt.Agents, err = readUIAgentsTx(qctx, conn, ver)
		if err != nil {
			return err
		}
		attempt.Jobs, err = readUIJobsTx(qctx, conn, defaultSnapshotMaxDoneJobs)
		if err != nil {
			return err
		}
		jobIDs := make([]string, 0, len(attempt.Jobs))
		for _, j := range attempt.Jobs {
			jobIDs = append(jobIDs, j.JobID)
		}
		attempt.Bids, err = readUIBidsForJobsTx(qctx, conn, jobIDs)
		if err != nil {
			return err
		}
		attempt.RecentEvents, err = readUIRecentEventsTx(qctx, conn, defaultSnapshotMaxEvents)
		if err != nil {
			return err
		}
		attempt.Questions, err = readUIQuestionsTx(qctx, conn, defaultSnapshotMaxClosedQ)
		if err != nil {
			return err
		}
		attempt.Posts, err = readUIPostsTx(qctx, conn, ver, "", "", "", "", "", defaultSnapshotMaxPosts)
		if err != nil {
			return err
		}
		attempt.rawLocks, err = readUILocksTx(qctx, conn)
		if err != nil {
			return err
		}
		attempt.Sweeper, err = readUISweeperTx(qctx, conn, ver)
		if err != nil {
			return err
		}
		if ver >= 3 {
			attempt.rawRecoveries, err = readUIRecoveryLaunchesTx(qctx, conn)
			if err != nil {
				return err
			}
		}
		attempt.Classifier, err = readUIClassifierSummaryTx(qctx, conn, now, cfg.MaxUSDPerHour)
		if err != nil {
			return err
		}
		attempt.Rates = readUIRateStatsTx(qctx, conn, now)
		committed = attempt
		return nil
	})

	snap := emptySnap()
	if committed != nil && health == SwarmHealthOK {
		snap = committed
	}
	snap.SchemaVersion = schemaVer
	snap.Health = health
	snap.HealthMessage = healthMsg
	snap.UsedImmutableRead = usedImmutable
	snap.StatSig = sig

	if snap.Health == SwarmHealthOK {
		EvaluateSnapshotWallClock(snap, now)
	} else {
		snap.SemanticHash = ComputeSnapshotSemanticHash(snap)
	}
	return snap, nil
}

// EvaluateSnapshotWallClock re-evaluates all wall-clock-derived snapshot state (heartbeat_stale,
// expired file_locks, expired pending_recoveries) and recomputes SemanticHash without touching SQLite (N4/R1).
// Returns true if the semantic hash changed.
func EvaluateSnapshotWallClock(snap *UISnapshot, now time.Time) bool {
	if snap == nil {
		return false
	}
	if now.IsZero() {
		now = NowUTC()
	}
	prevHash := snap.SemanticHash
	snap.ServerTime = FormatTime(now)

	ttlMs := snap.LeaseTTLMs
	if ttlMs <= 0 {
		ttlMs = DefaultLeaseTTLMs
	}
	cutoff := now.Add(-time.Duration(ttlMs) * time.Millisecond)

	for i := range snap.Agents {
		a := &snap.Agents[i]
		if a.Status == StatusOnline {
			hb := ParseTime(a.LastHeartbeat)
			a.HeartbeatStale = hb.IsZero() || hb.Before(cutoff)
		} else {
			a.HeartbeatStale = false
		}
		if a.HeartbeatStale {
			a.EffectiveStatus = "STALE_HEARTBEAT"
		} else {
			a.EffectiveStatus = a.Status
		}
	}

	// Filter active locks from wall clock (locks.go deletes expired rows lazily on next write).
	sourceLocks := snap.rawLocks
	if sourceLocks == nil {
		sourceLocks = snap.Locks
	}
	activeLocks := make([]UIFileLock, 0, len(sourceLocks))
	for _, l := range sourceLocks {
		if ParseTime(l.ExpiresAt).After(now) {
			activeLocks = append(activeLocks, l)
		}
	}
	snap.Locks = activeLocks

	// Filter pending recovery launches from wall clock so expired tokens vanish even on frozen DBs.
	sourceRec := snap.rawRecoveries
	if sourceRec == nil {
		sourceRec = snap.PendingRecoveries
	}
	activeRec := make([]UIRecoveryLaunch, 0, len(sourceRec))
	for _, r := range sourceRec {
		if r.ConsumedAt == "" && ParseTime(r.ExpiresAt).After(now) {
			activeRec = append(activeRec, r)
		}
	}
	snap.PendingRecoveries = activeRec

	newHash := ComputeSnapshotSemanticHash(snap)
	snap.SemanticHash = newHash
	return prevHash != "" && prevHash != newHash
}

// CloneForServe returns a shallow-plus-mutable-slice copy of UISnapshot that can be mutated
// safely by EvaluateSnapshotWallClock and response-level SemanticHash assignment without racing
// with any cached snapshot or concurrent HTTP marshalers (S1).
func (s *UISnapshot) CloneForServe() *UISnapshot {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Agents = make([]UIAgent, len(s.Agents))
	copy(cp.Agents, s.Agents)
	cp.Locks = make([]UIFileLock, len(s.Locks))
	copy(cp.Locks, s.Locks)
	cp.PendingRecoveries = make([]UIRecoveryLaunch, len(s.PendingRecoveries))
	copy(cp.PendingRecoveries, s.PendingRecoveries)
	return &cp
}

// TransformWallClockSources applies mutation callbacks to both served and unexported raw wall-clock slices
// (Locks/rawLocks and PendingRecoveries/rawRecoveries) so redaction survives subsequent EvaluateSnapshotWallClock ticks (H1).
func (s *UISnapshot) TransformWallClockSources(fnLock func(*UIFileLock), fnRec func(*UIRecoveryLaunch)) {
	if s == nil {
		return
	}
	if fnLock != nil {
		for i := range s.Locks {
			fnLock(&s.Locks[i])
		}
		for i := range s.rawLocks {
			fnLock(&s.rawLocks[i])
		}
	}
	if fnRec != nil {
		for i := range s.PendingRecoveries {
			fnRec(&s.PendingRecoveries[i])
		}
		for i := range s.rawRecoveries {
			fnRec(&s.rawRecoveries[i])
		}
	}
}

// ComputeSnapshotSemanticHash hashes the canonical snapshot excluding volatile heartbeat/lease/renewal timestamps (D3/N4/P2).
func ComputeSnapshotSemanticHash(snap *UISnapshot) string {
	if snap == nil {
		return ""
	}
	cp := *snap
	cp.ServerTime = ""
	cp.SnapshotGeneratedAt = ""
	cp.SemanticHash = ""

	if len(snap.Agents) > 0 {
		cp.Agents = make([]UIAgent, len(snap.Agents))
		for i, a := range snap.Agents {
			a.LastHeartbeat = ""
			a.LastActivity = ""
			a.Fingerprint.UpdatedAt = "" // P2: repeating same fingerprint_patch bumps updated_at without changing content
			cp.Agents[i] = a
		}
	}
	if len(snap.Jobs) > 0 {
		cp.Jobs = make([]UIJob, len(snap.Jobs))
		for i, j := range snap.Jobs {
			j.LeaseExpiresAt = ""
			j.UpdatedAt = "" // AgentHeartbeat bumps jobs.updated_at on every 15s CONFIRMED lease renewal
			cp.Jobs[i] = j
		}
	}
	if len(snap.Locks) > 0 {
		cp.Locks = make([]UIFileLock, len(snap.Locks))
		for i, l := range snap.Locks {
			l.ExpiresAt = "" // P2: same holder re-acquiring same lock bumps expires_at without changing ownership
			cp.Locks[i] = l
		}
	}
	if snap.Sweeper != nil {
		sw := *snap.Sweeper
		sw.ExpiresAt = ""
		sw.UpdatedAt = ""
		cp.Sweeper = &sw
	}

	b, _ := json.Marshal(cp)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// ReadJobDetail returns the bounded detail record for a single job strictly read-only.
func ReadJobDetail(ctx context.Context, dbPath, jobID string) (*UIJobDetail, error) {
	if strings.TrimSpace(jobID) == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "job_id is required")
	}
	var out UIJobDetail
	var found bool
	_, health, msg, _, _, err := withReadOnlyUIQuery(ctx, dbPath, func(qctx context.Context, conn *sql.Conn, ver int) error {
		attempt := UIJobDetail{
			ServerTime:     FormatTime(NowUTC()),
			Bids:           []UIJobBid{},
			Events:         []UIJobEvent{},
			Questions:      []UIJobQuestion{},
			LinkedPosts:    []UIBoardPost{},
			ChildJobs:      []UIJob{},
			DependencyJobs: []UIJob{},
			Episodes:       []UICoordinationEpisode{},
		}
		jobs, err := readUIJobsByWhereTx(qctx, conn, "WHERE job_id = ?", []any{jobID})
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			found = false
			return nil
		}
		attempt.Job = jobs[0]

		attempt.Bids, err = readUIBidsForJobsTx(qctx, conn, []string{jobID})
		if err != nil {
			return err
		}
		attempt.Events, err = readUIEventsForJobTx(qctx, conn, jobID, detailMaxEvents)
		if err != nil {
			return err
		}
		attempt.Questions, err = readUIQuestionsForJobTx(qctx, conn, jobID, detailMaxQuestions)
		if err != nil {
			return err
		}
		attempt.LinkedPosts, err = readUIPostsTx(qctx, conn, ver, "", jobID, "", "", "", detailMaxLinkedPosts)
		if err != nil {
			return err
		}
		attempt.ChildJobs, err = readUIJobsByWhereTx(qctx, conn,
			"WHERE parent_job_id = ? ORDER BY created_at ASC, job_id ASC LIMIT ?", []any{jobID, detailMaxChildJobs})
		if err != nil {
			return err
		}
		if len(attempt.Job.DependsOnJobIDs) > 0 {
			ph := make([]string, len(attempt.Job.DependsOnJobIDs))
			args := make([]any, len(attempt.Job.DependsOnJobIDs))
			for i, d := range attempt.Job.DependsOnJobIDs {
				ph[i] = "?"
				args[i] = d
			}
			attempt.DependencyJobs, err = readUIJobsByWhereTx(qctx, conn,
				"WHERE job_id IN ("+strings.Join(ph, ",")+") ORDER BY created_at ASC, job_id ASC", args)
			if err != nil {
				return err
			}
		}
		attempt.Episodes, err = readUIEpisodesForJobTx(qctx, conn, jobID, detailMaxEpisodes)
		if err != nil {
			return err
		}
		out = attempt
		found = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	if health != SwarmHealthOK {
		return nil, NewProtoErr(503, "SWARM_UNAVAILABLE", fmt.Sprintf("swarm %s: %s", health, msg))
	}
	if !found {
		return nil, NewProtoErr(404, "JOB_NOT_FOUND", jobID)
	}
	return &out, nil
}

// ReadAgentInbox returns opaque-cursor paginated "For You" inbox items for one agent strictly read-only.
func ReadAgentInbox(ctx context.Context, dbPath, agentID, lane, cursor string, limit int) (*UIAgentInboxPage, error) {
	limit = clampPageLimit(limit)
	var cur inboxCursorPayload
	if err := decodeOpaqueCursor(cursor, &cur); err != nil {
		return nil, err
	}

	var committed *UIAgentInboxPage
	_, health, msg, _, _, err := withReadOnlyUIQuery(ctx, dbPath, func(qctx context.Context, conn *sql.Conn, ver int) error {
		page := &UIAgentInboxPage{
			ServerTime: FormatTime(NowUTC()),
			AgentID:    agentID,
			Items:      []UIInboxItem{},
		}
		delivCol := "''"
		if ver >= 2 {
			delivCol = "delivery_mode"
		}
		q := fmt.Sprintf(`SELECT inbox_id, inbox_seq, recipient_id, lane, post_id, post_version, job_id, job_seq,
		                         question_id, event_type, relevance, action_hint, reason, summary, body,
		                         options_json, critical, %s, delivered_at, acked_at, created_at, expires_at
		                  FROM inbox_items WHERE recipient_id = ?`, delivCol)
		args := []any{agentID}
		if lane != "" {
			q += " AND lane = ?"
			args = append(args, strings.ToUpper(strings.TrimSpace(lane)))
		}
		if cur.Seq > 0 {
			q += " AND inbox_seq < ?"
			args = append(args, cur.Seq)
		}
		q += " ORDER BY inbox_seq DESC, inbox_id DESC LIMIT ?"
		args = append(args, limit+1)

		rows, err := conn.QueryContext(qctx, q, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var it UIInboxItem
			var optsJSON string
			var crit int
			if err := rows.Scan(
				&it.InboxID, &it.InboxSeq, &it.RecipientID, &it.Lane, &it.PostID, &it.PostVersion,
				&it.JobID, &it.JobSeq, &it.QuestionID, &it.EventType, &it.Relevance, &it.ActionHint,
				&it.Reason, &it.Summary, &it.Body, &optsJSON, &crit, &it.DeliveryMode,
				&it.DeliveredAt, &it.AckedAt, &it.CreatedAt, &it.ExpiresAt,
			); err != nil {
				return err
			}
			it.ID = it.InboxID
			it.Critical = crit != 0
			_ = json.Unmarshal([]byte(optsJSON), &it.Options)
			it.Options = nonNilStrings(it.Options)
			page.Items = append(page.Items, it)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(page.Items) > limit {
			page.Items = page.Items[:limit]
			page.NextCursor = encodeOpaqueCursor(inboxCursorPayload{Seq: page.Items[len(page.Items)-1].InboxSeq})
		}
		_ = conn.QueryRowContext(qctx, "SELECT COUNT(*) FROM late_discoveries WHERE agent_id = ?", agentID).Scan(&page.LateDiscoveries)
		committed = page
		return nil
	})
	if err != nil {
		return nil, err
	}
	if health != SwarmHealthOK {
		return nil, NewProtoErr(503, "SWARM_UNAVAILABLE", fmt.Sprintf("swarm %s: %s", health, msg))
	}
	return committed, nil
}

// ReadPostsPage returns keyset-paginated board posts using an opaque (created_at, post_id) cursor (P4).
func ReadPostsPage(ctx context.Context, dbPath, threadID, jobID, kind, cursor string, limit int) (*UIPostsPage, error) {
	limit = clampPageLimit(limit)
	var cur postsCursorPayload
	if err := decodeOpaqueCursor(cursor, &cur); err != nil {
		return nil, err
	}

	var committed *UIPostsPage
	_, health, msg, _, _, err := withReadOnlyUIQuery(ctx, dbPath, func(qctx context.Context, conn *sql.Conn, ver int) error {
		page := &UIPostsPage{
			ServerTime: FormatTime(NowUTC()),
			Posts:      []UIBoardPost{},
		}
		posts, err := readUIPostsTx(qctx, conn, ver, threadID, jobID, kind, cur.CreatedAt, cur.PostID, limit+1)
		if err != nil {
			return err
		}
		if len(posts) > limit {
			posts = posts[:limit]
			last := posts[len(posts)-1]
			page.NextCursor = encodeOpaqueCursor(postsCursorPayload{
				CreatedAt: last.CreatedAt,
				PostID:    last.PostID,
			})
		}
		page.Posts = posts
		committed = page
		return nil
	})
	if err != nil {
		return nil, err
	}
	if health != SwarmHealthOK {
		return nil, NewProtoErr(503, "SWARM_UNAVAILABLE", fmt.Sprintf("swarm %s: %s", health, msg))
	}
	return committed, nil
}

// --- Low-level Zero-Side-Effect Read-Only Execution (D4, G0-1b, P5) ---

func escapeSQLiteURIPath(slashPath string) string {
	// Per SQLite URI filename specification, '%', '?', and '#' must be percent-encoded.
	r := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23")
	return r.Replace(slashPath)
}

func withReadOnlyUIQuery(
	ctx context.Context,
	dbPath string,
	fn func(qctx context.Context, conn *sql.Conn, schemaVer int) error,
) (schemaVer int, health string, healthMsg string, usedImmutable bool, sig SwarmStatSig, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pre := StatSwarmFiles(dbPath)
	sig = pre
	if !pre.DBExists {
		return 0, SwarmHealthMissing, "swarm.db not found", false, pre, nil
	}

	// Optimistic immutable=1 fast path strictly when BOTH -wal and -shm are absent (G0-1b).
	if CanUseImmutableFastPath(pre) {
		ver, h, hmsg, immErr := runSingleReadQuery(ctx, dbPath, true, fn)
		post := StatSwarmFiles(dbPath)
		if h == SwarmHealthSchemaTooNew {
			return ver, h, hmsg, true, post, nil
		}
		if immErr == nil && post.DBExists && post.DBSize == pre.DBSize && post.DBMtimeNS == pre.DBMtimeNS && !post.WALExists && !post.SHMExists {
			return ver, SwarmHealthOK, "", true, post, nil
		}
		if ctx.Err() != nil {
			return ver, SwarmHealthError, ctx.Err().Error(), false, post, ctx.Err()
		}
		// Writer raced in or stat shifted -> fall through to WAL-safe standard mode=ro!
		sig = post
	}

	ver, h, hmsg, roErr := runSingleReadQuery(ctx, dbPath, false, fn)
	sig = StatSwarmFiles(dbPath)
	if h == SwarmHealthSchemaTooNew {
		return ver, h, hmsg, false, sig, nil
	}
	if roErr != nil {
		ch, cmsg := classifySQLiteReadErr(roErr)
		return ver, ch, cmsg, false, sig, roErr
	}
	return ver, SwarmHealthOK, "", false, sig, nil
}

func runSingleReadQuery(
	ctx context.Context,
	dbPath string,
	immutable bool,
	fn func(qctx context.Context, conn *sql.Conn, schemaVer int) error,
) (schemaVer int, health string, healthMsg string, err error) {
	if err := ctx.Err(); err != nil {
		return 0, SwarmHealthError, err.Error(), err
	}
	escaped := escapeSQLiteURIPath(filepath.ToSlash(filepath.FromSlash(dbPath)))
	var dsn string
	if immutable {
		dsn = fmt.Sprintf("file:%s?mode=ro&immutable=1&_pragma=query_only(ON)", escaped)
	} else {
		dsn = fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(ON)", escaped)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		ch, cmsg := classifySQLiteReadErr(err)
		return 0, ch, cmsg, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// P5: Bounded 2-second read deadline propagated into every query inside fn(qctx, ...).
	qctx, cancel := context.WithTimeout(ctx, defaultSnapshotReadTimeout)
	defer cancel()

	conn, err := db.Conn(qctx)
	if err != nil {
		ch, cmsg := classifySQLiteReadErr(err)
		return 0, ch, cmsg, err
	}
	defer conn.Close()

	if err := conn.QueryRowContext(qctx, "PRAGMA user_version;").Scan(&schemaVer); err != nil {
		ch, cmsg := classifySQLiteReadErr(err)
		return 0, ch, cmsg, err
	}
	if schemaVer > SchemaVersion {
		return schemaVer, SwarmHealthSchemaTooNew,
			fmt.Sprintf("database schema_version=%d is newer than binary schema_version=%d; upgrade swarmctl", schemaVer, SchemaVersion), nil
	}

	// Execute all snapshot queries inside ONE short bounded read transaction so wal_checkpoint(TRUNCATE) is never blocked (G0-1).
	if !immutable {
		if _, err := conn.ExecContext(qctx, "BEGIN DEFERRED;"); err != nil {
			ch, cmsg := classifySQLiteReadErr(err)
			return schemaVer, ch, cmsg, err
		}
		defer func() {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK;")
		}()
	}

	if err := fn(qctx, conn, schemaVer); err != nil {
		ch, cmsg := classifySQLiteReadErr(err)
		return schemaVer, ch, cmsg, err
	}
	if !immutable {
		_, _ = conn.ExecContext(qctx, "COMMIT;")
	}
	return schemaVer, SwarmHealthOK, "", nil
}

func classifySQLiteReadErr(err error) (string, string) {
	if err == nil {
		return SwarmHealthOK, ""
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "unable to open database file") ||
		strings.Contains(lower, "sqlite_cantopen") ||
		strings.Contains(lower, "(14)") ||
		strings.Contains(lower, "permission denied") ||
		strings.Contains(lower, "access is denied") {
		return SwarmHealthDirNotWritable,
			"Cannot open WAL database read-only because directory permissions prevent SQLite -shm access; check .swarm/ permissions or run as the owning user"
	}
	return SwarmHealthError, err.Error()
}

// --- Cross-Version Table Readers (Schema v1 / v2 / v3) with Deterministic Tie-Breakers (P4) ---

func readUIAgentsTx(ctx context.Context, conn *sql.Conn, schemaVer int) ([]UIAgent, error) {
	var q string
	if schemaVer >= 3 {
		q = `SELECT agent_id, profile, session_id, agent_tier, parent_agent_id, status, trust_tier,
		            workspace_root, model_json, cli_harness, wake_mode, resume_handle_json,
		            session_ref_source, cli_pid, cli_started_at_ns, sentinel_pid, sentinel_started_at_ns,
		            logon_session_id, shutdown_reason, role_json, fingerprint_json,
		            active_job_count, max_concurrent_jobs, delta_tau, verdict_total_count,
		            registered_at, last_heartbeat, last_activity
		     FROM agents ORDER BY agent_tier ASC, agent_id ASC`
	} else {
		q = `SELECT agent_id, profile, session_id, agent_tier, parent_agent_id, status, trust_tier,
		            workspace_root, model_json, cli_harness, wake_mode, resume_handle_json,
		            '', 0, 0, 0, 0, '', '', role_json, fingerprint_json,
		            active_job_count, max_concurrent_jobs, delta_tau, verdict_total_count,
		            registered_at, last_heartbeat, last_activity
		     FROM agents ORDER BY agent_tier ASC, agent_id ASC`
	}
	rows, err := conn.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []UIAgent{}
	for rows.Next() {
		var (
			ua                                      UIAgent
			modelJSON, resumeJSON, roleJSON, fpJSON string
			activeJobCount, maxConc                 int
		)
		if err := rows.Scan(
			&ua.AgentID, &ua.Profile, &ua.SessionID, &ua.AgentTier, &ua.ParentAgentID, &ua.Status, &ua.TrustTier,
			&ua.WorkspaceRoot, &modelJSON, &ua.CLIHarness, &ua.WakeMode, &resumeJSON,
			&ua.SessionRefSource, &ua.CLIPID, &ua.CLIStartedAtNS, &ua.SentinelPID, &ua.SentinelStartedAtNS,
			&ua.LogonSessionID, &ua.ShutdownReason, &roleJSON, &fpJSON,
			&activeJobCount, &maxConc, &ua.DeltaTau, &ua.VerdictTotalCount,
			&ua.RegisteredAt, &ua.LastHeartbeat, &ua.LastActivity,
		); err != nil {
			return nil, err
		}
		ua.ID = ua.AgentID
		_ = json.Unmarshal([]byte(modelJSON), &ua.Model)
		ua.Model.Capabilities = nonNilStrings(ua.Model.Capabilities)
		if resumeJSON != "" {
			var rh ResumeHandle
			if json.Unmarshal([]byte(resumeJSON), &rh) == nil && rh.SessionRef != "" {
				ua.HasResumeHandle = true
				ua.ResumeHarness = rh.Harness
				ua.RawResumeHandle = &rh
			}
		}
		_ = json.Unmarshal([]byte(roleJSON), &ua.Role)
		ua.Role.Tags = nonNilStrings(ua.Role.Tags)
		ua.Role.Exclusions = nonNilStrings(ua.Role.Exclusions)
		_ = json.Unmarshal([]byte(fpJSON), &ua.Fingerprint)
		ua.Fingerprint.ActiveFiles = nonNilStrings(ua.Fingerprint.ActiveFiles)
		ua.Fingerprint.ActiveWriteFiles = nonNilStrings(ua.Fingerprint.ActiveWriteFiles)
		ua.Fingerprint.WatchedPaths = nonNilStrings(ua.Fingerprint.WatchedPaths)
		if ua.Fingerprint.ActiveJobs == nil {
			ua.Fingerprint.ActiveJobs = []ActiveJobRef{}
		}
		if ua.Fingerprint.Dependencies == nil {
			ua.Fingerprint.Dependencies = []DependencyRef{}
		}
		ua.Fingerprint.SubscribedThreads = nonNilStrings(ua.Fingerprint.SubscribedThreads)
		ua.Fingerprint.MutedThreads = nonNilStrings(ua.Fingerprint.MutedThreads)
		ua.Capacity = CapacityInfo{ActiveJobCount: activeJobCount, MaxConcurrentJobs: maxConc}
		ua.EffectiveStatus = ua.Status
		out = append(out, ua)
	}
	return out, rows.Err()
}

func readUIJobsTx(ctx context.Context, conn *sql.Conn, maxTerminal int) ([]UIJob, error) {
	active, err := readUIJobsByWhereTx(ctx, conn,
		"WHERE status NOT IN (?, ?, ?) ORDER BY created_at DESC, job_id DESC",
		[]any{JobCompleted, JobFailed, JobAborted})
	if err != nil {
		return nil, err
	}
	terminal, err := readUIJobsByWhereTx(ctx, conn,
		"WHERE status IN (?, ?, ?) ORDER BY updated_at DESC, job_id DESC LIMIT ?",
		[]any{JobCompleted, JobFailed, JobAborted, maxTerminal})
	if err != nil {
		return nil, err
	}
	return append(active, terminal...), nil
}

func readUIJobsByWhereTx(ctx context.Context, conn *sql.Conn, whereClause string, args []any) ([]UIJob, error) {
	q := `SELECT job_id, parent_job_id, root_job_id, origin_profile, origin_session_id, origin_agent_id,
	             owner_agent_id, fencing_token, lease_expires_at, claim_expires_at, bid_deadline_at,
	             triage_round, prompt, intent_tags_json, required_capabilities_json, min_trust_tier,
	             depends_on_json, context_refs_json, explicit_target, complexity_hint, workspace_mode,
	             status, result_summary, artifact_refs_json, merge_ref_json, handoff_count,
	             stalled_notified, last_milestone_at, tests_result, created_at, updated_at
	      FROM jobs ` + whereClause
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []UIJob{}
	for rows.Next() {
		var (
			uj                                                           UIJob
			tagsJSON, capsJSON, depsJSON, ctxJSON, artJSON, mergeRefJSON string
			stalled                                                      int
		)
		if err := rows.Scan(
			&uj.JobID, &uj.ParentJobID, &uj.RootJobID, &uj.OriginProfile, &uj.OriginSessionID, &uj.OriginAgentID,
			&uj.OwnerAgentID, &uj.FencingToken, &uj.LeaseExpiresAt, &uj.ClaimExpiresAt, &uj.BidDeadlineAt,
			&uj.TriageRound, &uj.Prompt, &tagsJSON, &capsJSON, &uj.MinTrustTier,
			&depsJSON, &ctxJSON, &uj.ExplicitTarget, &uj.ComplexityHint, &uj.WorkspaceMode,
			&uj.Status, &uj.ResultSummary, &artJSON, &mergeRefJSON, &uj.HandoffCount,
			&stalled, &uj.LastMilestoneAt, &uj.TestsResult, &uj.CreatedAt, &uj.UpdatedAt,
		); err != nil {
			return nil, err
		}
		uj.ID = uj.JobID
		uj.StalledNotified = stalled != 0
		_ = json.Unmarshal([]byte(tagsJSON), &uj.IntentTags)
		_ = json.Unmarshal([]byte(capsJSON), &uj.RequiredCapabilities)
		_ = json.Unmarshal([]byte(depsJSON), &uj.DependsOnJobIDs)
		_ = json.Unmarshal([]byte(ctxJSON), &uj.ContextRefs)
		_ = json.Unmarshal([]byte(artJSON), &uj.ArtifactRefs)
		uj.IntentTags = nonNilStrings(uj.IntentTags)
		uj.RequiredCapabilities = nonNilStrings(uj.RequiredCapabilities)
		uj.DependsOnJobIDs = nonNilStrings(uj.DependsOnJobIDs)
		uj.ContextRefs = nonNilStrings(uj.ContextRefs)
		uj.ArtifactRefs = nonNilStrings(uj.ArtifactRefs)
		if mergeRefJSON != "" {
			var mr MergeRef
			if json.Unmarshal([]byte(mergeRefJSON), &mr) == nil && (mr.Branch != "" || mr.HeadSHA != "") {
				uj.MergeRef = &mr
			}
		}
		out = append(out, uj)
	}
	return out, rows.Err()
}

func readUIBidsForJobsTx(ctx context.Context, conn *sql.Conn, jobIDs []string) ([]UIJobBid, error) {
	if len(jobIDs) == 0 {
		return []UIJobBid{}, nil
	}
	ph := make([]string, len(jobIDs))
	args := make([]any, len(jobIDs))
	for i, id := range jobIDs {
		ph[i] = "?"
		args[i] = id
	}
	q := fmt.Sprintf(`SELECT job_id, triage_round, agent_id, stance, confidence, proposed_mode,
	                         needed_co_json, rationale, estimated_steps, defer_to, created_at
	                  FROM job_bids WHERE job_id IN (%s)
	                  ORDER BY created_at ASC, job_id ASC, triage_round ASC, agent_id ASC`, strings.Join(ph, ","))
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []UIJobBid{}
	for rows.Next() {
		var b UIJobBid
		var coJSON string
		if err := rows.Scan(
			&b.JobID, &b.TriageRound, &b.AgentID, &b.Stance, &b.Confidence, &b.ProposedMode,
			&coJSON, &b.Rationale, &b.EstimatedSteps, &b.DeferTo, &b.CreatedAt,
		); err != nil {
			return nil, err
		}
		b.ID = fmt.Sprintf("%s:%d:%s", b.JobID, b.TriageRound, b.AgentID)
		_ = json.Unmarshal([]byte(coJSON), &b.NeededCoSpecialities)
		b.NeededCoSpecialities = nonNilStrings(b.NeededCoSpecialities)
		out = append(out, b)
	}
	return out, rows.Err()
}

func readUIRecentEventsTx(ctx context.Context, conn *sql.Conn, limit int) ([]UIJobEvent, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT id, job_id, job_seq, event_type, actor_id, payload_json, created_at
		 FROM job_events ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UIJobEvent{}
	for rows.Next() {
		var e UIJobEvent
		if err := rows.Scan(&e.ID, &e.JobID, &e.JobSeq, &e.EventType, &e.ActorID, &e.PayloadJSON, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func readUIEventsForJobTx(ctx context.Context, conn *sql.Conn, jobID string, limit int) ([]UIJobEvent, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT id, job_id, job_seq, event_type, actor_id, payload_json, created_at
		 FROM job_events WHERE job_id = ? ORDER BY job_seq ASC, id ASC LIMIT ?`, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UIJobEvent{}
	for rows.Next() {
		var e UIJobEvent
		if err := rows.Scan(&e.ID, &e.JobID, &e.JobSeq, &e.EventType, &e.ActorID, &e.PayloadJSON, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func readUIQuestionsTx(ctx context.Context, conn *sql.Conn, maxResolved int) ([]UIJobQuestion, error) {
	openQ, err := scanUIQuestionsTx(ctx, conn, "WHERE status = 'OPEN' ORDER BY created_at ASC, question_id ASC", nil)
	if err != nil {
		return nil, err
	}
	closedQ, err := scanUIQuestionsTx(ctx, conn, "WHERE status != 'OPEN' ORDER BY created_at DESC, question_id DESC LIMIT ?", []any{maxResolved})
	if err != nil {
		return nil, err
	}
	return append(openQ, closedQ...), nil
}

func readUIQuestionsForJobTx(ctx context.Context, conn *sql.Conn, jobID string, limit int) ([]UIJobQuestion, error) {
	return scanUIQuestionsTx(ctx, conn, "WHERE job_id = ? ORDER BY created_at ASC, question_id ASC LIMIT ?", []any{jobID, limit})
}

func scanUIQuestionsTx(ctx context.Context, conn *sql.Conn, whereClause string, args []any) ([]UIJobQuestion, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT question_id, job_id, asked_by, prompt, options_json, status, answer, answered_by_session, created_at, resolved_at
		 FROM job_questions `+whereClause, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UIJobQuestion{}
	for rows.Next() {
		var q UIJobQuestion
		var optsJSON string
		if err := rows.Scan(
			&q.QuestionID, &q.JobID, &q.AskedBy, &q.Prompt, &optsJSON,
			&q.Status, &q.Answer, &q.AnsweredBySession, &q.CreatedAt, &q.ResolvedAt,
		); err != nil {
			return nil, err
		}
		q.ID = q.QuestionID
		_ = json.Unmarshal([]byte(optsJSON), &q.Options)
		q.Options = nonNilStrings(q.Options)
		out = append(out, q)
	}
	return out, rows.Err()
}

func readUIPostsTx(ctx context.Context, conn *sql.Conn, schemaVer int, threadID, jobID, kind, beforeCreatedAt, beforePostID string, limit int) ([]UIBoardPost, error) {
	matVerCol := "1"
	if schemaVer >= 2 {
		matVerCol = "material_version"
	}
	q := fmt.Sprintf(`SELECT post_id, version, %s, thread_id, parent_post_id, job_id, root_job_id,
	                         author_id, kind, pinned, summary, body, tags_json, scope_files_json,
	                         scope_symbols_json, mentions_json, artifact_refs_json, urgency_hint,
	                         blast_radius, material, created_at, updated_at
	                  FROM posts WHERE 1=1`, matVerCol)
	var args []any
	if threadID != "" {
		q += " AND thread_id = ?"
		args = append(args, threadID)
	}
	if jobID != "" {
		q += " AND (job_id = ? OR root_job_id = ?)"
		args = append(args, jobID, jobID)
	}
	if kind != "" {
		q += " AND kind = ?"
		args = append(args, strings.ToUpper(strings.TrimSpace(kind)))
	}
	// P4: Keyset pagination on (created_at, post_id) so identical timestamps never drop rows.
	if beforeCreatedAt != "" {
		if beforePostID != "" {
			q += " AND (created_at < ? OR (created_at = ? AND post_id < ?))"
			args = append(args, beforeCreatedAt, beforeCreatedAt, beforePostID)
		} else {
			q += " AND created_at < ?"
			args = append(args, beforeCreatedAt)
		}
	}
	q += " ORDER BY created_at DESC, post_id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []UIBoardPost{}
	for rows.Next() {
		var (
			p                                                 UIBoardPost
			pinned, material                                  int
			tagsJSON, filesJSON, symsJSON, mentJSON, artsJSON string
		)
		if err := rows.Scan(
			&p.PostID, &p.Version, &p.MaterialVersion, &p.ThreadID, &p.ParentPostID, &p.JobID, &p.RootJobID,
			&p.AuthorID, &p.Kind, &pinned, &p.Summary, &p.Body, &tagsJSON, &filesJSON,
			&symsJSON, &mentJSON, &artsJSON, &p.UrgencyHint, &p.BlastRadius, &material,
			&p.CreatedAt, &p.UpdatedAt,
		); err != nil {
			return nil, err
		}
		p.ID = p.PostID
		p.Pinned = pinned != 0
		p.Material = material != 0
		_ = json.Unmarshal([]byte(tagsJSON), &p.Tags)
		_ = json.Unmarshal([]byte(filesJSON), &p.ScopeFiles)
		_ = json.Unmarshal([]byte(symsJSON), &p.ScopeSymbols)
		_ = json.Unmarshal([]byte(mentJSON), &p.Mentions)
		_ = json.Unmarshal([]byte(artsJSON), &p.ArtifactRefs)
		p.Tags = nonNilStrings(p.Tags)
		p.ScopeFiles = nonNilStrings(p.ScopeFiles)
		p.ScopeSymbols = nonNilStrings(p.ScopeSymbols)
		p.Mentions = nonNilStrings(p.Mentions)
		p.ArtifactRefs = nonNilStrings(p.ArtifactRefs)
		out = append(out, p)
	}
	return out, rows.Err()
}

func readUILocksTx(ctx context.Context, conn *sql.Conn) ([]UIFileLock, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT worktree_root, conflict_key, repo_path, holder_agent_id, expires_at, created_at
		 FROM file_locks ORDER BY worktree_root ASC, conflict_key ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UIFileLock{}
	for rows.Next() {
		var l UIFileLock
		if err := rows.Scan(&l.WorktreeRoot, &l.ConflictKey, &l.RepoPath, &l.HolderAgentID, &l.ExpiresAt, &l.CreatedAt); err != nil {
			return nil, err
		}
		l.ID = l.WorktreeRoot + ":" + l.ConflictKey
		out = append(out, l)
	}
	return out, rows.Err()
}

func readUISweeperTx(ctx context.Context, conn *sql.Conn, schemaVer int) (*UISweeperLease, error) {
	var sw UISweeperLease
	var err error
	if schemaVer >= 3 {
		err = conn.QueryRowContext(ctx,
			"SELECT holder_id, expires_at, recovery_grace_until, updated_at FROM sweeper_lease WHERE id = 1").
			Scan(&sw.HolderID, &sw.ExpiresAt, &sw.RecoveryGraceUntil, &sw.UpdatedAt)
	} else {
		err = conn.QueryRowContext(ctx,
			"SELECT holder_id, expires_at, updated_at FROM sweeper_lease WHERE id = 1").
			Scan(&sw.HolderID, &sw.ExpiresAt, &sw.UpdatedAt)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &sw, nil
}

func readUIRecoveryLaunchesTx(ctx context.Context, conn *sql.Conn) ([]UIRecoveryLaunch, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT agent_id, harness, mode, created_at, expires_at, consumed_at
		 FROM recovery_launches WHERE consumed_at = ''
		 ORDER BY created_at DESC, agent_id ASC, harness ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UIRecoveryLaunch{}
	for rows.Next() {
		var r UIRecoveryLaunch
		if err := rows.Scan(&r.AgentID, &r.Harness, &r.Mode, &r.CreatedAt, &r.ExpiresAt, &r.ConsumedAt); err != nil {
			return nil, err
		}
		r.ID = r.AgentID + ":" + r.CreatedAt
		out = append(out, r)
	}
	return out, rows.Err()
}

func readUIClassifierSummaryTx(ctx context.Context, conn *sql.Conn, now time.Time, maxUSD float64) (UIClassifierSummary, error) {
	out := UIClassifierSummary{MaxUSDPerHour: maxUSD}
	cut1h := FormatTime(now.Add(-1 * time.Hour))
	cut24h := FormatTime(now.Add(-24 * time.Hour))

	var in1h, out1h sql.NullInt64
	var cost1h, cost24h sql.NullFloat64
	_ = conn.QueryRowContext(ctx,
		"SELECT COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0), COALESCE(SUM(cost_usd),0) FROM classifier_usage WHERE ts >= ?",
		cut1h).Scan(&out.Calls1h, &in1h, &out1h, &cost1h)
	out.InputTokens1h = in1h.Int64
	out.OutputTokens1h = out1h.Int64
	out.CostUSD1h = cost1h.Float64

	_ = conn.QueryRowContext(ctx,
		"SELECT COUNT(*), COALESCE(SUM(cost_usd),0) FROM classifier_usage WHERE ts >= ?",
		cut24h).Scan(&out.Calls24h, &cost24h)
	out.CostUSD24h = cost24h.Float64
	return out, nil
}

func readUIRateStatsTx(ctx context.Context, conn *sql.Conn, now time.Time) UIRateStats {
	var r UIRateStats
	cut1h := FormatTime(now.Add(-1 * time.Hour))
	_ = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM urgent_escalations WHERE created_at >= ?", cut1h).Scan(&r.UrgentEscalations1h)
	_ = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM post_rate_log WHERE created_at >= ?", cut1h).Scan(&r.PostRateCount1h)
	_ = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM late_discoveries").Scan(&r.LateDiscoveriesTotal)
	return r
}

func readUIEpisodesForJobTx(ctx context.Context, conn *sql.Conn, jobID string, limit int) ([]UICoordinationEpisode, error) {
	rows, err := conn.QueryContext(ctx,
		`SELECT episode_id, job_id, agent_id, model_name, tags_json, had_model_bid, claimed_confidence,
		        tests_result, handoff_count, human_accepted, override_score, outcome_score, final_status, note, created_at
		 FROM coordination_episodes WHERE job_id = ? ORDER BY created_at DESC, episode_id DESC LIMIT ?`, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UICoordinationEpisode{}
	for rows.Next() {
		var (
			ep               UICoordinationEpisode
			tagsJSON         string
			hadBid, humanAcc int
			overrideScore    sql.NullFloat64
		)
		if err := rows.Scan(
			&ep.EpisodeID, &ep.JobID, &ep.AgentID, &ep.ModelName, &tagsJSON, &hadBid, &ep.ClaimedConfidence,
			&ep.TestsResult, &ep.HandoffCount, &humanAcc, &overrideScore, &ep.OutcomeScore, &ep.FinalStatus, &ep.Note, &ep.CreatedAt,
		); err != nil {
			return nil, err
		}
		ep.ID = ep.EpisodeID
		ep.HadModelBid = hadBid != 0
		ep.HumanAccepted = humanAcc != 0
		if overrideScore.Valid {
			v := overrideScore.Float64
			ep.OverrideScore = &v
		}
		_ = json.Unmarshal([]byte(tagsJSON), &ep.Tags)
		ep.Tags = nonNilStrings(ep.Tags)
		out = append(out, ep)
	}
	return out, rows.Err()
}
