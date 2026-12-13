package core

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const (
	SchemaVersion = 3

	DefaultBidDeadlineMs       = 15000
	DefaultClaimTimeoutMs      = 30000
	DefaultLeaseHeartbeatMs    = 15000
	DefaultLeaseTTLMs          = 45000
	DefaultColdStartGraceMs    = 90000
	DefaultProgressTier1Ms     = 600000
	DefaultProgressTier2Ms     = 1200000
	DefaultMaxConcurrentJobs   = 2
	DefaultClassifierMinAgents = 2
	DefaultMaxUSDPerHour       = 1.00
	DefaultLockTTLMs           = 60000
	DefaultSweeperTTLMs        = 10000
	DefaultSweeperItemTTLMs    = 15000
	DefaultSweeperMaxAttempts  = 3
	DefaultMaxBlobBytes        = 10 * 1024 * 1024
	DefaultRoutineKMax         = 5
	DefaultRoutineBufferMax    = 10
	DefaultRoutineTTLMin       = 60
	DefaultHalfLifeMin         = 15.0
	DefaultTauFloor            = 0.35
	DefaultTauMin              = 0.20
	DefaultTauMax              = 0.75
	DefaultDeltaMin            = -0.15
	DefaultDeltaMax            = 0.40
	DefaultTargetPrecision     = 0.85
	DefaultPrecisionStep       = 0.05
	DefaultMaxPostRatePerMin   = 10
	DefaultMaxUrgentEscPerMin  = 3
	DefaultMilestoneThrottleS  = 10
	DefaultCatchupMaxItems     = 8
	DefaultCatchupMaxTokens    = 2000
	DefaultFingerprintMaxTok   = 250
	DefaultFingerprintMaxFiles = 12
)

// Canonical typed protocol errors with HTTP-like status codes.
type ProtocolError struct {
	Code    int    `json:"code"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("%d %s: %s", e.Code, e.Reason, e.Message)
}

func NewProtoErr(code int, reason, msg string) error {
	return &ProtocolError{Code: code, Reason: reason, Message: msg}
}

func IsReason(err error, reason string) bool {
	var pe *ProtocolError
	return errors.As(err, &pe) && pe.Reason == reason
}

// Agent presence & tier enums.
const (
	StatusOnline  = "ONLINE"
	StatusDormant = "DORMANT"
	StatusDone    = "DONE"
	StatusOffline = "OFFLINE"

	WorkStateIdle    = "IDLE"
	WorkStateWorking = "WORKING"
	WorkStateBlocked = "BLOCKED"

	TierOrchestrator = "orchestrator"
	TierWorker       = "worker"

	TrustRestricted = "restricted"
	TrustStandard   = "standard"
	TrustElevated   = "elevated"

	WakeModeWaitLoop       = "wait_loop"
	WakeModeHeadlessResume = "headless_resume"
	WakeModeManual         = "manual"

	RoleHumanDefined = "human_defined"
	RoleEmergent     = "emergent"
	RoleUndefined    = "undefined"

	ShutdownReasonSignal      = "signal"
	ShutdownReasonIntentional = "intentional"
	ShutdownReasonCleanExit   = "clean_exit"
)

// Job & lease state enums.
const (
	JobWaitingOnDeps           = "WAITING_ON_DEPS"
	JobOpenForTriage           = "OPEN_FOR_TRIAGE"
	JobProvisional             = "PROVISIONAL"
	JobConfirmed               = "CONFIRMED"
	JobReadyForSynthesis       = "READY_FOR_SYNTHESIS"
	JobAwaitingRecoveryConfirm = "AWAITING_RECOVERY_CONFIRM"
	JobBlocked                 = "BLOCKED"
	JobCompleted               = "COMPLETED"
	JobFailed                  = "FAILED"
	JobAborted                 = "ABORTED"

	StanceAccept  = "ACCEPT"
	StanceAssist  = "ASSIST"
	StanceDefer   = "DEFER"
	StanceDecline = "DECLINE"

	ProposedSolo         = "SOLO"
	ProposedLeadWithHelp = "LEAD_WITH_HELP"

	ComplexitySmall       = "small"
	ComplexityMedium      = "medium"
	ComplexityMultiDomain = "multi_domain"

	WorkspaceShared   = "shared"
	WorkspaceWorktree = "worktree"

	EventClaimed         = "CLAIMED"
	EventMilestone       = "MILESTONE"
	EventStalled         = "JOB_STALLED"
	EventNeedsHumanInput = "NEEDS_HUMAN_INPUT"
	EventBlocked         = "JOB_BLOCKED"
	EventReassigned      = "JOB_REASSIGNED"
	EventCompleted       = "COMPLETED"
	EventFailed          = "FAILED"
	EventAborted         = "ABORTED"
)

// Board, inbox & feed enums.
const (
	LaneUrgent      = "URGENT"
	LaneJobOffer    = "JOB_OFFER"
	LaneOriginRelay = "ORIGIN_RELAY"
	LaneRoutine     = "ROUTINE"

	KindPresenceAnnounce = "PRESENCE_ANNOUNCE"
	KindPlan             = "PLAN"
	KindStatus           = "STATUS"
	KindDecision         = "DECISION"
	KindContractChange   = "CONTRACT_CHANGE"
	KindFinding          = "FINDING"
	KindQuestion         = "QUESTION"
	KindAnswer           = "ANSWER"
	KindReview           = "REVIEW"
	KindConflictAlert    = "CONFLICT_ALERT"
	KindArtifact         = "ARTIFACT"
	KindAbort            = "ABORT"

	ActionFYI           = "FYI"
	ActionReview        = "REVIEW"
	ActionRebase        = "REBASE"
	ActionUnblock       = "UNBLOCK"
	ActionRespond       = "RESPOND"
	ActionStopDuplicate = "STOP_DUPLICATE"

	VerdictActed       = "ACTED"
	VerdictUseful      = "USEFUL"
	VerdictNotRelevant = "NOT_RELEVANT"
	VerdictDismissed   = "DISMISSED"

	BlastLocal  = "local"
	BlastModule = "module"
	BlastGlobal = "global"

	DeliveryModeNormal      = ""
	DeliveryModeTrailerOnly = "TRAILER_ONLY"
)

// X1: First character MUST be alphanumeric so a session_ref can never be parsed as a CLI flag (e.g. --dangerously-skip-permissions).
var ValidResumeRefRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{7,127}$`)

// X2: Strict safe identifier pattern for agent_id and profile (blocks shell metacharacters, whitespace, quotes, and leading '-').
var ValidIdentRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

func TrustRank(tier string) int {
	switch tier {
	case TrustRestricted:
		return 1
	case TrustElevated:
		return 3
	default:
		return 2 // standard
	}
}

func IsTerminalJobStatus(status string) bool {
	return status == JobCompleted || status == JobFailed || status == JobAborted
}

func IsWakeableLane(lane string) bool {
	return lane == LaneUrgent || lane == LaneJobOffer || lane == LaneOriginRelay
}

// ApproxTokens implements SFP/0.3 §4.2 deterministic token counter: ceil(len(utf8)/4).
func ApproxTokens(s string) int {
	if len(s) == 0 {
		return 0
	}
	return (len(s) + 3) / 4
}

// NormalizeRepoPath normalizes a repo-relative path to forward slashes without leading "./".
func NormalizeRepoPath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimPrefix(p, "/")
	p = filepath.ToSlash(filepath.Clean(p))
	if p == "." {
		return ""
	}
	return p
}

// NormalizeConflictKey lowercases on Windows/macOS for case-insensitive conflict matching.
func NormalizeConflictKey(p string) string {
	n := NormalizeRepoPath(p)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.ToLower(n)
	}
	return n
}

func NewID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}

func NowUTC() time.Time {
	return time.Now().UTC()
}

func FormatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func ParseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, _ = time.Parse(time.RFC3339, s)
	}
	return t.UTC()
}

func Clamp(v, lo, hi float64) float64 {
	return math.Max(lo, math.Min(hi, v))
}

// --- Core Protocol Schemas ---

type ModelInfo struct {
	Provider      string   `json:"provider"`
	Name          string   `json:"name"`
	ContextWindow int      `json:"context_window,omitempty"`
	Capabilities  []string `json:"capabilities,omitempty"`
}

type ResumeHandle struct {
	Harness    string `json:"harness"`
	SessionRef string `json:"session_ref"`
}

type RoleSpec struct {
	Source      string   `json:"source"` // human_defined | emergent | undefined
	Title       string   `json:"title,omitempty"`
	Description string   `json:"description,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	Exclusions  []string `json:"exclusions,omitempty"`
}

type ActiveJobRef struct {
	JobID       string `json:"job_id"`
	ParentJobID string `json:"parent_job_id,omitempty"`
	RootJobID   string `json:"root_job_id"`
}

type DependencyRef struct {
	AgentID string `json:"agent_id,omitempty"`
	JobID   string `json:"job_id,omitempty"`
	Label   string `json:"label,omitempty"`
}

type ContextFingerprint struct {
	WorkState         string          `json:"work_state"`
	BlockedOn         string          `json:"blocked_on,omitempty"`
	ActiveJobs        []ActiveJobRef  `json:"active_jobs,omitempty"`
	CurrentTask       string          `json:"current_task,omitempty"`
	ActiveWriteFiles  []string        `json:"active_write_files,omitempty"`
	ActiveFiles       []string        `json:"active_files,omitempty"`
	WatchedPaths      []string        `json:"watched_paths,omitempty"`
	Dependencies      []DependencyRef `json:"dependencies,omitempty"`
	SubscribedThreads []string        `json:"subscribed_threads,omitempty"`
	MutedThreads      []string        `json:"muted_threads,omitempty"`
	UpdatedAt         string          `json:"updated_at,omitempty"`
}

type CapacityInfo struct {
	ActiveJobCount    int `json:"active_job_count"`
	MaxConcurrentJobs int `json:"max_concurrent_jobs"`
}

type AgentProfile struct {
	AgentID             string             `json:"agent_id"`
	Profile             string             `json:"profile"`
	SessionID           string             `json:"session_id"`
	AgentTier           string             `json:"agent_tier"`
	ParentAgentID       string             `json:"parent_agent_id,omitempty"`
	Status              string             `json:"status"`
	TrustTier           string             `json:"trust_tier"`
	WorkspaceRoot       string             `json:"workspace_root,omitempty"`
	Model               ModelInfo          `json:"model"`
	CLIHarness          string             `json:"cli_harness"`
	WakeMode            string             `json:"wake_mode"`
	ResumeHandle        *ResumeHandle      `json:"resume_handle,omitempty"`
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
	RegisteredAt        string             `json:"registered_at"`
	LastHeartbeat       string             `json:"last_heartbeat"`
	LastActivity        string             `json:"last_activity,omitempty"`
}

// OwnedJobSummary describes a non-terminal job owned by a registering agent (returned by agent_register).
type OwnedJobSummary struct {
	JobID          string `json:"job_id"`
	ParentJobID    string `json:"parent_job_id,omitempty"`
	RootJobID      string `json:"root_job_id"`
	Status         string `json:"status"`
	FencingToken   int64  `json:"fencing_token"`
	WorkspaceMode  string `json:"workspace_mode"`
	Prompt         string `json:"prompt"`
	LeaseExpiresAt string `json:"lease_expires_at,omitempty"`
}

type MergeRef struct {
	Branch  string `json:"branch"`
	HeadSHA string `json:"head_sha"`
}

type JobEnvelope struct {
	RequestID            string   `json:"request_id,omitempty"`
	JobID                string   `json:"job_id"`
	ParentJobID          string   `json:"parent_job_id,omitempty"`
	RootJobID            string   `json:"root_job_id"`
	OriginProfile        string   `json:"origin_profile"`
	OriginSessionID      string   `json:"origin_session_id"`
	OriginAgentID        string   `json:"origin_agent_id"`
	OwnerAgentID         string   `json:"owner_agent_id,omitempty"`
	LeaseID              string   `json:"lease_id,omitempty"`
	FencingToken         int64    `json:"fencing_token"`
	LeaseExpiresAt       string   `json:"lease_expires_at,omitempty"`
	ClaimExpiresAt       string   `json:"claim_expires_at,omitempty"`
	BidDeadlineAt        string   `json:"bid_deadline_at,omitempty"`
	Prompt               string   `json:"prompt"`
	IntentTags           []string `json:"intent_tags,omitempty"`
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
	MinTrustTier         string   `json:"min_trust_tier"`
	DependsOnJobIDs      []string `json:"depends_on_job_ids,omitempty"`
	ContextRefs          []string `json:"context_refs,omitempty"`
	ExplicitTarget       string   `json:"explicit_target,omitempty"`
	ComplexityHint       string   `json:"complexity_hint"`
	WorkspaceMode        string   `json:"workspace_mode"`
	Status               string   `json:"status"`
	ResultSummary        string   `json:"result_summary,omitempty"`
	ArtifactRefs         []string `json:"artifact_refs,omitempty"`
	MergeRef             *MergeRef `json:"merge_ref,omitempty"`
	CreatedAt            string   `json:"created_at"`
	UpdatedAt            string   `json:"updated_at"`
}

type JobBid struct {
	RequestID            string   `json:"request_id"`
	JobID                string   `json:"job_id"`
	AgentID              string   `json:"agent_id"`
	Stance               string   `json:"stance"`
	Confidence           float64  `json:"confidence"`
	ProposedMode         string   `json:"proposed_mode,omitempty"`
	NeededCoSpecialities []string `json:"needed_co_specialities,omitempty"`
	Rationale            string   `json:"rationale,omitempty"`
	EstimatedSteps       int      `json:"estimated_steps,omitempty"`
	DeferTo              string   `json:"defer_to,omitempty"`
	CreatedAt            string   `json:"created_at,omitempty"`
}

type BoardPost struct {
	RequestID    string   `json:"request_id,omitempty"`
	PostID          string   `json:"post_id"`
	Version         int      `json:"version"`
	MaterialVersion int      `json:"material_version"`
	ThreadID     string   `json:"thread_id"`
	ParentPostID string   `json:"parent_post_id,omitempty"`
	JobID        string   `json:"job_id,omitempty"`
	RootJobID    string   `json:"root_job_id,omitempty"`
	AuthorID     string   `json:"author_id"`
	Kind         string   `json:"kind"`
	Pinned       bool     `json:"pinned"`
	Summary      string   `json:"summary"`
	Body         string   `json:"body"`
	Tags         []string `json:"tags,omitempty"`
	ScopeFiles   []string `json:"scope_files,omitempty"`
	ScopeSymbols []string `json:"scope_symbols,omitempty"`
	Mentions     []string `json:"mentions,omitempty"`
	ArtifactRefs []string `json:"artifact_refs,omitempty"`
	UrgencyHint  string   `json:"urgency_hint"`
	BlastRadius  string   `json:"blast_radius,omitempty"`
	Material     bool     `json:"material,omitempty"`
	CreatedAt    string   `json:"created_at"`
	UpdatedAt    string   `json:"updated_at"`
}

type InboxItem struct {
	InboxID     string   `json:"inbox_id"`
	InboxSeq    int64    `json:"inbox_seq"`
	RecipientID string   `json:"recipient_id"`
	Lane        string   `json:"lane"`
	PostID      string   `json:"post_id,omitempty"`
	PostVersion int      `json:"post_version,omitempty"`
	JobID       string   `json:"job_id,omitempty"`
	JobSeq      int64    `json:"job_seq,omitempty"`
	QuestionID  string   `json:"question_id,omitempty"`
	EventType   string   `json:"event_type,omitempty"`
	Relevance   float64  `json:"relevance"`
	ActionHint  string   `json:"action_hint,omitempty"`
	Reason      string   `json:"reason,omitempty"`
	Summary     string   `json:"summary,omitempty"`
	Body        string   `json:"body,omitempty"`
	Options     []string `json:"options,omitempty"`
	Critical     bool     `json:"critical"`
	DeliveryMode string   `json:"delivery_mode,omitempty"`
	DeliveredAt  string   `json:"delivered_at,omitempty"`
	AckedAt     string   `json:"acked_at,omitempty"`
	CreatedAt   string   `json:"created_at"`
	ExpiresAt   string   `json:"expires_at,omitempty"`
}

type FeedbackItem struct {
	PostID  string `json:"post_id"`
	InboxID string `json:"inbox_id,omitempty"`
	Verdict string `json:"verdict"` // ACTED | USEFUL | NOT_RELEVANT | DISMISSED
}
