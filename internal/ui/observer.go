package ui

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

const (
	SubagentStatusRunning     = "RUNNING"
	SubagentStatusDone        = "DONE"
	SubagentStatusStale       = "STALE"
	SubagentStatusInterrupted = "INTERRUPTED"
	SubagentStatusKilled      = "KILLED"

	MirrorStatusActive      = "active"
	MirrorStatusUnavailable = "unavailable"
	MirrorStatusUnsupported = "unsupported"
	MirrorStatusError       = "error"

	defaultSubagentStaleThreshold = 120 * time.Second
	maxJSONLLineBytes             = 2 * 1024 * 1024 // 2 MB skip-not-abort cap (§5.4/§5.5)
	maxSummaryRunes               = 500
	maxTitleRunes                 = 160
	maxTranscriptTurnBytes        = 16 * 1024
	maxSubagentDepth              = 8
)

// SubagentTokenUsage separates uncached vs cumulative cache-read tokens clearly (§5.3).
type SubagentTokenUsage struct {
	InputTokens              int64 `json:"input_tokens"`
	OutputTokens             int64 `json:"output_tokens"`
	CacheCreationTokens      int64 `json:"cache_creation_tokens"`
	CacheReadTokens          int64 `json:"cache_read_tokens"`
	NonCacheTokens           int64 `json:"non_cache_tokens"`
	CumulativeWithCacheReads int64 `json:"cumulative_with_cache_reads"`
}

// NativeSubagentSummary is the default privacy-first metadata payload (never contains raw prompts/tool outputs).
type NativeSubagentSummary struct {
	ID                    string             `json:"id"`
	SubagentID            string             `json:"subagent_id"`
	Source                string             `json:"source"`
	ParentAgentID         string             `json:"parent_agent_id"`
	ParentSubagentID      string             `json:"parent_subagent_id,omitempty"`
	Depth                 int                `json:"depth"`
	CLIHarness            string             `json:"cli_harness"`
	AgentType             string             `json:"agent_type,omitempty"`
	Title                 string             `json:"title"`
	Model                 string             `json:"model,omitempty"`
	RequestShape          string             `json:"request_shape,omitempty"`
	Status                string             `json:"status"`
	StartedAt             string             `json:"started_at,omitempty"`
	UpdatedAt             string             `json:"updated_at,omitempty"`
	FinishedAt            string             `json:"finished_at,omitempty"`
	StepCount             int                `json:"step_count"`
	TokenUsage            SubagentTokenUsage `json:"token_usage"`
	FinalSummary          string             `json:"final_summary,omitempty"`
	Redacted              bool               `json:"redacted,omitempty"`
	TranscriptAvailable   bool               `json:"transcript_available"`
	SkippedOversizedLines int                `json:"skipped_oversized_lines,omitempty"`
}

// AgentMirrorStatus communicates honest mirroring health per orchestrator (§5.1).
type AgentMirrorStatus struct {
	ID           string `json:"id"`
	AgentID      string `json:"agent_id"`
	MirrorStatus string `json:"mirror_status"`
	MirrorReason string `json:"mirror_reason"`
	MirrorCount  int    `json:"mirror_count"`
}

// TranscriptTurn is one bounded, redacted turn served ONLY by the opt-in /transcript endpoint.
type TranscriptTurn struct {
	ID        string   `json:"id"`
	Index     int      `json:"index"`
	Role      string   `json:"role"`
	Type      string   `json:"type,omitempty"`
	Model     string   `json:"model,omitempty"`
	Timestamp string   `json:"timestamp,omitempty"`
	Text      string   `json:"text"`
	ToolCalls []string `json:"tool_calls"`
	Truncated bool     `json:"truncated,omitempty"`
	Redacted  bool     `json:"redacted,omitempty"`
}

// TranscriptPage is the opaque-cursor paginated response for GET /api/swarms/{id}/subagents/{subId}/transcript.
type TranscriptPage struct {
	ServerTime            string           `json:"server_time"`
	SubagentID            string           `json:"subagent_id"`
	Turns                 []TranscriptTurn `json:"turns"`
	NextCursor            string           `json:"next_cursor,omitempty"`
	SkippedOversizedLines int              `json:"skipped_oversized_lines,omitempty"`
}

type transcriptCursor struct {
	StartIndex int `json:"idx"`
}

type transcriptFileRef struct {
	ObserverHarness string
	FilePath        string
	RootDir         string
}

// ObserverResult holds the discovered summaries, mirror statuses, and internal transcript path references.
type ObserverResult struct {
	Subagents      []NativeSubagentSummary
	MirrorStatuses []AgentMirrorStatus
	TranscriptRefs map[string]transcriptFileRef
}

// SubagentObserver is the pluggable read-only CLI observer contract (§5.2).
type SubagentObserver interface {
	Harness() string
	Matches(cliHarness string) bool
	Observe(ctx context.Context, agent core.UIAgent, workspaceRoot string, now time.Time, opts ObserverOptions) (AgentMirrorStatus, []NativeSubagentSummary, map[string]transcriptFileRef)
	ReadTranscript(ctx context.Context, ref transcriptFileRef, startIndex, limit int) (*TranscriptPage, error)
}

// ObserverOptions configures observer roots, clocks, and liveness hooks (injectable for deterministic tests).
type ObserverOptions struct {
	TranscriptsEnabled bool
	StaleThreshold     time.Duration
	CurrentLogonID     string
	ProcAliveFn        func(pid int, startedAtNS int64) bool
	ClaudeProjectsRoot string
	AgyBrainRoot       string
}

func (o ObserverOptions) withDefaults() ObserverOptions {
	if o.StaleThreshold <= 0 {
		o.StaleThreshold = defaultSubagentStaleThreshold
	}
	if o.ProcAliveFn == nil {
		o.ProcAliveFn = core.ProcessAlive
	}
	if o.CurrentLogonID == "" {
		o.CurrentLogonID = core.CurrentLogonSessionID()
	}
	return o
}

// ObserverEngine coordinates pluggable read-only CLI sub-agent observers and server-side transcript refs.
type ObserverEngine struct {
	mu             sync.RWMutex
	observers      []SubagentObserver
	opts           ObserverOptions
	transcriptRefs map[string]transcriptFileRef // key: swarmID + "|" + subagentID
}

func NewObserverEngine(opts ObserverOptions) *ObserverEngine {
	opts = opts.withDefaults()
	return &ObserverEngine{
		observers: []SubagentObserver{
			NewClaudeObserver(),
			NewAgyObserver(),
		},
		opts:           opts,
		transcriptRefs: make(map[string]transcriptFileRef),
	}
}

// ObserveSwarm discovers mirrored native sub-agents for all orchestrator agents in a swarm strictly read-only.
func (e *ObserverEngine) ObserveSwarm(ctx context.Context, swarmID, workspaceRoot string, agents []core.UIAgent, now time.Time) ObserverResult {
	res := ObserverResult{
		Subagents:      []NativeSubagentSummary{},
		MirrorStatuses: []AgentMirrorStatus{},
		TranscriptRefs: map[string]transcriptFileRef{},
	}
	if now.IsZero() {
		now = core.NowUTC()
	}

	seenSub := make(map[string]bool)
	for _, a := range agents {
		if a.AgentTier != "" && a.AgentTier != core.TierOrchestrator {
			continue
		}
		var matched SubagentObserver
		for _, obs := range e.observers {
			if obs.Matches(a.CLIHarness) {
				matched = obs
				break
			}
		}
		if matched == nil {
			res.MirrorStatuses = append(res.MirrorStatuses, AgentMirrorStatus{
				ID:           a.AgentID,
				AgentID:      a.AgentID,
				MirrorStatus: MirrorStatusUnsupported,
				MirrorReason: "harness_unsupported",
				MirrorCount:  0,
			})
			continue
		}
		ms, subs, refs := matched.Observe(ctx, a, workspaceRoot, now, e.opts)
		ms.ID = a.AgentID
		ms.AgentID = a.AgentID
		res.MirrorStatuses = append(res.MirrorStatuses, ms)

		for _, s := range subs {
			if seenSub[s.SubagentID] {
				continue
			}
			seenSub[s.SubagentID] = true
			if !e.opts.TranscriptsEnabled {
				s.TranscriptAvailable = false
			}
			res.Subagents = append(res.Subagents, s)
		}
		for subID, ref := range refs {
			res.TranscriptRefs[subID] = ref
		}
	}

	sort.Slice(res.Subagents, func(i, j int) bool {
		if res.Subagents[i].ParentAgentID != res.Subagents[j].ParentAgentID {
			return res.Subagents[i].ParentAgentID < res.Subagents[j].ParentAgentID
		}
		if res.Subagents[i].Depth != res.Subagents[j].Depth {
			return res.Subagents[i].Depth < res.Subagents[j].Depth
		}
		if res.Subagents[i].StartedAt != res.Subagents[j].StartedAt {
			return res.Subagents[i].StartedAt < res.Subagents[j].StartedAt
		}
		return res.Subagents[i].SubagentID < res.Subagents[j].SubagentID
	})
	sort.Slice(res.MirrorStatuses, func(i, j int) bool {
		return res.MirrorStatuses[i].AgentID < res.MirrorStatuses[j].AgentID
	})

	e.mu.Lock()
	prefix := swarmID + "|"
	for k := range e.transcriptRefs {
		if strings.HasPrefix(k, prefix) {
			delete(e.transcriptRefs, k)
		}
	}
	for subID, ref := range res.TranscriptRefs {
		e.transcriptRefs[prefix+subID] = ref
	}
	e.mu.Unlock()

	return res
}

// ReadTranscript serves an opt-in paginated, redacted transcript for a previously observed subagent ID.
func (e *ObserverEngine) ReadTranscript(ctx context.Context, swarmID, subagentID, cursor string, limit int) (*TranscriptPage, error) {
	if !e.opts.TranscriptsEnabled {
		return nil, core.NewProtoErr(403, "TRANSCRIPTS_DISABLED", "raw native sub-agent transcripts are disabled (--no-transcripts)")
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	startIdx := 0
	if strings.TrimSpace(cursor) != "" {
		b, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(cursor))
		if err != nil {
			return nil, core.NewProtoErr(400, "INVALID_CURSOR", "malformed transcript cursor")
		}
		var tc transcriptCursor
		if err := json.Unmarshal(b, &tc); err != nil || tc.StartIndex < 0 {
			return nil, core.NewProtoErr(400, "INVALID_CURSOR", "malformed transcript cursor payload")
		}
		startIdx = tc.StartIndex
	}

	e.mu.RLock()
	ref, ok := e.transcriptRefs[swarmID+"|"+subagentID]
	e.mu.RUnlock()
	if !ok {
		return nil, core.NewProtoErr(404, "SUBAGENT_NOT_FOUND", subagentID)
	}
	if !isPathInsideRoot(ref.FilePath, ref.RootDir) {
		return nil, core.NewProtoErr(403, "PATH_OUTSIDE_ROOT", "transcript path outside allowed CLI root")
	}
	for _, obs := range e.observers {
		if obs.Harness() == ref.ObserverHarness {
			page, err := obs.ReadTranscript(ctx, ref, startIdx, limit)
			if err != nil {
				return nil, err
			}
			page.SubagentID = subagentID
			page.ServerTime = core.FormatTime(core.NowUTC())
			return page, nil
		}
	}
	return nil, core.NewProtoErr(404, "OBSERVER_NOT_FOUND", ref.ObserverHarness)
}

func encodeTranscriptCursor(nextIdx int) string {
	b, _ := json.Marshal(transcriptCursor{StartIndex: nextIdx})
	return base64.RawURLEncoding.EncodeToString(b)
}

// classifyUnfinishedStatus implements §5.2: NEVER uses agent.Status=="OFFLINE" alone to infer INTERRUPTED;
// requires OS-level parent CLI death proof (v3 cli_pid) or explicit DONE, else uses byte-offset growth clock.
func classifyUnfinishedStatus(agent core.UIAgent, lastGrowthAt, now time.Time, opts ObserverOptions) string {
	if agent.Status == core.StatusDone || agent.ShutdownReason == core.ShutdownReasonIntentional {
		return SubagentStatusInterrupted
	}
	if agent.CLIPID > 0 && agent.CLIStartedAtNS > 0 {
		sameLogon := opts.CurrentLogonID == "" || agent.LogonSessionID == "" || agent.LogonSessionID == opts.CurrentLogonID
		if !sameLogon || !opts.ProcAliveFn(agent.CLIPID, agent.CLIStartedAtNS) {
			return SubagentStatusInterrupted
		}
	}
	if !lastGrowthAt.IsZero() && now.Sub(lastGrowthAt) <= opts.StaleThreshold {
		return SubagentStatusRunning
	}
	return SubagentStatusStale
}

// isPathInsideRoot asserts via EvalSymlinks that candidate resides strictly within rootDir.
func isPathInsideRoot(candidate, rootDir string) bool {
	if strings.TrimSpace(candidate) == "" || strings.TrimSpace(rootDir) == "" {
		return false
	}
	evalRoot, err := filepath.EvalSymlinks(filepath.Clean(rootDir))
	if err != nil {
		return false
	}
	evalRoot, err = filepath.Abs(evalRoot)
	if err != nil {
		return false
	}
	evalCand, err := filepath.EvalSymlinks(filepath.Clean(candidate))
	if err != nil {
		return false
	}
	evalCand, err = filepath.Abs(evalCand)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(evalRoot, evalCand)
	if err != nil {
		return false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return false
	}
	return true
}

// workspaceMatches verifies that an observed CLI working directory matches (or sits inside) the swarm workspace root (D6).
func workspaceMatches(observedPath, workspaceRoot string) bool {
	obs := normalizeWorkspaceForCompare(observedPath)
	ws := normalizeWorkspaceForCompare(workspaceRoot)
	if obs == "" || ws == "" {
		return false
	}
	return obs == ws || strings.HasPrefix(obs, ws+"/")
}

func normalizeWorkspaceForCompare(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = filepath.FromSlash(p)
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	p = filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = filepath.Clean(resolved)
	}
	p = strings.TrimRight(filepath.ToSlash(p), "/")
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		p = strings.ToLower(p)
	}
	return p
}

// fileURIToLocalPath converts a file:// URI (Windows file:///C:/... or Unix file:///Users/...) to a local path.
func fileURIToLocalPath(rawURI string) string {
	u, err := url.Parse(strings.TrimSpace(rawURI))
	if err != nil || !strings.EqualFold(u.Scheme, "file") {
		return ""
	}
	p, err := url.PathUnescape(u.Path)
	if err != nil {
		p = u.Path
	}
	if runtime.GOOS == "windows" && len(p) >= 3 && p[0] == '/' && p[2] == ':' {
		p = p[1:]
	}
	return filepath.FromSlash(p)
}

// readBoundedJSONLFromOffset streams JSONL lines from startOffset with a hard 2 MB per-line cap.
// Lines exceeding maxLineBytes are discarded up to '\n' (incrementing skippedOversized) without aborting the file (§5.4/§5.5).
func readBoundedJSONLFromOffset(path string, startOffset int64, onLine func(line []byte)) (newOffset int64, skippedOversized int, fileSize int64, modTime time.Time, err error) {
	f, err := os.Open(path)
	if err != nil {
		return startOffset, 0, 0, time.Time{}, err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return startOffset, 0, 0, time.Time{}, err
	}
	fileSize = st.Size()
	modTime = st.ModTime().UTC()

	if startOffset < 0 || startOffset > fileSize {
		startOffset = 0
	}
	if startOffset > 0 {
		if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
			return startOffset, 0, fileSize, modTime, err
		}
	}

	reader := bufio.NewReaderSize(f, 64*1024)
	offset := startOffset
	var buf []byte

	for {
		buf = buf[:0]
		oversized := false
		var lineBytes int64
		var reachedEOF bool

		for {
			chunk, rerr := reader.ReadSlice('\n')
			lineBytes += int64(len(chunk))
			if !oversized {
				if len(buf)+len(chunk) > maxJSONLLineBytes {
					oversized = true
					buf = buf[:0]
				} else {
					buf = append(buf, chunk...)
				}
			}
			if rerr == nil {
				break
			}
			if errors.Is(rerr, bufio.ErrBufferFull) {
				continue
			}
			if errors.Is(rerr, io.EOF) {
				reachedEOF = true
				break
			}
			return offset, skippedOversized, fileSize, modTime, rerr
		}

		if lineBytes == 0 && reachedEOF {
			break
		}
		if oversized {
			skippedOversized++
			offset += lineBytes
			if reachedEOF {
				break
			}
			continue
		}

		trimmed := strings.TrimSpace(string(buf))
		if trimmed == "" {
			offset += lineBytes
			if reachedEOF {
				break
			}
			continue
		}
		// If at EOF without trailing newline and invalid JSON (partial mid-write line), hold offset for next poll.
		if reachedEOF && !strings.HasSuffix(string(buf), "\n") && !json.Valid([]byte(trimmed)) {
			break
		}
		onLine([]byte(trimmed))
		offset += lineBytes
		if reachedEOF {
			break
		}
	}
	return offset, skippedOversized, fileSize, modTime, nil
}
