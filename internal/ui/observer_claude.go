package ui

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

type claudeMeta struct {
	AgentType         string `json:"agentType"`
	Description       string `json:"description"`
	ToolUseID         string `json:"toolUseId"`
	SpawnDepth        int    `json:"spawnDepth"`
	ParentAgentID     string `json:"parentAgentId"`
	RequestShape      string `json:"requestShape"`
	Model             string `json:"model"`
	PickedEffortModel string `json:"pickedEffortModel"`
	Finished          *bool  `json:"finished"`
}

type claudeUsage struct {
	InputTokens         int64 `json:"input_tokens"`
	OutputTokens        int64 `json:"output_tokens"`
	CacheCreationTokens int64 `json:"cache_creation_input_tokens"`
	CacheReadTokens     int64 `json:"cache_read_input_tokens"`
}

type claudeSubagentFileCache struct {
	offset           int64
	lastGrowthAt     time.Time
	firstCWD         string
	firstCWDSeen     bool
	startedAt        string
	updatedAt        string
	stepCount        int
	finalText        string
	skippedOversized int
	usageByMsgID     map[string]claudeUsage
	fallbackMsgSeq   int
}

type claudeParentCache struct {
	offset      int64
	toolResults map[string]bool
	killedTasks map[string]bool
}

var (
	claudeTaskIDRe = regexp.MustCompile(`<task-id>([^<\s]+)</task-id>`)
	claudeStatusRe = regexp.MustCompile(`<status>([^<\s]+)</status>`)
)

// ClaudeObserver observes Claude Code native sub-agents strictly read-only per verified G0-2 rules.
type ClaudeObserver struct {
	mu          sync.Mutex
	dirCache    map[string]string                   // key: agentID+"|"+sessionRef -> resolved subagents dir
	fileCaches  map[string]*claudeSubagentFileCache // key: jsonl file path
	parentCache map[string]*claudeParentCache       // key: parent session jsonl path
}

func NewClaudeObserver() *ClaudeObserver {
	return &ClaudeObserver{
		dirCache:    make(map[string]string),
		fileCaches:  make(map[string]*claudeSubagentFileCache),
		parentCache: make(map[string]*claudeParentCache),
	}
}

func (o *ClaudeObserver) Harness() string { return "claude-code" }

func (o *ClaudeObserver) Matches(cliHarness string) bool {
	h := strings.ToLower(strings.TrimSpace(cliHarness))
	return h == "claude-code" || h == "claude" || strings.HasPrefix(h, "claude-")
}

func resolveClaudeProjectsRoot(override string) string {
	if strings.TrimSpace(override) != "" {
		return filepath.Clean(override)
	}
	if cfgDir := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); cfgDir != "" {
		return filepath.Join(cfgDir, "projects")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".claude", "projects")
}

func encodeClaudeProjectDir(workspaceRoot string) string {
	clean := filepath.Clean(filepath.FromSlash(workspaceRoot))
	var b strings.Builder
	for _, r := range clean {
		if r == ':' || r == '\\' || r == '/' {
			b.WriteByte('-')
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func (o *ClaudeObserver) resolveSubagentsDir(projectsRoot, agentID, sessionRef, workspaceRoot string) (subDir, parentJSONL string, ok bool) {
	cacheKey := projectsRoot + "|" + agentID + "|" + sessionRef
	o.mu.Lock()
	cached := o.dirCache[cacheKey]
	o.mu.Unlock()
	if cached != "" {
		if st, err := os.Stat(cached); err == nil && st.IsDir() && isPathInsideRoot(cached, projectsRoot) {
			sessionDir := filepath.Dir(cached)
			return cached, sessionDir + ".jsonl", true
		}
	}

	// 1. O(1) encoded CWD fast lookup.
	if encoded := encodeClaudeProjectDir(workspaceRoot); encoded != "" {
		cand := filepath.Join(projectsRoot, encoded, sessionRef, "subagents")
		if st, err := os.Stat(cand); err == nil && st.IsDir() && isPathInsideRoot(cand, projectsRoot) {
			o.mu.Lock()
			o.dirCache[cacheKey] = cand
			o.mu.Unlock()
			return cand, filepath.Join(projectsRoot, encoded, sessionRef+".jsonl"), true
		}
	}

	// 2. Fallback scan across projects/*/<sessionRef>/subagents (still strictly gated by D6 first-line cwd match!).
	entries, err := os.ReadDir(projectsRoot)
	if err != nil {
		return "", "", false
	}
	for _, de := range entries {
		if !de.IsDir() {
			continue
		}
		cand := filepath.Join(projectsRoot, de.Name(), sessionRef, "subagents")
		if st, err := os.Stat(cand); err == nil && st.IsDir() && isPathInsideRoot(cand, projectsRoot) {
			o.mu.Lock()
			o.dirCache[cacheKey] = cand
			o.mu.Unlock()
			return cand, filepath.Join(projectsRoot, de.Name(), sessionRef+".jsonl"), true
		}
	}
	return "", "", false
}

func (o *ClaudeObserver) updateParentTranscript(parentPath, projectsRoot string) (toolResults map[string]bool, killedTasks map[string]bool) {
	if parentPath == "" || !isPathInsideRoot(parentPath, projectsRoot) {
		return nil, nil
	}
	o.mu.Lock()
	pc := o.parentCache[parentPath]
	if pc == nil {
		pc = &claudeParentCache{
			toolResults: make(map[string]bool),
			killedTasks: make(map[string]bool),
		}
		o.parentCache[parentPath] = pc
	}
	startOffset := pc.offset
	o.mu.Unlock()

	newToolResults := make(map[string]bool)
	newKilledTasks := make(map[string]bool)
	newOffset, _, _, _, err := readBoundedJSONLFromOffset(parentPath, startOffset, func(line []byte) {
		var row struct {
			Type      string `json:"type"`
			Operation string `json:"operation"`
			Content   string `json:"content"`
			Message   struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &row) != nil {
			return
		}
		// G0-2: TaskStop records queue-operation lines with <task-id>ID</task-id> and <status>killed</status>.
		if row.Type == "queue-operation" && row.Content != "" {
			tm := claudeTaskIDRe.FindStringSubmatch(row.Content)
			sm := claudeStatusRe.FindStringSubmatch(row.Content)
			if len(tm) == 2 && len(sm) == 2 && strings.EqualFold(sm[1], "killed") {
				newKilledTasks[tm[1]] = true
			}
		}
		// Foreground completion fallback: tool_result blocks referencing tool_use_id.
		if len(row.Message.Content) > 0 && row.Message.Content[0] == '[' {
			var blocks []struct {
				Type      string `json:"type"`
				ToolUseID string `json:"tool_use_id"`
			}
			if json.Unmarshal(row.Message.Content, &blocks) == nil {
				for _, b := range blocks {
					if b.Type == "tool_result" && b.ToolUseID != "" {
						newToolResults[b.ToolUseID] = true
					}
				}
			}
		}
	})
	if err != nil {
		o.mu.Lock()
		defer o.mu.Unlock()
		return copyBoolMap(pc.toolResults), copyBoolMap(pc.killedTasks)
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	if newOffset < pc.offset {
		pc.toolResults = newToolResults
		pc.killedTasks = newKilledTasks
	} else {
		for k := range newToolResults {
			pc.toolResults[k] = true
		}
		for k := range newKilledTasks {
			pc.killedTasks[k] = true
		}
	}
	pc.offset = newOffset
	return copyBoolMap(pc.toolResults), copyBoolMap(pc.killedTasks)
}

func copyBoolMap(in map[string]bool) map[string]bool {
	out := make(map[string]bool, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (o *ClaudeObserver) Observe(ctx context.Context, agent core.UIAgent, workspaceRoot string, now time.Time, opts ObserverOptions) (AgentMirrorStatus, []NativeSubagentSummary, map[string]transcriptFileRef) {
	status := AgentMirrorStatus{
		ID:           agent.AgentID,
		AgentID:      agent.AgentID,
		MirrorStatus: MirrorStatusUnavailable,
		MirrorReason: "session_ref_missing",
	}
	if agent.RawResumeHandle == nil || !core.ValidResumeRefRe.MatchString(agent.RawResumeHandle.SessionRef) {
		return status, nil, nil
	}
	sessionRef := agent.RawResumeHandle.SessionRef

	projectsRoot := resolveClaudeProjectsRoot(opts.ClaudeProjectsRoot)
	if projectsRoot == "" {
		status.MirrorReason = "artifacts_not_found"
		return status, nil, nil
	}

	subDir, parentJSONL, ok := o.resolveSubagentsDir(projectsRoot, agent.AgentID, sessionRef, workspaceRoot)
	if !ok {
		status.MirrorReason = "artifacts_not_found"
		return status, nil, nil
	}

	dirEntries, err := os.ReadDir(subDir)
	if err != nil {
		status.MirrorStatus = MirrorStatusError
		status.MirrorReason = "read_error"
		return status, nil, nil
	}

	parentToolResults, parentKilledTasks := o.updateParentTranscript(parentJSONL, projectsRoot)

	var (
		summaries        []NativeSubagentSummary
		refs             = make(map[string]transcriptFileRef)
		seenMetaFiles    int
		workspaceMismCnt int
	)

	for _, de := range dirEntries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasPrefix(name, "agent-") || !strings.HasSuffix(name, ".meta.json") {
			continue
		}
		seenMetaFiles++
		agentShortID := strings.TrimSuffix(strings.TrimPrefix(name, "agent-"), ".meta.json")
		if agentShortID == "" {
			continue
		}
		metaPath := filepath.Join(subDir, name)
		jsonlPath := filepath.Join(subDir, "agent-"+agentShortID+".jsonl")
		if !isPathInsideRoot(metaPath, projectsRoot) || !isPathInsideRoot(jsonlPath, projectsRoot) {
			continue
		}

		// G0-2: Always re-read meta.json (finished=true is NOT terminal; DONE->RUNNING is legal).
		metaBytes, merr := os.ReadFile(metaPath)
		if merr != nil {
			continue
		}
		var meta claudeMeta
		if json.Unmarshal(metaBytes, &meta) != nil {
			continue
		}

		fc, fOk := o.updateSubagentJSONL(jsonlPath, now)
		if !fOk {
			continue
		}

		// D6: Mandatory first-line cwd verification against workspaceRoot.
		if !fc.firstCWDSeen || !workspaceMatches(fc.firstCWD, workspaceRoot) {
			workspaceMismCnt++
			continue
		}

		// Sum deduplicated per-message.id token usage (required: prevents ~2x streaming double-count).
		var usage SubagentTokenUsage
		for _, u := range fc.usageByMsgID {
			usage.InputTokens += u.InputTokens
			usage.OutputTokens += u.OutputTokens
			usage.CacheCreationTokens += u.CacheCreationTokens
			usage.CacheReadTokens += u.CacheReadTokens
		}
		usage.NonCacheTokens = usage.InputTokens + usage.OutputTokens
		usage.CumulativeWithCacheReads = usage.InputTokens + usage.OutputTokens + usage.CacheCreationTokens + usage.CacheReadTokens

		// Determine status per D2 + verified G0-2 rules.
		var subStatus string
		var finishedAt string
		switch {
		case meta.Finished != nil && *meta.Finished:
			subStatus = SubagentStatusDone
			finishedAt = fc.updatedAt
		case parentKilledTasks[agentShortID]:
			subStatus = SubagentStatusKilled
			finishedAt = fc.updatedAt
		case strings.EqualFold(meta.RequestShape, "foreground") && meta.ToolUseID != "" && parentToolResults[meta.ToolUseID]:
			// Rule 2 strictly limited to foreground (D2: background writes tool_result at launch!).
			subStatus = SubagentStatusDone
			finishedAt = fc.updatedAt
		default:
			subStatus = classifyUnfinishedStatus(agent, fc.lastGrowthAt, now, opts)
		}

		model := meta.PickedEffortModel
		if model == "" {
			model = meta.Model
		}
		depth := meta.SpawnDepth
		if depth <= 0 {
			depth = 1
		}
		subID := "native:claude:" + agentShortID
		parentSubID := ""
		if strings.TrimSpace(meta.ParentAgentID) != "" {
			parentSubID = "native:claude:" + strings.TrimSpace(meta.ParentAgentID)
		}

		titleRaw := meta.Description
		if titleRaw == "" {
			titleRaw = meta.AgentType
		}
		titleRed, red1 := RedactText(titleRaw)
		titleClip, _ := TruncateRunes(titleRed, maxTitleRunes)

		sumRed, red2 := RedactText(fc.finalText)
		sumClip, _ := TruncateRunes(sumRed, maxSummaryRunes)

		summaries = append(summaries, NativeSubagentSummary{
			ID:                    subID,
			SubagentID:            subID,
			Source:                "native",
			ParentAgentID:         agent.AgentID,
			ParentSubagentID:      parentSubID,
			Depth:                 depth,
			CLIHarness:            "claude-code",
			AgentType:             meta.AgentType,
			Title:                 titleClip,
			Model:                 model,
			RequestShape:          meta.RequestShape,
			Status:                subStatus,
			StartedAt:             fc.startedAt,
			UpdatedAt:             fc.updatedAt,
			FinishedAt:            finishedAt,
			StepCount:             fc.stepCount,
			TokenUsage:            usage,
			FinalSummary:          sumClip,
			Redacted:              red1 || red2,
			TranscriptAvailable:   opts.TranscriptsEnabled,
			SkippedOversizedLines: fc.skippedOversized,
		})
		refs[subID] = transcriptFileRef{
			ObserverHarness: o.Harness(),
			FilePath:        jsonlPath,
			RootDir:         projectsRoot,
		}
	}

	if len(summaries) == 0 && seenMetaFiles > 0 && workspaceMismCnt == seenMetaFiles {
		status.MirrorStatus = MirrorStatusUnavailable
		status.MirrorReason = "workspace_mismatch"
		return status, nil, nil
	}
	status.MirrorStatus = MirrorStatusActive
	status.MirrorReason = "ok"
	status.MirrorCount = len(summaries)
	return status, summaries, refs
}

func (o *ClaudeObserver) updateSubagentJSONL(jsonlPath string, now time.Time) (claudeSubagentFileCache, bool) {
	o.mu.Lock()
	fc := o.fileCaches[jsonlPath]
	if fc == nil {
		fc = &claudeSubagentFileCache{usageByMsgID: make(map[string]claudeUsage)}
		o.fileCaches[jsonlPath] = fc
	}
	startOffset := fc.offset
	o.mu.Unlock()

	st, err := os.Stat(jsonlPath)
	if err != nil {
		return claudeSubagentFileCache{}, false
	}
	reparse := st.Size() < startOffset
	if reparse {
		startOffset = 0
	}

	// Copy working state so parsing runs unlocked.
	work := claudeSubagentFileCache{
		offset:           startOffset,
		lastGrowthAt:     fc.lastGrowthAt,
		firstCWD:         fc.firstCWD,
		firstCWDSeen:     fc.firstCWDSeen,
		startedAt:        fc.startedAt,
		updatedAt:        fc.updatedAt,
		stepCount:        fc.stepCount,
		finalText:        fc.finalText,
		skippedOversized: fc.skippedOversized,
		usageByMsgID:     make(map[string]claudeUsage, len(fc.usageByMsgID)),
		fallbackMsgSeq:   fc.fallbackMsgSeq,
	}
	if reparse {
		work = claudeSubagentFileCache{usageByMsgID: make(map[string]claudeUsage)}
	} else {
		o.mu.Lock()
		for k, v := range fc.usageByMsgID {
			work.usageByMsgID[k] = v
		}
		o.mu.Unlock()
	}

	prevOffset := startOffset
	newOffset, skipped, _, modTime, err := readBoundedJSONLFromOffset(jsonlPath, startOffset, func(line []byte) {
		var row struct {
			Type      string `json:"type"`
			CWD       string `json:"cwd"`
			Timestamp string `json:"timestamp"`
			Message   struct {
				ID      string          `json:"id"`
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
				Usage   *claudeUsage    `json:"usage"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &row) != nil {
			return
		}
		if !work.firstCWDSeen {
			work.firstCWDSeen = true
			work.firstCWD = strings.TrimSpace(row.CWD)
		}
		if row.Timestamp != "" {
			if work.startedAt == "" {
				work.startedAt = row.Timestamp
			}
			work.updatedAt = row.Timestamp
		}
		if row.Type == "assistant" || row.Message.Role == "assistant" {
			work.stepCount++
			if row.Message.Usage != nil {
				key := row.Message.ID
				if key == "" {
					work.fallbackMsgSeq++
					key = fmt.Sprintf("_anon_%d", work.fallbackMsgSeq)
				}
				// Last record per message.id wins (deduplicates streaming chunks!).
				work.usageByMsgID[key] = *row.Message.Usage
			}
			if txt := extractClaudeContentText(row.Message.Content); txt != "" {
				work.finalText = txt
			}
		}
	})
	if err != nil {
		return claudeSubagentFileCache{}, false
	}

	work.offset = newOffset
	work.skippedOversized += skipped
	if prevOffset == 0 && work.lastGrowthAt.IsZero() {
		// Bootstrap growth clock from file modTime on initial discovery, then track strictly by byte-offset growth (§5.2).
		work.lastGrowthAt = modTime
	} else if newOffset > prevOffset {
		work.lastGrowthAt = now
	}

	o.mu.Lock()
	o.fileCaches[jsonlPath] = &work
	o.mu.Unlock()
	return work, true
}

func extractClaudeContentText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return strings.TrimSpace(s)
		}
		return ""
	}
	if raw[0] == '[' {
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &blocks) == nil {
			var parts []string
			for _, b := range blocks {
				if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
					parts = append(parts, strings.TrimSpace(b.Text))
				}
			}
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

func extractClaudeToolNames(raw json.RawMessage) []string {
	out := []string{}
	if len(raw) == 0 || raw[0] != '[' {
		return out
	}
	var blocks []struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &blocks) == nil {
		for _, b := range blocks {
			if b.Type == "tool_use" && b.Name != "" {
				out = append(out, b.Name)
			}
		}
	}
	return out
}

func (o *ClaudeObserver) ReadTranscript(ctx context.Context, ref transcriptFileRef, startIndex, limit int) (*TranscriptPage, error) {
	turns := []TranscriptTurn{}
	idx := 0
	hasMore := false

	_, skipped, _, _, err := readBoundedJSONLFromOffset(ref.FilePath, 0, func(line []byte) {
		var row struct {
			Type      string `json:"type"`
			Timestamp string `json:"timestamp"`
			Message   struct {
				Role    string          `json:"role"`
				Model   string          `json:"model"`
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &row) != nil {
			return
		}
		role := row.Message.Role
		if role == "" {
			role = row.Type
		}
		txt := extractClaudeContentText(row.Message.Content)
		tools := extractClaudeToolNames(row.Message.Content)
		if txt == "" && len(tools) == 0 {
			return
		}
		curIdx := idx
		idx++
		if curIdx < startIndex {
			return
		}
		if len(turns) >= limit {
			hasMore = true
			return
		}
		redText, wasRed := RedactText(txt)
		trunc := false
		if len(redText) > maxTranscriptTurnBytes {
			redText = redText[:maxTranscriptTurnBytes] + "\n… [truncated]"
			trunc = true
		}
		turns = append(turns, TranscriptTurn{
			ID:        fmt.Sprintf("turn-%d", curIdx),
			Index:     curIdx,
			Role:      role,
			Type:      row.Type,
			Model:     row.Message.Model,
			Timestamp: row.Timestamp,
			Text:      redText,
			ToolCalls: tools,
			Truncated: trunc,
			Redacted:  wasRed,
		})
	})
	if err != nil {
		return nil, err
	}
	page := &TranscriptPage{
		Turns:                 turns,
		SkippedOversizedLines: skipped,
	}
	if hasMore {
		page.NextCursor = encodeTranscriptCursor(startIndex + len(turns))
	}
	return page, nil
}
