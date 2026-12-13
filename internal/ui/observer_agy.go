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

var strictUUIDRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

type agySubagentDescriptorFile struct {
	ConversationID     string `json:"conversationId"`
	SubagentDescriptor struct {
		TypeName string `json:"typeName"`
		Role     string `json:"role"`
	} `json:"subagentDescriptor"`
	State          string   `json:"state"`
	SpawnStepIndex int      `json:"spawnStepIndex"`
	WorkspaceURIs  []string `json:"workspaceUris"`
}

type agyTranscriptCache struct {
	offset           int64
	lastGrowthAt     time.Time
	lastSeen         time.Time
	model            string
	startedAt        string
	updatedAt        string
	stepCount        int
	inputTokens      int64
	outputTokens     int64
	cacheReadTokens  int64
	finalText        string
	lastStepType     string
	lastStepStatus   string
	lastStepHasTools bool
	skippedOversized int
}

// AgyObserver observes Antigravity CLI native sub-agents strictly read-only per verified G0-3 layout.
type AgyObserver struct {
	mu         sync.Mutex
	fileCaches map[string]*agyTranscriptCache // key: transcript.jsonl path
}

func NewAgyObserver() *AgyObserver {
	return &AgyObserver{
		fileCaches: make(map[string]*agyTranscriptCache),
	}
}

func (o *AgyObserver) Harness() string { return "antigravity-cli" }

func (o *AgyObserver) Matches(cliHarness string) bool {
	h := strings.ToLower(strings.TrimSpace(cliHarness))
	return h == "antigravity-cli" || h == "antigravity" || h == "agy"
}

func resolveAgyBrainRoot(override string) string {
	if strings.TrimSpace(override) != "" {
		return filepath.Clean(override)
	}
	if appDir := strings.TrimSpace(os.Getenv("ANTIGRAVITY_APP_DATA_DIR")); appDir != "" {
		return filepath.Join(appDir, "brain")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".gemini", "antigravity-cli", "brain")
}

func (o *AgyObserver) resolveRootConvID(agent core.UIAgent, brainRoot string) (string, bool) {
	if agent.RawResumeHandle != nil && core.ValidResumeRefRe.MatchString(agent.RawResumeHandle.SessionRef) {
		return agent.RawResumeHandle.SessionRef, true
	}
	// Schema v2 fallback: session_id ONLY if strict UUID AND transcript.jsonl exists under brainRoot.
	if strictUUIDRe.MatchString(agent.SessionID) {
		logPath := filepath.Join(brainRoot, agent.SessionID, ".system_generated", "logs", "transcript.jsonl")
		if st, err := os.Stat(logPath); err == nil && !st.IsDir() && isPathInsideRoot(logPath, brainRoot) {
			return agent.SessionID, true
		}
	}
	return "", false
}

func (o *AgyObserver) Observe(ctx context.Context, agent core.UIAgent, workspaceRoot string, now time.Time, opts ObserverOptions) (AgentMirrorStatus, []NativeSubagentSummary, map[string]transcriptFileRef) {
	status := AgentMirrorStatus{
		ID:           agent.AgentID,
		AgentID:      agent.AgentID,
		MirrorStatus: MirrorStatusUnavailable,
		MirrorReason: "session_ref_missing",
	}
	brainRoot := resolveAgyBrainRoot(opts.AgyBrainRoot)
	if brainRoot == "" {
		status.MirrorReason = "artifacts_not_found"
		return status, nil, nil
	}
	rootConvID, ok := o.resolveRootConvID(agent, brainRoot)
	if !ok {
		return status, nil, nil
	}
	rootDir := filepath.Join(brainRoot, rootConvID)
	if st, err := os.Stat(rootDir); err != nil || !st.IsDir() || !isPathInsideRoot(rootDir, brainRoot) {
		status.MirrorReason = "artifacts_not_found"
		return status, nil, nil
	}

	var (
		summaries        []NativeSubagentSummary
		refs             = make(map[string]transcriptFileRef)
		visited          = map[string]bool{rootConvID: true}
		seenDescriptors  int
		workspaceMismCnt int
	)

	var walk func(parentConvID, parentSubagentID string, depth int)
	walk = func(parentConvID, parentSubagentID string, depth int) {
		if depth > maxSubagentDepth {
			return
		}
		subDir := filepath.Join(brainRoot, parentConvID, ".system_generated", "subagents")
		entries, err := os.ReadDir(subDir)
		if err != nil {
			return
		}
		for _, de := range entries {
			if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
				continue
			}
			descPath := filepath.Join(subDir, de.Name())
			if !isPathInsideRoot(descPath, brainRoot) {
				continue
			}
			seenDescriptors++
			raw, rerr := readFileBounded(descPath, maxObserverMetaBytes)
			if rerr != nil {
				continue
			}
			var desc agySubagentDescriptorFile
			if json.Unmarshal(raw, &desc) != nil {
				continue
			}
			childID := strings.TrimSpace(desc.ConversationID)
			if !core.ValidResumeRefRe.MatchString(childID) || visited[childID] {
				continue
			}

			// D6: Mandatory workspaceUris check against swarm workspaceRoot.
			wsOK := false
			for _, u := range desc.WorkspaceURIs {
				if localPath := fileURIToLocalPath(u); localPath != "" && workspaceMatches(localPath, workspaceRoot) {
					wsOK = true
					break
				}
			}
			if !wsOK {
				workspaceMismCnt++
				continue
			}
			visited[childID] = true

			childLogPath := filepath.Join(brainRoot, childID, ".system_generated", "logs", "transcript.jsonl")
			var fc agyTranscriptCache
			logReadable := false
			if isPathInsideRoot(childLogPath, brainRoot) {
				fc, logReadable = o.updateTranscript(childLogPath, now)
			}

			// G0-3 verified status rules:
			// 1. descriptor state != SUBAGENT_STATE_ALIVE (e.g. SUBAGENT_STATE_KILLED) -> KILLED
			// 2. last step is PLANNER_RESPONSE status=DONE with empty tool_calls -> DONE
			// 3. otherwise shared §5.2 unfinished classifier (INTERRUPTED / RUNNING / STALE)
			var subStatus string
			var finishedAt string
			switch {
			case desc.State != "" && desc.State != "SUBAGENT_STATE_ALIVE":
				subStatus = SubagentStatusKilled
				finishedAt = fc.updatedAt
			case logReadable && fc.lastStepType == "PLANNER_RESPONSE" && fc.lastStepStatus == "DONE" && !fc.lastStepHasTools:
				subStatus = SubagentStatusDone
				finishedAt = fc.updatedAt
			default:
				subStatus = classifyUnfinishedStatus(agent, fc.lastGrowthAt, now, opts)
			}

			subID := "native:agy:" + childID
			titleRaw := desc.SubagentDescriptor.Role
			if titleRaw == "" {
				titleRaw = desc.SubagentDescriptor.TypeName
			}
			titleRed, red1 := RedactText(titleRaw)
			titleClip, _ := TruncateRunes(titleRed, maxTitleRunes)

			sumRed, red2 := RedactText(fc.finalText)
			sumClip, _ := TruncateRunes(sumRed, maxSummaryRunes)

			// Item 4: Redact and cap metadata fields served from descriptor/transcript files.
			agentTypeRed, red3 := RedactText(desc.SubagentDescriptor.TypeName)
			agentTypeClip, _ := TruncateRunes(agentTypeRed, 64)
			modelRed, red4 := RedactText(fc.model)
			modelClip, _ := TruncateRunes(modelRed, 80)

			usage := SubagentTokenUsage{
				InputTokens:              fc.inputTokens,
				OutputTokens:             fc.outputTokens,
				CacheReadTokens:          fc.cacheReadTokens,
				NonCacheTokens:           fc.inputTokens + fc.outputTokens,
				CumulativeWithCacheReads: fc.inputTokens + fc.outputTokens + fc.cacheReadTokens,
			}

			summaries = append(summaries, NativeSubagentSummary{
				ID:                    subID,
				SubagentID:            subID,
				Source:                "native",
				ParentAgentID:         agent.AgentID,
				ParentSubagentID:      parentSubagentID,
				Depth:                 depth,
				CLIHarness:            "antigravity-cli",
				AgentType:             agentTypeClip,
				Title:                 titleClip,
				Model:                 modelClip,
				RequestShape:          "background",
				Status:                subStatus,
				StartedAt:             fc.startedAt,
				UpdatedAt:             fc.updatedAt,
				FinishedAt:            finishedAt,
				StepCount:             fc.stepCount,
				TokenUsage:            usage,
				FinalSummary:          sumClip,
				Redacted:              red1 || red2 || red3 || red4,
				TranscriptAvailable:   opts.TranscriptsEnabled && logReadable,
				SkippedOversizedLines: fc.skippedOversized,
			})
			if logReadable {
				refs[subID] = transcriptFileRef{
					ObserverHarness: o.Harness(),
					FilePath:        childLogPath,
					RootDir:         brainRoot,
				}
			}

			// Recurse for nested sub-sub-agents (depth + 1).
			walk(childID, subID, depth+1)
		}
	}

	walk(rootConvID, "", 1)

	if len(summaries) == 0 && seenDescriptors > 0 && workspaceMismCnt == seenDescriptors {
		status.MirrorStatus = MirrorStatusUnavailable
		status.MirrorReason = "workspace_mismatch"
		return status, nil, nil
	}
	status.MirrorStatus = MirrorStatusActive
	status.MirrorReason = "ok"
	status.MirrorCount = len(summaries)
	return status, summaries, refs
}

func (o *AgyObserver) updateTranscript(logPath string, now time.Time) (agyTranscriptCache, bool) {
	st, err := os.Stat(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			o.mu.Lock()
			delete(o.fileCaches, logPath)
			o.mu.Unlock()
		}
		return agyTranscriptCache{}, false
	}

	o.mu.Lock()
	fc := o.fileCaches[logPath]
	var work agyTranscriptCache
	if fc != nil && st.Size() >= fc.offset {
		work = *fc
	}
	o.mu.Unlock()
	prevOffset := work.offset

	newOffset, skipped, _, modTime, err := readBoundedJSONLFromOffset(logPath, work.offset, func(line []byte) {
		var step struct {
			StepIndex       int             `json:"step_index"`
			Source          string          `json:"source"`
			Type            string          `json:"type"`
			Status          string          `json:"status"`
			CreatedAt       string          `json:"created_at"`
			Model           string          `json:"model"`
			InputTokens     int64           `json:"input_tokens"`
			CacheReadTokens int64           `json:"cache_read_tokens"`
			OutputTokens    int64           `json:"output_tokens"`
			Content         string          `json:"content"`
			ToolCalls       json.RawMessage `json:"tool_calls"`
		}
		if json.Unmarshal(line, &step) != nil {
			return
		}
		work.stepCount++
		work.lastStepType = step.Type
		work.lastStepStatus = step.Status
		hasTools := false
		if len(step.ToolCalls) > 0 && strings.TrimSpace(string(step.ToolCalls)) != "null" && strings.TrimSpace(string(step.ToolCalls)) != "[]" {
			hasTools = true
		}
		work.lastStepHasTools = hasTools

		if step.CreatedAt != "" {
			if work.startedAt == "" {
				work.startedAt = step.CreatedAt
			}
			work.updatedAt = step.CreatedAt
		}
		if step.Model != "" {
			work.model = step.Model
		}
		if step.Type == "PLANNER_RESPONSE" {
			work.inputTokens += step.InputTokens
			work.cacheReadTokens += step.CacheReadTokens
			work.outputTokens += step.OutputTokens
			if strings.TrimSpace(step.Content) != "" {
				work.finalText = strings.TrimSpace(step.Content)
			}
		}
	})
	if err != nil {
		return agyTranscriptCache{}, false
	}

	work.offset = newOffset
	work.skippedOversized += skipped
	work.lastSeen = now
	if prevOffset == 0 && work.lastGrowthAt.IsZero() {
		work.lastGrowthAt = modTime
	} else if newOffset > prevOffset {
		work.lastGrowthAt = now
	}

	o.mu.Lock()
	o.fileCaches[logPath] = &work
	if len(o.fileCaches) > maxObserverCacheEntries {
		for k, v := range o.fileCaches {
			if k != logPath && now.Sub(v.lastSeen) > observerCacheTTL {
				delete(o.fileCaches, k)
			}
		}
		for len(o.fileCaches) > maxObserverCacheEntries {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range o.fileCaches {
				if k == logPath {
					continue
				}
				if oldestKey == "" || v.lastSeen.Before(oldestTime) {
					oldestKey = k
					oldestTime = v.lastSeen
				}
			}
			if oldestKey == "" {
				break
			}
			delete(o.fileCaches, oldestKey)
		}
	}
	o.mu.Unlock()
	return work, true
}

func (o *AgyObserver) ReadTranscript(ctx context.Context, ref transcriptFileRef, startIndex int, startOffset int64, limit int) (*TranscriptPage, error) {
	turns := []TranscriptTurn{}
	idx := 0
	if startOffset > 0 {
		idx = startIndex
	}
	hasMore := false
	var nextOffset int64

	_, skipped, _, _, err := readBoundedJSONLWithControl(ctx, ref.FilePath, startOffset, false, func(line []byte, lineStart int64) bool {
		var step struct {
			StepIndex int    `json:"step_index"`
			Source    string `json:"source"`
			Type      string `json:"type"`
			Status    string `json:"status"`
			CreatedAt string `json:"created_at"`
			Model     string `json:"model"`
			Content   string `json:"content"`
			ToolCalls []struct {
				Name string `json:"name"`
			} `json:"tool_calls"`
		}
		if json.Unmarshal(line, &step) != nil {
			return true
		}
		tools := make([]string, 0, len(step.ToolCalls))
		toolsRed := false
		for _, tc := range step.ToolCalls {
			if strings.TrimSpace(tc.Name) != "" {
				r, c := RedactText(tc.Name)
				if c {
					toolsRed = true
				}
				r, _ = TruncateRunes(r, maxToolCallRunes)
				tools = append(tools, r)
			}
		}
		txt := strings.TrimSpace(step.Content)
		if txt == "" && len(tools) == 0 {
			return true
		}
		curIdx := idx
		idx++
		if startOffset == 0 && curIdx < startIndex {
			return true
		}
		if len(turns) >= limit {
			hasMore = true
			nextOffset = lineStart
			return false
		}
		redText, r1 := RedactText(txt)
		redText, trunc := truncateUTF8Bytes(redText, maxTranscriptTurnBytes)
		role := strings.ToLower(step.Source)
		if role == "model" {
			role = "assistant"
		}
		redRole, r2 := RedactText(role)
		redRole, _ = TruncateRunes(redRole, 32)
		redType, r3 := RedactText(step.Type)
		redType, _ = TruncateRunes(redType, 48)
		redModel, r4 := RedactText(step.Model)
		redModel, _ = TruncateRunes(redModel, 80)

		turns = append(turns, TranscriptTurn{
			ID:        fmt.Sprintf("step-%d", step.StepIndex),
			Index:     curIdx,
			Role:      redRole,
			Type:      redType,
			Model:     redModel,
			Timestamp: step.CreatedAt,
			Text:      redText,
			ToolCalls: tools,
			Truncated: trunc,
			Redacted:  r1 || r2 || r3 || r4 || toolsRed,
		})
		return true
	})
	if err != nil {
		return nil, err
	}
	page := &TranscriptPage{
		Turns:                 turns,
		SkippedOversizedLines: skipped,
	}
	if hasMore {
		page.NextCursor = encodeTranscriptCursor(startIndex+len(turns), nextOffset)
	}
	return page, nil
}
