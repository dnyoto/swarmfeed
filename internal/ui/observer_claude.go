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
	lastSeen         time.Time
	firstCWD         string
	firstCWDSeen     bool
	startedAt        string
	updatedAt        string
	stepCount        int
	finalText        string
	skippedOversized int
	usageByMsgID     map[string]claudeUsage
	fallbackMsgSeq   int

	// H2: Per-file (size, mtime) cache so unchanged files require 0 opens, 0 parses, and 0 regex work.
	jsonlCached  bool
	jsonlSize    int64
	jsonlMtimeNS int64
	cachedUsage  SubagentTokenUsage
	cachedSum    string
	cachedSumRed bool

	metaCached     bool
	metaSize       int64
	metaMtimeNS    int64
	meta           claudeMeta
	cachedTitle    string
	cachedType     string
	cachedModel    string
	cachedShape    string
	cachedMetaRed  bool
	wsCheckedRoot  string
	wsMatched      bool
}

type claudeParentCache struct {
	offset      int64
	fileSize    int64
	mtimeNS     int64
	lastSeen    time.Time
	toolResults map[string]bool
	killedTasks map[string]bool
}

type dirFileMeta struct {
	size      int64
	mtimeNS   int64
	isSymlink bool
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

func (o *ClaudeObserver) updateParentTranscript(parentPath, projectsRoot string, now time.Time) (toolResults map[string]bool, killedTasks map[string]bool) {
	if parentPath == "" {
		return nil, nil
	}
	st, serr := os.Lstat(parentPath)
	if serr != nil {
		if os.IsNotExist(serr) {
			o.mu.Lock()
			delete(o.parentCache, parentPath)
			o.mu.Unlock()
		}
		return nil, nil
	}
	if st.Mode()&os.ModeSymlink != 0 {
		if !isPathInsideRoot(parentPath, projectsRoot) {
			return nil, nil
		}
		st, serr = os.Stat(parentPath)
		if serr != nil {
			return nil, nil
		}
	}
	curSize := st.Size()
	curMtimeNS := st.ModTime().UTC().UnixNano()

	o.mu.Lock()
	pc := o.parentCache[parentPath]
	if pc != nil && pc.fileSize == curSize && pc.mtimeNS == curMtimeNS {
		pc.lastSeen = now
		tr := copyBoolMap(pc.toolResults)
		kt := copyBoolMap(pc.killedTasks)
		o.mu.Unlock()
		return tr, kt
	}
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
		if os.IsNotExist(err) {
			delete(o.parentCache, parentPath)
			return nil, nil
		}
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
	pc.fileSize = curSize
	pc.mtimeNS = curMtimeNS
	pc.lastSeen = now
	if len(o.parentCache) > maxObserverCacheEntries {
		for k, v := range o.parentCache {
			if k != parentPath && now.Sub(v.lastSeen) > observerCacheTTL {
				delete(o.parentCache, k)
			}
		}
	}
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

	parentToolResults, parentKilledTasks := o.updateParentTranscript(parentJSONL, projectsRoot, now)

	// H2: Index (size, mtime, isSymlink) directly from os.ReadDir entries (zero extra CreateFile/EvalSymlinks
	// per regular file since subDir is already verified inside projectsRoot).
	dirMeta := make(map[string]dirFileMeta, len(dirEntries))
	for _, de := range dirEntries {
		if de.IsDir() {
			continue
		}
		isSym := de.Type()&os.ModeSymlink != 0
		info, ierr := de.Info()
		if ierr != nil {
			continue
		}
		if isSym {
			// For symlinks, stat the target for accurate size/mtime.
			if st, serr := os.Stat(filepath.Join(subDir, de.Name())); serr == nil && !st.IsDir() {
				info = st
			} else {
				continue
			}
		}
		dirMeta[de.Name()] = dirFileMeta{
			size:      info.Size(),
			mtimeNS:   info.ModTime().UTC().UnixNano(),
			isSymlink: isSym,
		}
	}

	// Snapshot existing per-file cache entries once under lock to avoid 1,500+ lock/unlock round trips.
	o.mu.Lock()
	cachedSnap := make(map[string]*claudeSubagentFileCache, len(dirMeta)/2+1)
	for name := range dirMeta {
		if !strings.HasPrefix(name, "agent-") || !strings.HasSuffix(name, ".meta.json") {
			continue
		}
		shortID := strings.TrimSuffix(strings.TrimPrefix(name, "agent-"), ".meta.json")
		if shortID == "" {
			continue
		}
		jp := filepath.Join(subDir, "agent-"+shortID+".jsonl")
		if fc, ok := o.fileCaches[jp]; ok {
			cachedSnap[jp] = fc
		}
	}
	o.mu.Unlock()

	var (
		summaries        []NativeSubagentSummary
		refs             = make(map[string]transcriptFileRef)
		seenFiles        = make(map[string]bool, len(dirMeta)/2+1)
		updatedCaches    = make(map[string]*claudeSubagentFileCache)
		seenMetaFiles    int
		workspaceMismCnt int
	)

	for name, metaInfo := range dirMeta {
		if !strings.HasPrefix(name, "agent-") || !strings.HasSuffix(name, ".meta.json") {
			continue
		}
		seenMetaFiles++
		agentShortID := strings.TrimSuffix(strings.TrimPrefix(name, "agent-"), ".meta.json")
		if agentShortID == "" {
			continue
		}
		jsonlName := "agent-" + agentShortID + ".jsonl"
		jsonlInfo, hasJSONL := dirMeta[jsonlName]
		if !hasJSONL {
			continue
		}
		metaPath := filepath.Join(subDir, name)
		jsonlPath := filepath.Join(subDir, jsonlName)
		if metaInfo.isSymlink && !isPathInsideRoot(metaPath, projectsRoot) {
			continue
		}
		if jsonlInfo.isSymlink && !isPathInsideRoot(jsonlPath, projectsRoot) {
			continue
		}
		seenFiles[jsonlPath] = true

		prevFC := cachedSnap[jsonlPath]
		var fc *claudeSubagentFileCache
		modified := false

		// 1. Check JSONL (size, mtime) cache — 0 file opens/parses when unchanged (H2)!
		if prevFC != nil && prevFC.jsonlCached && prevFC.jsonlSize == jsonlInfo.size && prevFC.jsonlMtimeNS == jsonlInfo.mtimeNS {
			fc = prevFC
		} else {
			parsed, fOk := parseClaudeSubagentJSONL(jsonlPath, prevFC, jsonlInfo.size, jsonlInfo.mtimeNS, now)
			if !fOk {
				continue
			}
			fc = parsed
			modified = true
		}

		// 2. Check meta.json (size, mtime) cache — re-reads immediately on ANY change (G0-2 DONE->RUNNING),
		//    0 file opens when unchanged (H2)!
		if !fc.metaCached || fc.metaSize != metaInfo.size || fc.metaMtimeNS != metaInfo.mtimeNS {
			metaBytes, merr := readFileBounded(metaPath, maxObserverMetaBytes)
			if merr != nil {
				continue
			}
			var meta claudeMeta
			if json.Unmarshal(metaBytes, &meta) != nil {
				continue
			}
			if !modified {
				cp := *fc
				fc = &cp
				modified = true
			}
			fc.meta = meta
			fc.metaSize = metaInfo.size
			fc.metaMtimeNS = metaInfo.mtimeNS
			fc.metaCached = true

			titleRaw := meta.Description
			if titleRaw == "" {
				titleRaw = meta.AgentType
			}
			titleRed, red1 := RedactText(titleRaw)
			fc.cachedTitle, _ = TruncateRunes(titleRed, maxTitleRunes)

			agentTypeRed, red3 := RedactText(meta.AgentType)
			fc.cachedType, _ = TruncateRunes(agentTypeRed, 64)

			modelRaw := meta.PickedEffortModel
			if modelRaw == "" {
				modelRaw = meta.Model
			}
			modelRed, red4 := RedactText(modelRaw)
			fc.cachedModel, _ = TruncateRunes(modelRed, 80)

			shapeRed, red5 := RedactText(meta.RequestShape)
			fc.cachedShape, _ = TruncateRunes(shapeRed, 32)
			fc.cachedMetaRed = red1 || red3 || red4 || red5
		}

		// 3. D6: Mandatory first-line cwd verification against workspaceRoot (cached per workspaceRoot).
		wsOK := false
		if fc.firstCWDSeen {
			if fc.wsCheckedRoot == workspaceRoot {
				wsOK = fc.wsMatched
			} else {
				wsOK = workspaceMatches(fc.firstCWD, workspaceRoot)
				if !modified {
					cp := *fc
					fc = &cp
					modified = true
				}
				fc.wsCheckedRoot = workspaceRoot
				fc.wsMatched = wsOK
			}
		}
		if modified {
			fc.lastSeen = now
			updatedCaches[jsonlPath] = fc
		}
		if !wsOK {
			workspaceMismCnt++
			continue
		}

		meta := fc.meta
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

		depth := meta.SpawnDepth
		if depth <= 0 {
			depth = 1
		}
		subID := "native:claude:" + agentShortID
		parentSubID := ""
		if strings.TrimSpace(meta.ParentAgentID) != "" {
			parentSubID = "native:claude:" + strings.TrimSpace(meta.ParentAgentID)
		}

		summaries = append(summaries, NativeSubagentSummary{
			ID:                    subID,
			SubagentID:            subID,
			Source:                "native",
			ParentAgentID:         agent.AgentID,
			ParentSubagentID:      parentSubID,
			Depth:                 depth,
			CLIHarness:            "claude-code",
			AgentType:             fc.cachedType,
			Title:                 fc.cachedTitle,
			Model:                 fc.cachedModel,
			RequestShape:          fc.cachedShape,
			Status:                subStatus,
			StartedAt:             fc.startedAt,
			UpdatedAt:             fc.updatedAt,
			FinishedAt:            finishedAt,
			StepCount:             fc.stepCount,
			TokenUsage:            fc.cachedUsage,
			FinalSummary:          fc.cachedSum,
			Redacted:              fc.cachedMetaRed || fc.cachedSumRed,
			TranscriptAvailable:   opts.TranscriptsEnabled,
			SkippedOversizedLines: fc.skippedOversized,
		})
		refs[subID] = transcriptFileRef{
			ObserverHarness: o.Harness(),
			FilePath:        jsonlPath,
			RootDir:         projectsRoot,
		}
	}

	// Commit modified entries + evict vanished caches in ONE lock acquisition.
	o.commitAndEvictCaches(subDir, seenFiles, updatedCaches, now)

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

func (o *ClaudeObserver) commitAndEvictCaches(subDir string, seenFiles map[string]bool, updated map[string]*claudeSubagentFileCache, now time.Time) {
	prefix := filepath.Clean(subDir) + string(filepath.Separator)
	o.mu.Lock()
	defer o.mu.Unlock()
	for k, v := range updated {
		o.fileCaches[k] = v
	}
	for k := range o.fileCaches {
		if strings.HasPrefix(k, prefix) && !seenFiles[k] {
			delete(o.fileCaches, k)
		}
	}
	if len(o.fileCaches) > maxObserverCacheEntries {
		for k, v := range o.fileCaches {
			if !seenFiles[k] && now.Sub(v.lastSeen) > observerCacheTTL {
				delete(o.fileCaches, k)
			}
		}
		for len(o.fileCaches) > maxObserverCacheEntries {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range o.fileCaches {
				if seenFiles[k] {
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
	if len(o.dirCache) > maxObserverCacheEntries {
		o.dirCache = make(map[string]string)
	}
}

func parseClaudeSubagentJSONL(jsonlPath string, prev *claudeSubagentFileCache, curSize, curMtimeNS int64, now time.Time) (*claudeSubagentFileCache, bool) {
	var work claudeSubagentFileCache
	if prev == nil || curSize < prev.offset {
		work = claudeSubagentFileCache{usageByMsgID: make(map[string]claudeUsage)}
		if prev != nil {
			// Preserve cached meta if only JSONL truncated.
			work.metaCached = prev.metaCached
			work.metaSize = prev.metaSize
			work.metaMtimeNS = prev.metaMtimeNS
			work.meta = prev.meta
			work.cachedTitle = prev.cachedTitle
			work.cachedType = prev.cachedType
			work.cachedModel = prev.cachedModel
			work.cachedShape = prev.cachedShape
			work.cachedMetaRed = prev.cachedMetaRed
		}
	} else {
		work = *prev
		work.usageByMsgID = make(map[string]claudeUsage, len(prev.usageByMsgID))
		for k, v := range prev.usageByMsgID {
			work.usageByMsgID[k] = v
		}
	}

	startOffset := work.offset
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
			work.wsCheckedRoot = "" // force workspace recheck on new firstCWD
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
		return nil, false
	}

	work.offset = newOffset
	work.skippedOversized += skipped
	work.jsonlCached = true
	work.jsonlSize = curSize
	work.jsonlMtimeNS = curMtimeNS
	work.lastSeen = now
	if prevOffset == 0 && work.lastGrowthAt.IsZero() {
		// Bootstrap growth clock from file modTime on initial discovery, then track strictly by byte-offset growth (§5.2).
		work.lastGrowthAt = modTime
	} else if newOffset > prevOffset {
		work.lastGrowthAt = now
	}

	// Precompute token sums and redacted final summary once on parse (H2).
	var usage SubagentTokenUsage
	for _, u := range work.usageByMsgID {
		usage.InputTokens += u.InputTokens
		usage.OutputTokens += u.OutputTokens
		usage.CacheCreationTokens += u.CacheCreationTokens
		usage.CacheReadTokens += u.CacheReadTokens
	}
	usage.NonCacheTokens = usage.InputTokens + usage.OutputTokens
	usage.CumulativeWithCacheReads = usage.InputTokens + usage.OutputTokens + usage.CacheCreationTokens + usage.CacheReadTokens
	work.cachedUsage = usage

	sumRed, red2 := RedactText(work.finalText)
	work.cachedSum, _ = TruncateRunes(sumRed, maxSummaryRunes)
	work.cachedSumRed = red2

	return &work, true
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

// extractClaudeToolCalls renders tool_use blocks as concise redacted strings ("ToolName: key input summary") (S2/Item 4).
func extractClaudeToolCalls(raw json.RawMessage) ([]string, bool) {
	out := []string{}
	anyRed := false
	if len(raw) == 0 || raw[0] != '[' {
		return out, false
	}
	var blocks []struct {
		Type  string          `json:"type"`
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return out, false
	}
	for _, b := range blocks {
		if b.Type != "tool_use" || strings.TrimSpace(b.Name) == "" {
			continue
		}
		summary := summarizeToolInput(b.Input)
		entry := strings.TrimSpace(b.Name)
		if summary != "" {
			entry += ": " + summary
		}
		red, c := RedactText(entry)
		if c {
			anyRed = true
		}
		clipped, _ := TruncateRunes(red, maxToolCallRunes)
		out = append(out, clipped)
	}
	return out, anyRed
}

var preferredToolInputKeys = []string{
	"command", "file_path", "path", "pattern", "query", "url",
	"description", "prompt", "glob", "subagent_type", "skill", "notebook_path",
}

func summarizeToolInput(raw json.RawMessage) string {
	if len(raw) == 0 || raw[0] != '{' {
		return ""
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil || len(m) == 0 {
		return ""
	}
	for _, k := range preferredToolInputKeys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok {
				s = singleLineCompact(s)
				if s != "" {
					return s
				}
			}
		}
	}
	return ""
}

func singleLineCompact(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if idx := strings.IndexAny(s, "\r\n"); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	return strings.Join(strings.Fields(s), " ")
}

// extractClaudeToolResults extracts shortened tool_result blocks from Claude "user" records (S2).
func extractClaudeToolResults(raw json.RawMessage) []string {
	if len(raw) == 0 || raw[0] != '[' {
		return nil
	}
	var blocks []struct {
		Type    string          `json:"type"`
		Content json.RawMessage `json:"content"`
		IsError bool            `json:"is_error"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return nil
	}
	var out []string
	for _, b := range blocks {
		if b.Type != "tool_result" {
			continue
		}
		body := extractClaudeContentText(b.Content)
		prefix := "[tool_result]"
		if b.IsError {
			prefix = "[tool_result error]"
		}
		if body == "" {
			out = append(out, prefix+" (empty)")
			continue
		}
		clipped, _ := TruncateRunes(body, maxToolResultRunes)
		out = append(out, prefix+" "+clipped)
	}
	return out
}

func (o *ClaudeObserver) ReadTranscript(ctx context.Context, ref transcriptFileRef, startIndex int, startOffset int64, limit int) (*TranscriptPage, error) {
	turns := []TranscriptTurn{}
	idx := 0
	if startOffset > 0 {
		idx = startIndex
	}
	hasMore := false
	var nextOffset int64

	_, skipped, _, _, err := readBoundedJSONLWithControl(ctx, ref.FilePath, startOffset, false, func(line []byte, lineStart int64) bool {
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
			return true
		}
		// S2: Strictly allow only "user" and "assistant" conversation records (skip api-request-blob, attachment, progress, system, etc.).
		if row.Type != "user" && row.Type != "assistant" {
			return true
		}

		role := row.Message.Role
		if role == "" {
			role = row.Type
		}
		turnType := row.Type

		txt := extractClaudeContentText(row.Message.Content)
		tools, toolsRed := extractClaudeToolCalls(row.Message.Content)
		if row.Type == "user" {
			if trs := extractClaudeToolResults(row.Message.Content); len(trs) > 0 {
				joined := strings.Join(trs, "\n\n")
				if txt == "" {
					txt = joined
					role = "tool_result"
					turnType = "tool_result"
				} else {
					txt = txt + "\n\n" + joined
				}
			}
		}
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
		redRole, r2 := RedactText(role)
		redRole, _ = TruncateRunes(redRole, 32)
		redType, r3 := RedactText(turnType)
		redType, _ = TruncateRunes(redType, 48)
		redModel, r4 := RedactText(row.Message.Model)
		redModel, _ = TruncateRunes(redModel, 80)

		turns = append(turns, TranscriptTurn{
			ID:        fmt.Sprintf("turn-%d", curIdx),
			Index:     curIdx,
			Role:      redRole,
			Type:      redType,
			Model:     redModel,
			Timestamp: row.Timestamp,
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
