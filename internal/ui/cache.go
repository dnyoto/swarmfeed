package ui

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

const minObserverInterval = 1 * time.Second

// DashboardSnapshot wraps core.UISnapshot with mirrored native sub-agents and per-agent mirror health.
type DashboardSnapshot struct {
	*core.UISnapshot
	NativeSubagents []NativeSubagentSummary `json:"native_subagents"`
	MirrorStatuses  []AgentMirrorStatus     `json:"mirror_statuses"`
}

// OverviewResponse is the JSON payload returned by GET /api/swarms.
type OverviewResponse struct {
	ServerTime string                   `json:"server_time"`
	Swarms     []core.SwarmOverviewItem `json:"swarms"`
}

type cachedSwarmSnapshot struct {
	statSig         core.SwarmStatSig
	snapshot        *core.UISnapshot
	lastObservedAt  time.Time
	nativeSubagents []NativeSubagentSummary
	mirrorStatuses  []AgentMirrorStatus
	subsMirrorHash  string
}

type cachedOverviewEntry struct {
	statSig core.SwarmStatSig
	item    core.SwarmOverviewItem
}

// SwarmCache coordinates multi-swarm discovery, stat-gated SQLite caching, wall-clock re-evaluation,
// and >=1s-gated native sub-agent observers.
type SwarmCache struct {
	mu                  sync.Mutex
	globalHome          string
	cwdEntry            *core.SwarmRegistryEntry
	pinnedEntries       []core.SwarmRegistryEntry
	scannedEntries      []core.SwarmRegistryEntry
	swarmsByID          map[string]core.SwarmRegistryEntry
	overviewCache       map[string]*cachedOverviewEntry
	snapshotCache       map[string]*cachedSwarmSnapshot
	observeLocks        map[string]*sync.Mutex
	observerEngine      *ObserverEngine
	nativeMirrorEnabled bool
	nowFn               func() time.Time
}

type CacheConfig struct {
	GlobalHome          string
	CwdDir              string
	ExtraSwarmPaths     []string
	ScanDirs            []string
	NativeMirrorEnabled bool
	ObserverOpts        ObserverOptions
	Now                 func() time.Time
}

func NewSwarmCache(cfg CacheConfig) (*SwarmCache, error) {
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = core.NowUTC
	}
	gHome := cfg.GlobalHome
	if gHome == "" {
		gHome = core.GlobalHome()
	}

	c := &SwarmCache{
		globalHome:          gHome,
		swarmsByID:          make(map[string]core.SwarmRegistryEntry),
		overviewCache:       make(map[string]*cachedOverviewEntry),
		snapshotCache:       make(map[string]*cachedSwarmSnapshot),
		observeLocks:        make(map[string]*sync.Mutex),
		nativeMirrorEnabled: cfg.NativeMirrorEnabled,
		nowFn:               nowFn,
	}
	if cfg.NativeMirrorEnabled {
		c.observerEngine = NewObserverEngine(cfg.ObserverOpts)
	}

	// Auto-include current working directory if an existing swarm.db is present (without writing swarms.d/).
	if cfg.CwdDir != "" {
		if sh, _, err := core.ResolveSwarmHome(cfg.CwdDir); err == nil {
			dbFile := filepath.Join(sh, "swarm.db")
			if st, serr := os.Stat(dbFile); serr == nil && !st.IsDir() {
				if e, rerr := entryFromPath(dbFile); rerr == nil {
					c.cwdEntry = &e
				}
			}
		}
	}

	for _, p := range cfg.ExtraSwarmPaths {
		e, err := entryFromPath(p)
		if err != nil {
			return nil, err
		}
		c.pinnedEntries = append(c.pinnedEntries, e)
	}

	for _, dir := range cfg.ScanDirs {
		found, err := core.ScanForSwarms(dir, 2)
		if err != nil {
			return nil, err
		}
		c.scannedEntries = append(c.scannedEntries, found...)
	}

	c.refreshDiscoveryLocked()
	return c, nil
}

func entryFromPath(p string) (core.SwarmRegistryEntry, error) {
	ws, sh, dbp, err := core.ResolveSwarmPaths(p)
	if err != nil {
		return core.SwarmRegistryEntry{}, err
	}
	id := core.SwarmIDForDB(dbp)
	name := filepath.Base(filepath.FromSlash(ws))
	if name == "" || name == "." || name == "/" {
		name = id
	}
	return core.SwarmRegistryEntry{
		Version:       core.SwarmRegistryVersion,
		ID:            id,
		Name:          name,
		WorkspaceRoot: ws,
		SwarmHome:     sh,
		DBPath:        dbp,
	}, nil
}

func (c *SwarmCache) refreshDiscoveryLocked() []core.SwarmRegistryEntry {
	merged := make(map[string]core.SwarmRegistryEntry)
	add := func(e core.SwarmRegistryEntry) {
		if e.ID == "" || !core.ValidSwarmIDRe.MatchString(e.ID) {
			return
		}
		if _, exists := merged[e.ID]; !exists {
			merged[e.ID] = e
		}
	}

	if c.cwdEntry != nil {
		add(*c.cwdEntry)
	}
	for _, e := range c.pinnedEntries {
		add(e)
	}
	for _, e := range c.scannedEntries {
		add(e)
	}
	if regEntries, err := listRegisteredSwarmsFromHome(c.globalHome); err == nil {
		for _, e := range regEntries {
			add(e)
		}
	}

	c.swarmsByID = merged
	out := make([]core.SwarmRegistryEntry, 0, len(merged))
	for _, e := range merged {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func listRegisteredSwarmsFromHome(globalHome string) ([]core.SwarmRegistryEntry, error) {
	regDir := filepath.Join(globalHome, "swarms.d")
	entries, err := os.ReadDir(regDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []core.SwarmRegistryEntry
	for _, de := range entries {
		if de.IsDir() || !filepathHasJSON(de.Name()) {
			continue
		}
		b, rerr := readFileBounded(filepath.Join(regDir, de.Name()), maxObserverMetaBytes)
		if rerr != nil {
			continue
		}
		var e core.SwarmRegistryEntry
		if json.Unmarshal(b, &e) == nil && core.ValidSwarmIDRe.MatchString(e.ID) && e.DBPath != "" {
			out = append(out, e)
		}
	}
	return out, nil
}

func filepathHasJSON(name string) bool {
	if len(name) <= 5 || name[len(name)-5:] != ".json" {
		return false
	}
	for i := 0; i+5 <= len(name); i++ {
		if name[i:i+5] == ".tmp." {
			return false
		}
	}
	return true
}

// ResolveEntry returns the server-side registered entry for an opaque swarm_id.
func (c *SwarmCache) ResolveEntry(swarmID string) (core.SwarmRegistryEntry, bool) {
	if !core.ValidSwarmIDRe.MatchString(swarmID) {
		return core.SwarmRegistryEntry{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.swarmsByID[swarmID]; ok {
		return e, true
	}
	c.refreshDiscoveryLocked()
	e, ok := c.swarmsByID[swarmID]
	return e, ok
}

// GetOverview returns the stat-gated, wall-clock-updated All Swarms Overview plus its semantic ETag.
func (c *SwarmCache) GetOverview(ctx context.Context) (OverviewResponse, string) {
	now := c.nowFn()

	c.mu.Lock()
	entries := c.refreshDiscoveryLocked()
	cachedCopy := make(map[string]cachedOverviewEntry, len(c.overviewCache))
	for k, v := range c.overviewCache {
		cachedCopy[k] = *v
	}
	c.mu.Unlock()

	items := make([]core.SwarmOverviewItem, 0, len(entries))
	updated := make(map[string]*cachedOverviewEntry, len(entries))

	for _, e := range entries {
		sig := core.StatSwarmFiles(e.DBPath)
		if prev, ok := cachedCopy[e.ID]; ok && prev.statSig == sig {
			it := prev.item
			core.ApplyOverviewWallClock(&it, now)
			items = append(items, it)
			updated[e.ID] = &cachedOverviewEntry{statSig: sig, item: it}
			continue
		}
		it := core.ReadSwarmOverviewItem(ctx, e, now)
		RedactOverviewItem(&it)
		items = append(items, it)
		updated[e.ID] = &cachedOverviewEntry{statSig: it.StatSig, item: it}
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].LastActivityAt != items[j].LastActivityAt {
			return items[i].LastActivityAt > items[j].LastActivityAt
		}
		if items[i].Name != items[j].Name {
			return items[i].Name < items[j].Name
		}
		return items[i].ID < items[j].ID
	})

	c.mu.Lock()
	c.overviewCache = updated
	c.mu.Unlock()

	etag := computeOverviewETag(items)
	return OverviewResponse{
		ServerTime: core.FormatTime(now),
		Swarms:     items,
	}, etag
}

func computeOverviewETag(items []core.SwarmOverviewItem) string {
	b, _ := json.Marshal(items)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

func (c *SwarmCache) getSwarmObserveLock(swarmID string) *sync.Mutex {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.observeLocks[swarmID]
	if m == nil {
		m = &sync.Mutex{}
		c.observeLocks[swarmID] = m
	}
	return m
}

// GetSnapshot returns the stat-gated, redacted, wall-clock-updated DashboardSnapshot + combined semantic ETag.
func (c *SwarmCache) GetSnapshot(ctx context.Context, swarmID string) (*DashboardSnapshot, string, error) {
	entry, ok := c.ResolveEntry(swarmID)
	if !ok {
		return nil, "", core.NewProtoErr(404, "SWARM_NOT_FOUND", swarmID)
	}
	now := c.nowFn()
	sig := core.StatSwarmFiles(entry.DBPath)

	c.mu.Lock()
	prev := c.snapshotCache[swarmID]
	var prevSnap *core.UISnapshot
	var prevSig core.SwarmStatSig
	var lastObs time.Time
	var prevSubs []NativeSubagentSummary
	var prevMirrors []AgentMirrorStatus
	var prevSubsHash string
	if prev != nil {
		prevSnap = prev.snapshot
		prevSig = prev.statSig
		lastObs = prev.lastObservedAt
		prevSubs = prev.nativeSubagents
		prevMirrors = prev.mirrorStatuses
		prevSubsHash = prev.subsMirrorHash
	}
	c.mu.Unlock()

	// S1: cachedSnap stored in c.snapshotCache is strictly immutable after insertion.
	// Every response operates on its own CloneForServe() copy so concurrent HTTP marshaling
	// can never race with EvaluateSnapshotWallClock or combined ETag assignment.
	var cachedSnap *core.UISnapshot
	var snap *core.UISnapshot
	var finalSig core.SwarmStatSig
	dbChanged := prevSnap == nil || prevSig != sig
	if !dbChanged {
		cachedSnap = prevSnap
		snap = prevSnap.CloneForServe()
		finalSig = sig
		core.EvaluateSnapshotWallClock(snap, now)
	} else {
		rawSnap, err := core.ReadSwarmSnapshot(ctx, entry, now)
		if err != nil {
			return nil, "", err
		}
		RedactSnapshot(rawSnap)
		// Recompute semantic hash after redaction so hash matches exactly what is served!
		rawSnap.SemanticHash = core.ComputeSnapshotSemanticHash(rawSnap)
		cachedSnap = rawSnap
		snap = rawSnap.CloneForServe()
		finalSig = rawSnap.StatSig
	}

	subs := prevSubs
	mirrors := prevMirrors
	subsHash := prevSubsHash
	obsTime := lastObs
	cacheDirty := dbChanged

	if c.nativeMirrorEnabled && c.observerEngine != nil && snap.Health == core.SwarmHealthOK {
		if obsTime.IsZero() || now.Sub(obsTime) >= minObserverInterval || dbChanged {
			// H2: Serialize per-swarm observation so concurrent readers never stampede ObserveSwarm.
			obsMu := c.getSwarmObserveLock(swarmID)
			obsMu.Lock()
			// Re-check cache after acquiring obsMu in case a sibling reader already refreshed it.
			c.mu.Lock()
			cur := c.snapshotCache[swarmID]
			alreadyFresh := cur != nil && !dbChanged && cur.statSig == finalSig &&
				!cur.lastObservedAt.IsZero() && now.Sub(cur.lastObservedAt) < minObserverInterval
			if alreadyFresh {
				subs = cur.nativeSubagents
				mirrors = cur.mirrorStatuses
				subsHash = cur.subsMirrorHash
				obsTime = cur.lastObservedAt
			}
			c.mu.Unlock()

			if !alreadyFresh {
				obsRes := c.observerEngine.ObserveSwarm(ctx, swarmID, entry.WorkspaceRoot, snap.Agents, now)
				subs = obsRes.Subagents
				mirrors = obsRes.MirrorStatuses
				subsHash = computeSubsMirrorHash(subs, mirrors)
				obsTime = now
				cacheDirty = true
			}
			obsMu.Unlock()
		}
	} else {
		if len(subs) > 0 || len(mirrors) > 0 || subsHash == "" {
			subs = []NativeSubagentSummary{}
			mirrors = []AgentMirrorStatus{}
			subsHash = emptySubsMirrorHash
			cacheDirty = true
		}
	}
	if subs == nil {
		subs = []NativeSubagentSummary{}
	}
	if mirrors == nil {
		mirrors = []AgentMirrorStatus{}
	}
	if subsHash == "" {
		subsHash = computeSubsMirrorHash(subs, mirrors)
		cacheDirty = true
	}

	if cacheDirty {
		c.mu.Lock()
		c.snapshotCache[swarmID] = &cachedSwarmSnapshot{
			statSig:         finalSig,
			snapshot:        cachedSnap,
			lastObservedAt:  obsTime,
			nativeSubagents: subs,
			mirrorStatuses:  mirrors,
			subsMirrorHash:  subsHash,
		}
		c.mu.Unlock()
	}

	combinedETag := combineSnapshotETags(snap.SemanticHash, subsHash)
	snap.SemanticHash = combinedETag
	out := &DashboardSnapshot{
		UISnapshot:      snap,
		NativeSubagents: subs,
		MirrorStatuses:  mirrors,
	}
	return out, combinedETag, nil
}

var emptySubsMirrorHash = computeSubsMirrorHash([]NativeSubagentSummary{}, []AgentMirrorStatus{})

func computeSubsMirrorHash(subs []NativeSubagentSummary, mirrors []AgentMirrorStatus) string {
	h := sha256.New()
	b1, _ := json.Marshal(subs)
	b2, _ := json.Marshal(mirrors)
	_, _ = h.Write(b1)
	_, _ = h.Write(b2)
	return hex.EncodeToString(h.Sum(nil))
}

func combineSnapshotETags(coreHash, subsMirrorHash string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(coreHash))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(subsMirrorHash))
	return hex.EncodeToString(h.Sum(nil)[:8])
}

func (c *SwarmCache) ReadTranscript(ctx context.Context, swarmID, subagentID, cursor string, limit int) (*TranscriptPage, error) {
	if !c.nativeMirrorEnabled || c.observerEngine == nil {
		return nil, core.NewProtoErr(403, "MIRROR_DISABLED", "native sub-agent mirroring is disabled (--no-native-mirror)")
	}
	// Ensure swarm has been observed at least once if cache is cold for this swarm.
	c.mu.Lock()
	_, hasSnap := c.snapshotCache[swarmID]
	c.mu.Unlock()
	if !hasSnap {
		if _, _, err := c.GetSnapshot(ctx, swarmID); err != nil {
			return nil, err
		}
	}
	return c.observerEngine.ReadTranscript(ctx, swarmID, subagentID, cursor, limit)
}
