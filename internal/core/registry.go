package core

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"time"
)

const (
	SwarmRegistryVersion    = 1
	defaultRegistryThrottle = 5 * time.Minute
	maxScanDepth            = 4
)

// ValidSwarmIDRe matches the 16-hex opaque swarm identifier returned by SwarmIDForDB.
var ValidSwarmIDRe = regexp.MustCompile(`^[0-9a-f]{16}$`)

// SwarmRegistryEntry represents a single workspace registered under $SWARM_GLOBAL_HOME/swarms.d/<id>.json.
type SwarmRegistryEntry struct {
	Version       int    `json:"version"`
	ID            string `json:"id"`
	Name          string `json:"name"`
	WorkspaceRoot string `json:"workspace_root"`
	SwarmHome     string `json:"swarm_home"`
	DBPath        string `json:"db_path"`
	FirstSeenAt   string `json:"first_seen_at"`
	LastSeenAt    string `json:"last_seen_at"`
}

// SwarmIDForDB returns the deterministic 16-hex opaque ID for a swarm.db path.
func SwarmIDForDB(dbPath string) string {
	key := canonicalFSKey(dbPath)
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:8])
}

// ResolveSwarmPaths normalizes a workspace root, .swarm directory, or swarm.db path into
// (workspaceRoot, swarmHome, dbPath) using clean absolute paths.
func ResolveSwarmPaths(input string) (workspaceRoot, swarmHome, dbPath string, err error) {
	p := strings.TrimSpace(input)
	if p == "" {
		return "", "", "", errors.New("empty swarm path")
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", "", "", err
	}
	abs = filepath.Clean(abs)
	if resolved, rerr := filepath.EvalSymlinks(abs); rerr == nil {
		abs = filepath.Clean(resolved)
	}

	base := filepath.Base(abs)
	switch {
	case strings.EqualFold(base, "swarm.db"):
		dbPath = abs
		swarmHome = filepath.Dir(abs)
		workspaceRoot = filepath.Dir(swarmHome)
	case base == ".swarm":
		swarmHome = abs
		dbPath = filepath.Join(swarmHome, "swarm.db")
		workspaceRoot = filepath.Dir(swarmHome)
	default:
		// Check if input is already a custom SWARM_HOME containing swarm.db directly.
		directDB := filepath.Join(abs, "swarm.db")
		dotSwarmDB := filepath.Join(abs, ".swarm", "swarm.db")
		if _, err := os.Stat(directDB); err == nil {
			swarmHome = abs
			dbPath = directDB
			workspaceRoot = filepath.Dir(abs)
		} else if _, err := os.Stat(dotSwarmDB); err == nil {
			workspaceRoot = abs
			swarmHome = filepath.Join(abs, ".swarm")
			dbPath = dotSwarmDB
		} else {
			workspaceRoot = abs
			swarmHome = filepath.Join(abs, ".swarm")
			dbPath = dotSwarmDB
		}
	}
	return filepath.ToSlash(workspaceRoot), filepath.ToSlash(swarmHome), filepath.ToSlash(dbPath), nil
}

// RegisterSwarmHome best-effort upserts $SWARM_GLOBAL_HOME/swarms.d/<id>.json for an explicitly
// initialized/active swarm. Skips when SWARM_DISABLE_REGISTRY is set or swarmHome is inside os.TempDir().
func RegisterSwarmHome(swarmHome string) error {
	if strings.TrimSpace(os.Getenv("SWARM_DISABLE_REGISTRY")) != "" {
		return nil
	}
	if strings.TrimSpace(swarmHome) == "" || isInsideTempDir(swarmHome) {
		return nil
	}
	_, err := registerSwarmHomeAt(GlobalHome(), swarmHome, NowUTC(), defaultRegistryThrottle)
	return err
}

func registerSwarmHomeAt(globalHome, swarmHome string, now time.Time, throttle time.Duration) (*SwarmRegistryEntry, error) {
	wsRoot, normHome, dbPath, err := ResolveSwarmPaths(swarmHome)
	if err != nil {
		return nil, err
	}
	id := SwarmIDForDB(dbPath)
	regDir := filepath.Join(globalHome, "swarms.d")
	dst := filepath.Join(regDir, id+".json")

	// Throttle repeated writes (e.g. heartbeats/polls) when entry is already fresh.
	if throttle > 0 {
		if info, serr := os.Stat(dst); serr == nil && now.Sub(info.ModTime().UTC()) < throttle && info.ModTime().UTC().Before(now.Add(time.Minute)) {
			if existing, rerr := readRegistryEntryFile(dst); rerr == nil && existing != nil {
				return existing, nil
			}
		}
	}

	if err := os.MkdirAll(regDir, 0o700); err != nil {
		return nil, err
	}

	nowStr := FormatTime(now)
	firstSeen := nowStr
	if existing, rerr := readRegistryEntryFile(dst); rerr == nil && existing != nil && existing.FirstSeenAt != "" {
		firstSeen = existing.FirstSeenAt
	}

	name := filepath.Base(filepath.FromSlash(wsRoot))
	if name == "" || name == "." || name == "/" {
		name = id
	}
	entry := SwarmRegistryEntry{
		Version:       SwarmRegistryVersion,
		ID:            id,
		Name:          name,
		WorkspaceRoot: wsRoot,
		SwarmHome:     normHome,
		DBPath:        dbPath,
		FirstSeenAt:   firstSeen,
		LastSeenAt:    nowStr,
	}
	raw, err := json.MarshalIndent(entry, "", "  ")
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')

	tmp := filepath.Join(regDir, fmt.Sprintf("%s.json.tmp.%s", id, NewID("r")))
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return nil, err
	}
	var renameErr error
	for attempt := 0; attempt < 6; attempt++ {
		if renameErr = os.Rename(tmp, dst); renameErr == nil {
			return &entry, nil
		}
		time.Sleep(time.Duration(10*(attempt+1)) * time.Millisecond)
	}
	_ = os.Remove(tmp)
	return nil, renameErr
}

// ListRegisteredSwarms returns all valid swarm entries from $SWARM_GLOBAL_HOME/swarms.d/.
func ListRegisteredSwarms() ([]SwarmRegistryEntry, error) {
	return listRegisteredSwarmsAt(GlobalHome())
}

func listRegisteredSwarmsAt(globalHome string) ([]SwarmRegistryEntry, error) {
	regDir := filepath.Join(globalHome, "swarms.d")
	entries, err := os.ReadDir(regDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]SwarmRegistryEntry, 0, len(entries))
	seen := make(map[string]bool)
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasSuffix(name, ".json") || strings.Contains(name, ".tmp.") {
			continue
		}
		full := filepath.Join(regDir, name)
		entry, rerr := readRegistryEntryFile(full)
		if rerr != nil || entry == nil || !ValidSwarmIDRe.MatchString(entry.ID) || entry.DBPath == "" {
			continue
		}
		if seen[entry.ID] {
			continue
		}
		seen[entry.ID] = true
		out = append(out, *entry)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LastSeenAt != out[j].LastSeenAt {
			return out[i].LastSeenAt > out[j].LastSeenAt
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// ForgetSwarm removes a swarm entry from $SWARM_GLOBAL_HOME/swarms.d/ by opaque ID or path.
func ForgetSwarm(idOrPath string) (bool, error) {
	return forgetSwarmAt(GlobalHome(), idOrPath)
}

func forgetSwarmAt(globalHome, idOrPath string) (bool, error) {
	q := strings.TrimSpace(idOrPath)
	if q == "" {
		return false, errors.New("swarm id or path is required")
	}
	id := q
	if !ValidSwarmIDRe.MatchString(q) {
		_, _, dbPath, err := ResolveSwarmPaths(q)
		if err != nil {
			return false, err
		}
		id = SwarmIDForDB(dbPath)
	}
	dst := filepath.Join(globalHome, "swarms.d", id+".json")
	err := os.Remove(dst)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// PruneMissingSwarms deletes all entries in $SWARM_GLOBAL_HOME/swarms.d/ whose swarm.db no longer exists.
func PruneMissingSwarms() ([]SwarmRegistryEntry, error) {
	return pruneMissingSwarmsAt(GlobalHome())
}

func pruneMissingSwarmsAt(globalHome string) ([]SwarmRegistryEntry, error) {
	all, err := listRegisteredSwarmsAt(globalHome)
	if err != nil {
		return nil, err
	}
	var removed []SwarmRegistryEntry
	for _, entry := range all {
		_, serr := os.Stat(filepath.FromSlash(entry.DBPath))
		if os.IsNotExist(serr) {
			dst := filepath.Join(globalHome, "swarms.d", entry.ID+".json")
			if rerr := os.Remove(dst); rerr == nil {
				removed = append(removed, entry)
			}
		}
	}
	return removed, nil
}

// ScanForSwarms performs a bounded non-symlink directory scan under rootDir for `.swarm/swarm.db` workspaces.
func ScanForSwarms(rootDir string, maxDepth int) ([]SwarmRegistryEntry, error) {
	if maxDepth <= 0 {
		maxDepth = 2
	}
	if maxDepth > maxScanDepth {
		maxDepth = maxScanDepth
	}
	absRoot, err := filepath.Abs(strings.TrimSpace(rootDir))
	if err != nil {
		return nil, err
	}
	absRoot = filepath.Clean(absRoot)
	if resolved, rerr := filepath.EvalSymlinks(absRoot); rerr == nil {
		absRoot = filepath.Clean(resolved)
	}
	info, err := os.Stat(absRoot)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("scan path %q is not a directory", rootDir)
	}

	skipNames := map[string]bool{
		".git": true, "node_modules": true, "vendor": true, ".cache": true,
		".venv": true, "venv": true, "__pycache__": true, "target": true, "dist": true, "build": true,
	}

	var out []SwarmRegistryEntry
	seen := make(map[string]bool)

	var walk func(dir string, depth int)
	walk = func(dir string, depth int) {
		dbFile := filepath.Join(dir, ".swarm", "swarm.db")
		if st, serr := os.Stat(dbFile); serr == nil && !st.IsDir() {
			wsRoot, swarmHome, dbPath, rerr := ResolveSwarmPaths(dbFile)
			if rerr == nil {
				id := SwarmIDForDB(dbPath)
				if !seen[id] {
					seen[id] = true
					name := filepath.Base(filepath.FromSlash(wsRoot))
					if name == "" {
						name = id
					}
					out = append(out, SwarmRegistryEntry{
						Version:       SwarmRegistryVersion,
						ID:            id,
						Name:          name,
						WorkspaceRoot: wsRoot,
						SwarmHome:     swarmHome,
						DBPath:        dbPath,
						FirstSeenAt:   FormatTime(st.ModTime().UTC()),
						LastSeenAt:    FormatTime(st.ModTime().UTC()),
					})
				}
			}
		}
		if depth >= maxDepth {
			return
		}
		children, rerr := os.ReadDir(dir)
		if rerr != nil {
			return
		}
		for _, ch := range children {
			// Never follow directory symlinks during scan.
			if ch.Type()&fs.ModeSymlink != 0 || !ch.IsDir() {
				continue
			}
			cname := ch.Name()
			if cname == ".swarm" || skipNames[strings.ToLower(cname)] {
				continue
			}
			walk(filepath.Join(dir, cname), depth+1)
		}
	}
	walk(absRoot, 0)

	sort.Slice(out, func(i, j int) bool {
		return out[i].WorkspaceRoot < out[j].WorkspaceRoot
	})
	return out, nil
}

func readRegistryEntryFile(path string) (*SwarmRegistryEntry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var e SwarmRegistryEntry
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, err
	}
	return &e, nil
}

func canonicalFSKey(p string) string {
	abs, err := filepath.Abs(p)
	if err == nil {
		p = abs
	}
	p = filepath.Clean(p)
	if resolved, rerr := filepath.EvalSymlinks(p); rerr == nil {
		p = filepath.Clean(resolved)
	}
	p = filepath.ToSlash(p)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		p = strings.ToLower(p)
	}
	return p
}

func isInsideTempDir(path string) bool {
	tmp := os.TempDir()
	if tmp == "" {
		return false
	}
	candRaw := normalizeForPrefix(path, false)
	candEval := normalizeForPrefix(path, true)
	tmpRaw := normalizeForPrefix(tmp, false)
	tmpEval := normalizeForPrefix(tmp, true)

	for _, c := range []string{candRaw, candEval} {
		for _, t := range []string{tmpRaw, tmpEval} {
			if c == "" || t == "" {
				continue
			}
			if c == t || strings.HasPrefix(c, t+"/") {
				return true
			}
		}
	}
	return false
}

func normalizeForPrefix(p string, eval bool) string {
	abs, err := filepath.Abs(p)
	if err == nil {
		p = abs
	}
	p = filepath.Clean(p)
	if eval {
		if resolved, rerr := filepath.EvalSymlinks(p); rerr == nil {
			p = filepath.Clean(resolved)
		}
	}
	p = strings.TrimRight(filepath.ToSlash(p), "/")
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		p = strings.ToLower(p)
	}
	return p
}
