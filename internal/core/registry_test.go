package core

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestRegistry_PerFileAtomicConcurrencyAndThrottle(t *testing.T) {
	globalHome := t.TempDir()
	base := t.TempDir()

	// Spawn 20 concurrent registrations for 20 distinct swarms -> ZERO lost updates!
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			ws := filepath.Join(base, "repo-"+string(rune('a'+i)))
			sh := filepath.Join(ws, ".swarm")
			if err := os.MkdirAll(sh, 0o700); err != nil {
				errs <- err
				return
			}
			if _, err := registerSwarmHomeAt(globalHome, sh, time.Now().UTC(), 0); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent register failed: %v", err)
	}

	entries, err := listRegisteredSwarmsAt(globalHome)
	if err != nil {
		t.Fatalf("list registered swarms: %v", err)
	}
	if len(entries) != 20 {
		t.Fatalf("expected 20 registered swarms with zero lost updates, got %d", len(entries))
	}

	// Verify throttling skips rewrite within window and preserves FirstSeenAt across updates after window.
	targetSH := filepath.Join(base, "repo-a", ".swarm")
	t0 := time.Now().UTC().Truncate(time.Second)
	e1, err := registerSwarmHomeAt(globalHome, targetSH, t0, 0)
	if err != nil {
		t.Fatalf("initial register: %v", err)
	}
	e2, err := registerSwarmHomeAt(globalHome, targetSH, t0.Add(30*time.Second), 5*time.Minute)
	if err != nil {
		t.Fatalf("throttled register: %v", err)
	}
	if e2.LastSeenAt != e1.LastSeenAt {
		t.Fatalf("expected throttled register to skip rewrite: e1=%s e2=%s", e1.LastSeenAt, e2.LastSeenAt)
	}
	e3, err := registerSwarmHomeAt(globalHome, targetSH, t0.Add(10*time.Minute), 5*time.Minute)
	if err != nil {
		t.Fatalf("post-throttle register: %v", err)
	}
	if e3.FirstSeenAt != e1.FirstSeenAt {
		t.Fatalf("expected FirstSeenAt preserved: got %q want %q", e3.FirstSeenAt, e1.FirstSeenAt)
	}
	if e3.LastSeenAt == e1.LastSeenAt {
		t.Fatalf("expected LastSeenAt updated after throttle window")
	}
}

func TestRegistry_ForgetPruneAndScan(t *testing.T) {
	globalHome := t.TempDir()
	root := t.TempDir()

	// Create 3 workspaces: two live (depth 1 & depth 2), one deleted after registration, plus skipped node_modules.
	ws1 := filepath.Join(root, "alpha")
	ws2 := filepath.Join(root, "group", "beta")
	wsDeleted := filepath.Join(root, "gone")
	wsSkipped := filepath.Join(root, "node_modules", "ignored-pkg")
	for _, ws := range []string{ws1, ws2, wsDeleted, wsSkipped} {
		sh := filepath.Join(ws, ".swarm")
		if err := os.MkdirAll(sh, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sh, "swarm.db"), []byte("dummy"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	e1, err := registerSwarmHomeAt(globalHome, filepath.Join(ws1, ".swarm"), time.Now().UTC(), 0)
	if err != nil {
		t.Fatal(err)
	}
	e2, err := registerSwarmHomeAt(globalHome, filepath.Join(ws2, ".swarm"), time.Now().UTC(), 0)
	if err != nil {
		t.Fatal(err)
	}
	eDel, err := registerSwarmHomeAt(globalHome, filepath.Join(wsDeleted, ".swarm"), time.Now().UTC(), 0)
	if err != nil {
		t.Fatal(err)
	}

	// Delete wsDeleted -> PruneMissingSwarms removes ONLY eDel.
	if err := os.RemoveAll(wsDeleted); err != nil {
		t.Fatal(err)
	}
	pruned, err := pruneMissingSwarmsAt(globalHome)
	if err != nil {
		t.Fatalf("prune failed: %v", err)
	}
	if len(pruned) != 1 || pruned[0].ID != eDel.ID {
		t.Fatalf("expected 1 pruned entry (%s), got %+v", eDel.ID, pruned)
	}

	// Forget by ID and by path.
	removed, err := forgetSwarmAt(globalHome, e1.ID)
	if err != nil || !removed {
		t.Fatalf("forget by ID failed: removed=%v err=%v", removed, err)
	}
	removed, err = forgetSwarmAt(globalHome, ws2)
	if err != nil || !removed {
		t.Fatalf("forget by path failed: removed=%v err=%v", removed, err)
	}
	rem, err := listRegisteredSwarmsAt(globalHome)
	if err != nil || len(rem) != 0 {
		t.Fatalf("expected empty registry after forget+prune, got %+v err=%v", rem, err)
	}

	// ScanForSwarms depth=2 finds alpha and group/beta, skips node_modules.
	scanned, err := ScanForSwarms(root, 2)
	if err != nil {
		t.Fatalf("scan failed: %v", err)
	}
	if len(scanned) != 2 {
		t.Fatalf("expected 2 scanned swarms (skipping node_modules), got %d: %+v", len(scanned), scanned)
	}
	foundIDs := map[string]bool{scanned[0].ID: true, scanned[1].ID: true}
	if !foundIDs[e1.ID] || !foundIDs[e2.ID] {
		t.Fatalf("expected IDs %s and %s in scan, got %+v", e1.ID, e2.ID, scanned)
	}
}

func TestRegistry_FailClosedTempDirAndEnvDisable(t *testing.T) {
	globalHome := t.TempDir()
	t.Setenv("SWARM_GLOBAL_HOME", globalHome)

	// 1. Swarm inside os.TempDir() must NEVER auto-register via public RegisterSwarmHome.
	tmpSwarm := filepath.Join(t.TempDir(), ".swarm")
	if err := os.MkdirAll(tmpSwarm, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSwarmHome(tmpSwarm); err != nil {
		t.Fatalf("RegisterSwarmHome returned error: %v", err)
	}
	entries, err := ListRegisteredSwarms()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected temp-dir swarm to be ignored by auto-registration, got %+v", entries)
	}

	// 2. SWARM_DISABLE_REGISTRY=1 disables public RegisterSwarmHome completely.
	t.Setenv("SWARM_DISABLE_REGISTRY", "1")
	if err := RegisterSwarmHome("C:/non-temp-fake-repo/.swarm"); err != nil {
		t.Fatalf("RegisterSwarmHome with disable env failed: %v", err)
	}
	entries, err = ListRegisteredSwarms()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 entries with SWARM_DISABLE_REGISTRY=1, got %+v", entries)
	}

	// 3. ReadOnly Open must NEVER touch swarms.d/.
	st, err := Open(OpenOptions{SwarmHome: tmpSwarm, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	ro, err := Open(OpenOptions{SwarmHome: tmpSwarm, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = ro.Close()
	if _, serr := os.Stat(filepath.Join(globalHome, "swarms.d")); !os.IsNotExist(serr) {
		t.Fatalf("expected swarms.d not created during temp/read-only open, stat err=%v", serr)
	}
}

func TestRegistry_CustomSwarmHomeNoDanglingDuplicateAndPathSpellings_P3(t *testing.T) {
	globalHome := t.TempDir()
	base := t.TempDir()

	// P3: Custom SWARM_HOME not named `.swarm` -> InitSwarmHome followed by Open registers strictly ONE valid entry.
	customHome := filepath.Join(base, "custom", "myswarm")
	t.Setenv("SWARM_HOME", customHome)
	sh, err := InitSwarmHome(base)
	if err != nil {
		t.Fatalf("InitSwarmHome: %v", err)
	}
	// Before Open creates swarm.db, registry must have 0 entries (no dangling .swarm/swarm.db!).
	if entries, err := listRegisteredSwarmsAt(globalHome); err != nil || len(entries) != 0 {
		t.Fatalf("expected 0 entries before swarm.db exists, got %+v err=%v", entries, err)
	}
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatalf("Open custom home: %v", err)
	}
	dbPath := st.DBPath
	_ = st.Close()

	// Register directly via dbPath (as writable Open does) -> strictly 1 entry whose DBPath exists on disk!
	e1, err := registerSwarmHomeAt(globalHome, dbPath, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("register custom dbPath: %v", err)
	}
	if _, err := os.Stat(filepath.FromSlash(e1.DBPath)); err != nil {
		t.Fatalf("registered custom DBPath does not exist: %s (%v)", e1.DBPath, err)
	}
	// Registering again via customHome dir resolves to the EXACT SAME ID (no duplicate!).
	e2, err := registerSwarmHomeAt(globalHome, customHome, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("register custom dir: %v", err)
	}
	if e1.ID != e2.ID {
		t.Fatalf("P3 regression: custom SWARM_HOME produced two IDs: %s (%s) vs %s (%s)", e1.ID, e1.DBPath, e2.ID, e2.DBPath)
	}

	// Verify 4 path spellings for a normal workspace produce the exact same opaque ID.
	ws := filepath.Join(base, "MyRepo")
	dotSwarm := filepath.Join(ws, ".swarm")
	if err := os.MkdirAll(dotSwarm, 0o700); err != nil {
		t.Fatal(err)
	}
	normalDB := filepath.Join(dotSwarm, "swarm.db")
	if err := os.WriteFile(normalDB, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	spellings := []string{
		ws,
		dotSwarm,
		normalDB,
		filepath.ToSlash(dotSwarm) + "/",
	}
	var wantID string
	for _, sp := range spellings {
		_, _, dp, err := ResolveSwarmPaths(sp)
		if err != nil {
			t.Fatalf("ResolveSwarmPaths(%q): %v", sp, err)
		}
		id := SwarmIDForDB(dp)
		if wantID == "" {
			wantID = id
		} else if id != wantID {
			t.Fatalf("spelling %q produced id=%s want=%s (db=%s)", sp, id, wantID, dp)
		}
	}
}
