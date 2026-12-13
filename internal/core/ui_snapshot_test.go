package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func sha256File(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func makeTestEntry(t *testing.T, swarmHome string) SwarmRegistryEntry {
	t.Helper()
	ws, sh, dbp, err := ResolveSwarmPaths(swarmHome)
	if err != nil {
		t.Fatal(err)
	}
	return SwarmRegistryEntry{
		Version:       SwarmRegistryVersion,
		ID:            SwarmIDForDB(dbp),
		Name:          filepath.Base(filepath.FromSlash(ws)),
		WorkspaceRoot: ws,
		SwarmHome:     sh,
		DBPath:        dbp,
	}
}

func TestUISnapshot_DormantCleanDBZeroSideEffectAndSpecialPathChars(t *testing.T) {
	ctx := context.Background()
	// Include '#' and '%' in directory name to verify SQLite URI percent-encoding (§B).
	ws := filepath.Join(t.TempDir(), "proj#1%test")
	sh := filepath.Join(ws, ".swarm")

	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "dormant-a1", Profile: "claude-1", SessionID: "s1", CLIHarness: "claude-code",
		ResumeHandle: &ResumeHandle{Harness: "claude-code", SessionRef: "01234567-89ab-4cde-8f01-23456789abcd"},
		Model:        ModelInfo{Provider: "anthropic", Name: "opus"},
		Role:         &RoleSpec{Source: RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(sh, "swarm.db")
	beforeHash := sha256File(t, dbPath)
	beforeSig := StatSwarmFiles(dbPath)
	if beforeSig.WALExists || beforeSig.SHMExists {
		t.Fatalf("expected cleanly closed DB without -wal/-shm, got %+v", beforeSig)
	}

	entry := makeTestEntry(t, sh)
	now := time.Now().UTC()

	ov := ReadSwarmOverviewItem(ctx, entry, now)
	if ov.Health != SwarmHealthOK || !ov.UsedImmutableRead || ov.AgentsTotal != 1 || ov.AgentsOnline != 1 {
		t.Fatalf("unexpected overview for clean dormant DB: %+v", ov)
	}
	snap, err := ReadSwarmSnapshot(ctx, entry, now)
	if err != nil || snap.Health != SwarmHealthOK || !snap.UsedImmutableRead || len(snap.Agents) != 1 {
		t.Fatalf("unexpected snapshot for clean dormant DB: err=%v snap=%+v", err, snap)
	}

	// Verify raw session_ref is NOT serialized to JSON (only retained in RawResumeHandle for backend observers),
	// and empty slices serialize as [] never null!
	rawJSON, _ := json.Marshal(snap)
	if strings.Contains(string(rawJSON), "01234567-89ab-4cde-8f01-23456789abcd") {
		t.Fatalf("SECURITY: raw resume_handle.session_ref leaked into UISnapshot JSON!")
	}
	if !snap.Agents[0].HasResumeHandle || snap.Agents[0].RawResumeHandle == nil {
		t.Fatalf("expected HasResumeHandle=true and RawResumeHandle retained in Go RAM")
	}
	if strings.Contains(string(rawJSON), ":null") {
		t.Fatalf("expected no null slices in UISnapshot JSON, got: %s", string(rawJSON))
	}

	afterSig := StatSwarmFiles(dbPath)
	if afterSig.WALExists || afterSig.SHMExists {
		t.Fatalf("D4 regression: read-only dormant inspection created WAL/SHM files: %+v", afterSig)
	}
	if afterHash := sha256File(t, dbPath); afterHash != beforeHash {
		t.Fatalf("swarm.db bytes changed during read-only inspection: before=%s after=%s", beforeHash, afterHash)
	}
}

func TestUISnapshot_CrossVersionV1V2V3FutureV99MissingAndDirNotWritable(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	// 1. Missing DB -> HealthMissing.
	missingEntry := makeTestEntry(t, filepath.Join(t.TempDir(), ".swarm"))
	ovMiss := ReadSwarmOverviewItem(ctx, missingEntry, now)
	if ovMiss.Health != SwarmHealthMissing {
		t.Fatalf("expected missing health, got %+v", ovMiss)
	}

	// 2. Real Schema v1 database (missing material_version & delivery_mode & v3 cols).
	v1Home := filepath.Join(t.TempDir(), ".swarm")
	if err := os.MkdirAll(v1Home, 0o700); err != nil {
		t.Fatal(err)
	}
	v1DB := filepath.Join(v1Home, "swarm.db")
	buildVersionedFixtureDB(t, v1DB, 1, now)
	v1Entry := makeTestEntry(t, v1Home)
	snapV1, err := ReadSwarmSnapshot(ctx, v1Entry, now)
	if err != nil || snapV1.Health != SwarmHealthOK || snapV1.SchemaVersion != 1 || len(snapV1.Posts) != 1 {
		t.Fatalf("v1 snapshot failed: err=%v health=%s ver=%d msg=%s", err, snapV1.Health, snapV1.SchemaVersion, snapV1.HealthMessage)
	}
	if inboxV1, err := ReadAgentInbox(ctx, v1DB, "v1-orch", "", "", 10); err != nil || len(inboxV1.Items) != 1 {
		t.Fatalf("v1 inbox read failed: err=%v page=%+v", err, inboxV1)
	}

	// 3. Real Schema v2 database (without v3 agents columns or recovery_launches table).
	v2Home := filepath.Join(t.TempDir(), ".swarm")
	if err := os.MkdirAll(v2Home, 0o700); err != nil {
		t.Fatal(err)
	}
	v2DB := filepath.Join(v2Home, "swarm.db")
	buildVersionedFixtureDB(t, v2DB, 2, now)
	v2Before := sha256File(t, v2DB)
	v2Entry := makeTestEntry(t, v2Home)

	snapV2, err := ReadSwarmSnapshot(ctx, v2Entry, now)
	if err != nil || snapV2.Health != SwarmHealthOK || snapV2.SchemaVersion != 2 {
		t.Fatalf("v2 snapshot failed: err=%v health=%s ver=%d msg=%s", err, snapV2.Health, snapV2.SchemaVersion, snapV2.HealthMessage)
	}
	if len(snapV2.Agents) != 1 || snapV2.Agents[0].AgentID != "v2-orch" || len(snapV2.Posts) != 1 {
		t.Fatalf("unexpected v2 snapshot contents: agents=%d posts=%d", len(snapV2.Agents), len(snapV2.Posts))
	}
	if sha256File(t, v2DB) != v2Before {
		t.Fatalf("v2 database bytes were mutated by ReadSwarmSnapshot!")
	}
	if sig := StatSwarmFiles(v2DB); sig.WALExists || sig.SHMExists {
		t.Fatalf("v2 dormant DB gained WAL/SHM files: %+v", sig)
	}

	// 4. Synthetic future Schema v99 database -> HealthSchemaTooNew (non-fatal!).
	v99Home := filepath.Join(t.TempDir(), ".swarm")
	st99, err := Open(OpenOptions{SwarmHome: v99Home, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st99.DB.Exec("PRAGMA user_version = 99;"); err != nil {
		t.Fatal(err)
	}
	_ = st99.Close()

	v99Entry := makeTestEntry(t, v99Home)
	ov99 := ReadSwarmOverviewItem(ctx, v99Entry, now)
	if ov99.Health != SwarmHealthSchemaTooNew || ov99.SchemaVersion != 99 {
		t.Fatalf("expected schema_too_new v99 on overview, got %+v", ov99)
	}
	snap99, err := ReadSwarmSnapshot(ctx, v99Entry, now)
	if err != nil || snap99.Health != SwarmHealthSchemaTooNew || snap99.SchemaVersion != 99 {
		t.Fatalf("expected schema_too_new v99 on snapshot, err=%v snap=%+v", err, snap99)
	}

	// 5. SQLITE_CANTOPEN (14) classification -> HealthDirNotWritable (G0-1).
	h, msg := classifySQLiteReadErr(errors.New("unable to open database file (14)"))
	if h != SwarmHealthDirNotWritable || !strings.Contains(msg, "-shm") {
		t.Fatalf("expected dir_not_writable for code 14, got health=%q msg=%q", h, msg)
	}

	// 6. P5: Already-cancelled caller context fails immediately instead of running queries.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	snapCancel, _ := ReadSwarmSnapshot(cctx, v2Entry, now)
	if snapCancel.Health != SwarmHealthError {
		t.Fatalf("P5 failure: expected error health on cancelled context, got %+v", snapCancel)
	}
}

func TestUISnapshot_SemanticHashStabilityWithRenewals_P2_G05(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return curTime }

	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true, Now: nowFn})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if _, err := st.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "a1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
		Model: ModelInfo{Provider: "anthropic", Name: "opus"},
		Role:  &RoleSpec{Source: RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
		Fingerprint: &ContextFingerprint{
			WorkState:   WorkStateWorking,
			CurrentTask: "Implement API",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "a2", Profile: "p2", SessionID: "s2", CLIHarness: "antigravity-cli",
		Model: ModelInfo{Provider: "google", Name: "gemini"},
		Role:  &RoleSpec{Source: RoleHumanDefined, Title: "Frontend", Tags: []string{"frontend"}},
	}); err != nil {
		t.Fatal(err)
	}
	sub, err := st.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "j1", OriginProfile: "p1", OriginSessionID: "s1", OriginAgentID: "a1",
		Prompt: "Build API", IntentTags: []string{"backend"}, ExplicitTarget: "a1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.LockAcquire(ctx, "a1", ws, []string{"internal/api.go"}, 60000); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SweepOnce(ctx, "sw-1", nil); err != nil {
		t.Fatal(err)
	}

	entry := makeTestEntry(t, sh)
	snap1, err := ReadSwarmSnapshot(ctx, entry, curTime)
	if err != nil || snap1.Health != SwarmHealthOK {
		t.Fatalf("snap1 failed: err=%v health=%s", err, snap1.Health)
	}
	// Verify jobs.lease_id is not serialized into UISnapshot JSON (§B).
	rawJSON, _ := json.Marshal(snap1)
	if strings.Contains(string(rawJSON), `"lease_id"`) {
		t.Fatalf("unexpected lease_id field in UISnapshot JSON")
	}

	// Simulate routine sweeps, plain heartbeats, REPEATED same fingerprint_patch (P2),
	// and RE-ACQUIRED same lock by same holder (P2) -> SemanticHash MUST stay 100% identical!
	samePatch := json.RawMessage(`{"work_state":"WORKING","current_task":"Implement API"}`)
	for step := 1; step <= 8; step++ {
		curTime = curTime.Add(3 * time.Second)
		if _, err := st.SweepOnce(ctx, "sw-1", nil); err != nil {
			t.Fatal(err)
		}
		if step%2 == 0 {
			if _, err := st.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a1", FingerprintPatch: samePatch}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a2"}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.LockAcquire(ctx, "a1", ws, []string{"internal/api.go"}, 60000); err != nil {
				t.Fatal(err)
			}
		}
		snapNext, err := ReadSwarmSnapshot(ctx, entry, curTime)
		if err != nil {
			t.Fatalf("step %d read snapshot: %v", step, err)
		}
		if snapNext.SemanticHash != snap1.SemanticHash {
			t.Fatalf("P2/G0-5 failure at step %d: no-op renewal changed SemanticHash (%s -> %s)",
				step, snap1.SemanticHash, snapNext.SemanticHash)
		}
	}

	// Real fingerprint task change MUST flip SemanticHash!
	curTime = curTime.Add(1 * time.Second)
	newPatch := json.RawMessage(`{"current_task":"Write integration tests"}`)
	if _, err := st.AgentHeartbeat(ctx, AgentHeartbeatRequest{AgentID: "a1", FingerprintPatch: newPatch}); err != nil {
		t.Fatal(err)
	}
	snapTask, err := ReadSwarmSnapshot(ctx, entry, curTime)
	if err != nil {
		t.Fatal(err)
	}
	if snapTask.SemanticHash == snap1.SemanticHash {
		t.Fatalf("expected SemanticHash to flip when current_task changed")
	}

	// Real job MILESTONE MUST also flip SemanticHash!
	curTime = curTime.Add(1 * time.Second)
	if _, err := st.JobUpdate(ctx, JobUpdateRequest{
		RequestID: "ms-1", JobID: sub.Job.JobID, AgentID: "a1", FencingToken: sub.Job.FencingToken,
		EventType: EventMilestone, Summary: "Endpoint wired",
	}); err != nil {
		t.Fatal(err)
	}
	snapAfter, err := ReadSwarmSnapshot(ctx, entry, curTime)
	if err != nil {
		t.Fatal(err)
	}
	if snapAfter.SemanticHash == snapTask.SemanticHash {
		t.Fatalf("expected SemanticHash to flip after real job MILESTONE")
	}
}

func TestUISnapshot_FrozenDBWallClockTransitions_R1_N4(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)

	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true, Now: func() time.Time { return t0 }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "wc-a1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
		Model: ModelInfo{Provider: "anthropic", Name: "opus"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.LockAcquire(ctx, "wc-a1", ws, []string{"a.go"}, 20000); err != nil {
		t.Fatal(err)
	}
	// Insert a pending recovery token expiring at t0 + 30s.
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO recovery_launches (token, agent_id, harness, session_ref, cwd, mode, created_at, expires_at, consumed_at)
		 VALUES ('rec-secret-xyz', 'wc-a1', 'claude-code', '01234567-89ab-4cde-8f01-23456789abcd', ?, 'interactive', ?, ?, '')`,
		ws, FormatTime(t0), FormatTime(t0.Add(30*time.Second))); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	entry := makeTestEntry(t, sh)
	snap, err := ReadSwarmSnapshot(ctx, entry, t0)
	if err != nil {
		t.Fatal(err)
	}
	ov := ReadSwarmOverviewItem(ctx, entry, t0)
	if snap.Agents[0].HeartbeatStale || len(snap.Locks) != 1 || len(snap.PendingRecoveries) != 1 || ov.AgentsStaleHeartbeat != 0 || ov.ActiveLocks != 1 {
		t.Fatalf("unexpected initial state at t0: stale=%v locks=%d rec=%d ov=%+v",
			snap.Agents[0].HeartbeatStale, len(snap.Locks), len(snap.PendingRecoveries), ov)
	}

	// 1. t0 + 25s -> lock expires from wall clock while agent heartbeat & recovery token still active.
	tLockExp := t0.Add(25 * time.Second)
	if !EvaluateSnapshotWallClock(snap, tLockExp) || len(snap.Locks) != 0 || len(snap.PendingRecoveries) != 1 || snap.Agents[0].HeartbeatStale {
		t.Fatalf("R1 lock expiry transition failed: locks=%d rec=%d stale=%v", len(snap.Locks), len(snap.PendingRecoveries), snap.Agents[0].HeartbeatStale)
	}
	if !ApplyOverviewWallClock(&ov, tLockExp) || ov.ActiveLocks != 0 || ov.AgentsStaleHeartbeat != 0 {
		t.Fatalf("R1 overview lock expiry failed: %+v", ov)
	}

	// 2. t0 + 35s -> pending recovery token expires from wall clock.
	tRecExp := t0.Add(35 * time.Second)
	if !EvaluateSnapshotWallClock(snap, tRecExp) || len(snap.PendingRecoveries) != 0 {
		t.Fatalf("wall-clock pending recovery expiry failed: rec=%d", len(snap.PendingRecoveries))
	}

	// 3. t0 + 50s (> 45s LeaseTTLMs) -> heartbeat_stale flips true with ZERO DB writes!
	tHBStale := t0.Add(50 * time.Second)
	if !EvaluateSnapshotWallClock(snap, tHBStale) || !snap.Agents[0].HeartbeatStale || snap.Agents[0].EffectiveStatus != "STALE_HEARTBEAT" {
		t.Fatalf("N4 heartbeat_stale flip failed: %+v", snap.Agents[0])
	}
	if !ApplyOverviewWallClock(&ov, tHBStale) || ov.AgentsStaleHeartbeat != 1 {
		t.Fatalf("N4 overview heartbeat_stale failed: %+v", ov)
	}
}

func TestUISnapshot_DoesNotLeakRecoveryTokensAndDoesNotBlockCheckpoint(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	secretTok := "rec-supersecrettoken12345"
	now := time.Now().UTC()
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO recovery_launches (token, agent_id, harness, session_ref, cwd, mode, created_at, expires_at, consumed_at)
		 VALUES (?, 'a1', 'claude-code', '01234567-89ab-4cde-8f01-23456789abcd', ?, 'interactive', ?, ?, '')`,
		secretTok, ws, FormatTime(now), FormatTime(now.Add(2*time.Minute))); err != nil {
		t.Fatal(err)
	}

	entry := makeTestEntry(t, sh)
	snap, err := ReadSwarmSnapshot(ctx, entry, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PendingRecoveries) != 1 {
		t.Fatalf("expected 1 pending recovery entry, got %d", len(snap.PendingRecoveries))
	}
	rawJSON, _ := json.Marshal(snap)
	if strings.Contains(string(rawJSON), secretTok) {
		t.Fatalf("SECURITY VIOLATION: raw recovery launch token leaked into UISnapshot JSON!")
	}

	var busy, logFrames, ckptFrames int
	if err := st.DB.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logFrames, &ckptFrames); err != nil {
		t.Fatalf("wal_checkpoint failed: %v", err)
	}
	if busy != 0 {
		t.Fatalf("G0-1 regression: ReadSwarmSnapshot left a transaction blocking wal_checkpoint(TRUNCATE) (busy=%d)", busy)
	}
}

func TestUISnapshot_P1_OverviewRetryAndG01bConcurrentWriterRace(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")

	seed, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, aid := range []string{"a1", "a2"} {
		if _, err := seed.AgentRegister(ctx, AgentRegisterRequest{
			AgentID: aid, Profile: aid, SessionID: "s-" + aid, CLIHarness: "claude-code",
			Model: ModelInfo{Provider: "anthropic", Name: "opus"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = seed.Close()

	entry := makeTestEntry(t, sh)
	var stop atomic.Bool
	var readerErrs atomic.Int64
	var inconsistent atomic.Int64
	var doubledOverview atomic.Int64
	var reads atomic.Int64

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			st, err := Open(OpenOptions{SwarmHome: sh})
			if err != nil {
				continue
			}
			_ = st.withImmediateTx(ctx, func(conn *sql.Conn) error {
				id := NewID("p")
				nowStr := FormatTime(time.Now().UTC())
				if _, err := conn.ExecContext(ctx,
					`INSERT INTO posts (post_id, version, material_version, thread_id, author_id, kind, summary, body, created_at, updated_at)
					 VALUES (?, 1, 1, ?, 'a1', 'STATUS', 's', 'b', ?, ?)`, id, id, nowStr, nowStr); err != nil {
					return err
				}
				_, err := conn.ExecContext(ctx,
					`INSERT INTO post_rate_log (author_id, created_at) VALUES ('a1', ?)`, nowStr)
				return err
			})
			_, _ = st.DB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
			_ = st.Close()
		}
	}()

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		// P1 regression check: overview retry must NEVER double AgentsTotal (always 2, never 4!).
		ov := ReadSwarmOverviewItem(ctx, entry, time.Now().UTC())
		if ov.Health != SwarmHealthOK {
			readerErrs.Add(1)
		} else if ov.AgentsTotal != 2 || len(ov.AgentSamples) != 2 {
			doubledOverview.Add(1)
		}

		// G0-1b cross-table consistency check.
		var postCnt, rateCnt int
		_, health, _, _, _, err := withReadOnlyUIQuery(ctx, entry.DBPath, func(qctx context.Context, conn *sql.Conn, ver int) error {
			if err := conn.QueryRowContext(qctx, "SELECT COUNT(*) FROM posts").Scan(&postCnt); err != nil {
				return err
			}
			return conn.QueryRowContext(qctx, "SELECT COUNT(*) FROM post_rate_log").Scan(&rateCnt)
		})
		reads.Add(1)
		if err != nil || health != SwarmHealthOK {
			readerErrs.Add(1)
		} else if postCnt != rateCnt {
			inconsistent.Add(1)
		}
	}
	stop.Store(true)
	wg.Wait()

	if reads.Load() == 0 {
		t.Fatalf("expected >0 concurrent reads")
	}
	if doubledOverview.Load() > 0 {
		t.Fatalf("P1 regression: overview counts doubled on retry %d/%d times", doubledOverview.Load(), reads.Load())
	}
	if readerErrs.Load() > 0 || inconsistent.Load() > 0 {
		t.Fatalf("G0-1b race failed: reads=%d errs=%d inconsistent=%d", reads.Load(), readerErrs.Load(), inconsistent.Load())
	}
}

func TestUISnapshot_P4_PostsPaginationWithTimestampTiesAndLimitClamp(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Insert 42 posts where 12 share the EXACT SAME created_at timestamp (reproducing orch-claude's P4 repro!).
	tiedTS := "2026-12-13T10:00:00Z"
	for i := 0; i < 42; i++ {
		ts := tiedTS
		if i >= 12 {
			ts = FormatTime(time.Date(2026, 12, 13, 10, 0, i, 0, time.UTC))
		}
		pid := fmt.Sprintf("post-%03d", i)
		if _, err := st.DB.ExecContext(ctx,
			`INSERT INTO posts (post_id, version, material_version, thread_id, author_id, kind, summary, body, created_at, updated_at)
			 VALUES (?, 1, 1, 'thr-1', 'a1', 'STATUS', 'sum', 'body', ?, ?)`, pid, ts, ts); err != nil {
			t.Fatal(err)
		}
	}

	dbPath := filepath.Join(sh, "swarm.db")
	seen := make(map[string]bool)
	cursor := ""
	pages := 0
	for {
		page, err := ReadPostsPage(ctx, dbPath, "", "", "", cursor, 10)
		if err != nil {
			t.Fatalf("ReadPostsPage page %d: %v", pages, err)
		}
		pages++
		for _, p := range page.Posts {
			if seen[p.PostID] {
				t.Fatalf("P4 duplicate post %s on page %d", p.PostID, pages)
			}
			seen[p.PostID] = true
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
		if pages > 10 {
			t.Fatalf("pagination loop did not terminate")
		}
	}
	if len(seen) != 42 {
		t.Fatalf("P4 regression: expected all 42 posts across tied timestamps, got %d", len(seen))
	}

	// Verify limit > 100 clamps to 100 (not 50 — §B).
	if got := clampPageLimit(500); got != 100 {
		t.Fatalf("expected clampPageLimit(500)==100, got %d", got)
	}
	if got := clampPageLimit(0); got != 50 {
		t.Fatalf("expected clampPageLimit(0)==50, got %d", got)
	}
}

func TestUISnapshot_DetailAndInboxOpaquePagination(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	sh := filepath.Join(ws, ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if _, err := st.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "a1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
		Model: ModelInfo{Provider: "anthropic", Name: "opus"},
		Role:  &RoleSpec{Source: RoleHumanDefined, Title: "Backend", Tags: []string{"backend"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "a2", Profile: "p2", SessionID: "s2", CLIHarness: "antigravity-cli",
		Model: ModelInfo{Provider: "google", Name: "gemini"},
		Role:  &RoleSpec{Source: RoleHumanDefined, Title: "Reviewer", Tags: []string{"testing"}},
	}); err != nil {
		t.Fatal(err)
	}
	parentJob, err := st.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "pj", OriginProfile: "p1", OriginSessionID: "s1", OriginAgentID: "a1",
		Prompt: "Root task", IntentTags: []string{"backend"}, ExplicitTarget: "a1",
	})
	if err != nil {
		t.Fatal(err)
	}
	childJob, err := st.JobSubmit(ctx, JobSubmitRequest{
		RequestID: "cj", ParentJobID: parentJob.Job.JobID,
		OriginProfile: "p1", OriginSessionID: "s1", OriginAgentID: "a1",
		Prompt: "Child task", IntentTags: []string{"backend"}, ExplicitTarget: "a1",
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := st.BoardPost(ctx, BoardPostRequest{
			RequestID: NewID("bp"), AuthorID: "a2", Kind: KindFinding, JobID: parentJob.Job.JobID,
			Summary: "Note", Body: "Detail", Mentions: []string{"a1"},
		}); err != nil {
			t.Fatal(err)
		}
	}

	dbPath := filepath.Join(sh, "swarm.db")
	detail, err := ReadJobDetail(ctx, dbPath, parentJob.Job.JobID)
	if err != nil {
		t.Fatalf("ReadJobDetail: %v", err)
	}
	if detail.Job.JobID != parentJob.Job.JobID || len(detail.ChildJobs) != 1 || detail.ChildJobs[0].JobID != childJob.Job.JobID {
		t.Fatalf("unexpected job detail: %+v", detail)
	}
	if len(detail.LinkedPosts) != 3 || detail.ServerTime == "" {
		t.Fatalf("expected 3 linked posts & server_time, got posts=%d time=%q", len(detail.LinkedPosts), detail.ServerTime)
	}

	inboxPage1, err := ReadAgentInbox(ctx, dbPath, "a1", LaneUrgent, "", 2)
	if err != nil || len(inboxPage1.Items) != 2 || inboxPage1.NextCursor == "" || inboxPage1.ServerTime == "" {
		t.Fatalf("unexpected inbox page 1: err=%v page=%+v", err, inboxPage1)
	}
	inboxPage2, err := ReadAgentInbox(ctx, dbPath, "a1", LaneUrgent, inboxPage1.NextCursor, 2)
	if err != nil || len(inboxPage2.Items) != 1 || inboxPage2.NextCursor != "" {
		t.Fatalf("unexpected inbox page 2: err=%v page=%+v", err, inboxPage2)
	}
	if _, err := ReadAgentInbox(ctx, dbPath, "a1", LaneUrgent, "!!!not-valid-base64!!!", 2); err == nil {
		t.Fatalf("expected 400 error on malformed opaque cursor")
	}
}

func buildVersionedFixtureDB(t *testing.T, dbPath string, ver int, now time.Time) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+escapeSQLiteURIPath(filepath.ToSlash(dbPath))+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	postsMatCol := ""
	inboxDelivCol := ""
	if ver >= 2 {
		postsMatCol = "material_version INTEGER NOT NULL DEFAULT 1,"
		inboxDelivCol = "delivery_mode TEXT NOT NULL DEFAULT '',"
	}
	ddl := fmt.Sprintf(`
CREATE TABLE agents (
	agent_id TEXT PRIMARY KEY, profile TEXT NOT NULL, session_id TEXT NOT NULL,
	agent_tier TEXT NOT NULL, parent_agent_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
	trust_tier TEXT NOT NULL DEFAULT 'standard', workspace_root TEXT NOT NULL DEFAULT '',
	model_json TEXT NOT NULL, cli_harness TEXT NOT NULL, wake_mode TEXT NOT NULL,
	resume_handle_json TEXT NOT NULL DEFAULT '', role_json TEXT NOT NULL,
	role_updated_ns INTEGER NOT NULL DEFAULT 0, fingerprint_json TEXT NOT NULL,
	active_job_count INTEGER NOT NULL DEFAULT 0, max_concurrent_jobs INTEGER NOT NULL DEFAULT 2,
	delta_tau REAL NOT NULL DEFAULT 0.0, verdict_batch_count INTEGER NOT NULL DEFAULT 0,
	verdict_total_count INTEGER NOT NULL DEFAULT 0, verdict_pos_weight REAL NOT NULL DEFAULT 0.0,
	verdict_neg_weight REAL NOT NULL DEFAULT 0.0, registered_at TEXT NOT NULL,
	last_heartbeat TEXT NOT NULL, last_activity TEXT NOT NULL DEFAULT ''
);
CREATE TABLE jobs (
	job_id TEXT PRIMARY KEY, parent_job_id TEXT NOT NULL DEFAULT '', root_job_id TEXT NOT NULL,
	origin_profile TEXT NOT NULL, origin_session_id TEXT NOT NULL, origin_agent_id TEXT NOT NULL,
	owner_agent_id TEXT NOT NULL DEFAULT '', lease_id TEXT NOT NULL DEFAULT '',
	fencing_token INTEGER NOT NULL DEFAULT 0, lease_expires_at TEXT NOT NULL DEFAULT '',
	claim_expires_at TEXT NOT NULL DEFAULT '', bid_deadline_at TEXT NOT NULL DEFAULT '',
	triage_round INTEGER NOT NULL DEFAULT 1, excluded_agents_json TEXT NOT NULL DEFAULT '[]',
	prompt TEXT NOT NULL, intent_tags_json TEXT NOT NULL DEFAULT '[]',
	required_capabilities_json TEXT NOT NULL DEFAULT '[]', min_trust_tier TEXT NOT NULL DEFAULT 'standard',
	depends_on_json TEXT NOT NULL DEFAULT '[]', context_refs_json TEXT NOT NULL DEFAULT '[]',
	explicit_target TEXT NOT NULL DEFAULT '', complexity_hint TEXT NOT NULL DEFAULT 'medium',
	workspace_mode TEXT NOT NULL DEFAULT 'shared', status TEXT NOT NULL,
	result_summary TEXT NOT NULL DEFAULT '', artifact_refs_json TEXT NOT NULL DEFAULT '[]',
	merge_ref_json TEXT NOT NULL DEFAULT '', handoff_count INTEGER NOT NULL DEFAULT 0,
	stalled_notified INTEGER NOT NULL DEFAULT 0, last_milestone_at TEXT NOT NULL DEFAULT '',
	tests_result TEXT NOT NULL DEFAULT 'none_run', next_job_seq INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE job_bids (job_id TEXT NOT NULL, triage_round INTEGER NOT NULL, agent_id TEXT NOT NULL, request_id TEXT NOT NULL DEFAULT '', stance TEXT NOT NULL, confidence REAL NOT NULL, proposed_mode TEXT NOT NULL DEFAULT 'SOLO', needed_co_json TEXT NOT NULL DEFAULT '[]', rationale TEXT NOT NULL DEFAULT '', estimated_steps INTEGER NOT NULL DEFAULT 0, defer_to TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, PRIMARY KEY (job_id, triage_round, agent_id));
CREATE TABLE job_events (id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL, job_seq INTEGER NOT NULL, event_type TEXT NOT NULL, actor_id TEXT NOT NULL DEFAULT '', payload_json TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE job_questions (question_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, asked_by TEXT NOT NULL, prompt TEXT NOT NULL, options_json TEXT NOT NULL DEFAULT '[]', status TEXT NOT NULL, answer TEXT NOT NULL DEFAULT '', answered_by_session TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, resolved_at TEXT NOT NULL DEFAULT '');
CREATE TABLE posts (post_id TEXT PRIMARY KEY, version INTEGER NOT NULL DEFAULT 1, %s thread_id TEXT NOT NULL, parent_post_id TEXT NOT NULL DEFAULT '', job_id TEXT NOT NULL DEFAULT '', root_job_id TEXT NOT NULL DEFAULT '', author_id TEXT NOT NULL, kind TEXT NOT NULL, pinned INTEGER NOT NULL DEFAULT 0, summary TEXT NOT NULL, body TEXT NOT NULL, tags_json TEXT NOT NULL DEFAULT '[]', scope_files_json TEXT NOT NULL DEFAULT '[]', scope_symbols_json TEXT NOT NULL DEFAULT '[]', mentions_json TEXT NOT NULL DEFAULT '[]', artifact_refs_json TEXT NOT NULL DEFAULT '[]', urgency_hint TEXT NOT NULL DEFAULT 'NORMAL', blast_radius TEXT NOT NULL DEFAULT '', material INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE inbox_items (inbox_id TEXT PRIMARY KEY, inbox_seq INTEGER NOT NULL, recipient_id TEXT NOT NULL, lane TEXT NOT NULL, post_id TEXT NOT NULL DEFAULT '', post_version INTEGER NOT NULL DEFAULT 0, job_id TEXT NOT NULL DEFAULT '', job_seq INTEGER NOT NULL DEFAULT 0, question_id TEXT NOT NULL DEFAULT '', event_type TEXT NOT NULL DEFAULT '', relevance REAL NOT NULL DEFAULT 0.0, action_hint TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '', summary TEXT NOT NULL DEFAULT '', body TEXT NOT NULL DEFAULT '', options_json TEXT NOT NULL DEFAULT '[]', critical INTEGER NOT NULL DEFAULT 0, %s delivered_at TEXT NOT NULL DEFAULT '', acked_at TEXT NOT NULL DEFAULT '', verdict TEXT NOT NULL DEFAULT '', verdict_weight REAL NOT NULL DEFAULT 0.0, verdict_finalized INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, expires_at TEXT NOT NULL DEFAULT '');
CREATE TABLE late_discoveries (agent_id TEXT NOT NULL, post_id TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (agent_id, post_id));
CREATE TABLE file_locks (worktree_root TEXT NOT NULL, conflict_key TEXT NOT NULL, repo_path TEXT NOT NULL, holder_agent_id TEXT NOT NULL, expires_at TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (worktree_root, conflict_key));
CREATE TABLE coordination_episodes (episode_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, agent_id TEXT NOT NULL, model_name TEXT NOT NULL DEFAULT '', tags_json TEXT NOT NULL DEFAULT '[]', had_model_bid INTEGER NOT NULL DEFAULT 0, claimed_confidence REAL NOT NULL DEFAULT 0.0, tests_result TEXT NOT NULL DEFAULT 'none_run', handoff_count INTEGER NOT NULL DEFAULT 0, human_accepted INTEGER NOT NULL DEFAULT 1, override_score REAL, outcome_score REAL NOT NULL, final_status TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL);
CREATE TABLE sweeper_lease (id INTEGER PRIMARY KEY CHECK (id = 1), holder_id TEXT NOT NULL, expires_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE classifier_usage (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, post_id TEXT NOT NULL DEFAULT '', input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0, cost_usd REAL NOT NULL DEFAULT 0.0, tier TEXT NOT NULL);
CREATE TABLE urgent_escalations (id INTEGER PRIMARY KEY AUTOINCREMENT, author_id TEXT NOT NULL, post_id TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE post_rate_log (id INTEGER PRIMARY KEY AUTOINCREMENT, author_id TEXT NOT NULL, created_at TEXT NOT NULL);
PRAGMA user_version = %d;
`, postsMatCol, inboxDelivCol, ver)
	if _, err := db.Exec(ddl); err != nil {
		t.Fatal(err)
	}
	nowStr := FormatTime(now)
	aid := fmt.Sprintf("v%d-orch", ver)
	if _, err := db.Exec(
		`INSERT INTO agents (agent_id, profile, session_id, agent_tier, status, model_json, cli_harness, wake_mode, role_json, fingerprint_json, registered_at, last_heartbeat, last_activity)
		 VALUES (?, 'claude-1', 'sess-vx', 'orchestrator', 'ONLINE', '{"provider":"anthropic","name":"opus"}', 'claude-code', 'wait_loop', '{"source":"human_defined","title":"Reviewer"}', '{"work_state":"IDLE"}', ?, ?, ?)`,
		aid, nowStr, nowStr, nowStr); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO posts (post_id, version, thread_id, author_id, kind, summary, body, created_at, updated_at)
		 VALUES ('p-vx', 1, 't-vx', ?, 'PLAN', 'vx summary', 'vx body', ?, ?)`,
		aid, nowStr, nowStr); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO inbox_items (inbox_id, inbox_seq, recipient_id, lane, summary, created_at)
		 VALUES ('inb-vx', 1, ?, 'URGENT', 'hello', ?)`,
		aid, nowStr); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE);"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
