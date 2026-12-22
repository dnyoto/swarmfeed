package core

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func openWaitTestStore(t *testing.T, wakeBackend string) *Store {
	t.Helper()
	t.Setenv("SWARM_GLOBAL_HOME", t.TempDir())
	sh := filepath.Join(t.TempDir(), ".swarm")
	st, err := Open(OpenOptions{SwarmHome: sh, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	switch wakeBackend {
	case "per_agent_doorbell":
		st.Wake = NewDoorbellWakeBackend(sh)
	default:
		st.Wake = NewSQLitePollWakeBackend()
	}
	return st
}

func TestWait_Indefinite_WakesAndStopsCleanly(t *testing.T) {
	for _, backend := range []string{"per_agent_doorbell", "sqlite_poll"} {
		backend := backend
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			s := openWaitTestStore(t, backend)

			a1, err := s.AgentRegister(ctx, AgentRegisterRequest{
				AgentID: "a1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
			})
			if err != nil {
				t.Fatal(err)
			}
			a2, err := s.AgentRegister(ctx, AgentRegisterRequest{
				AgentID: "a2", Profile: "p2", SessionID: "s2", CLIHarness: "antigravity-cli",
			})
			if err != nil {
				t.Fatal(err)
			}

			// 1. timeout=0 stays armed past poll ticks and wakes promptly on URGENT event.
			type waitOut struct {
				res *WaitResult
				err error
			}
			ch := make(chan waitOut, 1)
			go func() {
				r, e := s.Wait(ctx, a1.Agent.AgentID, 0, 0, 25*time.Millisecond)
				ch <- waitOut{r, e}
			}()

			time.Sleep(120 * time.Millisecond)
			select {
			case out := <-ch:
				t.Fatalf("indefinite Wait returned prematurely before any event: %+v err=%v", out.res, out.err)
			default:
			}

			if _, err := s.BoardPost(ctx, BoardPostRequest{
				RequestID: "w-urg-1", AuthorID: a2.Agent.AgentID, Kind: KindFinding,
				Summary: "Ping a1", Body: "@a1 wake up", Mentions: []string{a1.Agent.AgentID}, UrgencyHint: LaneUrgent,
			}); err != nil {
				t.Fatal(err)
			}

			var lastSeq int64
			select {
			case out := <-ch:
				if out.err != nil || out.res == nil || out.res.Status != "woken" || len(out.res.Events) != 1 {
					t.Fatalf("expected woken on URGENT event, got res=%+v err=%v", out.res, out.err)
				}
				lastSeq = out.res.LatestSeq
			case <-time.After(3 * time.Second):
				t.Fatalf("indefinite Wait did not wake on URGENT event")
			}

			// 2. timeout=0 exits promptly with status="stopped", stop_reason="session_stop" on AgentStop.
			ch2 := make(chan waitOut, 1)
			go func() {
				r, e := s.Wait(ctx, a1.Agent.AgentID, lastSeq, 0, 25*time.Millisecond)
				ch2 <- waitOut{r, e}
			}()
			time.Sleep(80 * time.Millisecond)
			if _, err := s.AgentStop(ctx, a1.Agent.AgentID); err != nil {
				t.Fatal(err)
			}
			select {
			case out := <-ch2:
				if out.err != nil || out.res == nil || out.res.Status != "stopped" || out.res.StopReason != "session_stop" {
					t.Fatalf("expected stopped/session_stop after AgentStop, got res=%+v err=%v", out.res, out.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("indefinite Wait did not exit promptly after AgentStop")
			}

			// 3. Re-entering Wait while already DONE with no new events returns stopped immediately.
			rDone, err := s.Wait(ctx, a1.Agent.AgentID, lastSeq, 0, 25*time.Millisecond)
			if err != nil || rDone.Status != "stopped" || rDone.StopReason != "session_stop" {
				t.Fatalf("expected immediate stopped for already-DONE agent, got res=%+v err=%v", rDone, err)
			}

			// 4. Heartbeat(StatusDone) also wakes and stops a waiting orchestrator cleanly.
			ch3 := make(chan waitOut, 1)
			go func() {
				r, e := s.Wait(ctx, a2.Agent.AgentID, 0, 0, 25*time.Millisecond)
				ch3 <- waitOut{r, e}
			}()
			time.Sleep(80 * time.Millisecond)
			if _, err := s.AgentHeartbeat(ctx, AgentHeartbeatRequest{
				AgentID: a2.Agent.AgentID, Status: StatusDone,
			}); err != nil {
				t.Fatal(err)
			}
			select {
			case out := <-ch3:
				if out.err != nil || out.res == nil || out.res.Status != "stopped" || out.res.StopReason != "session_stop" {
					t.Fatalf("expected stopped/session_stop after Heartbeat(DONE), got res=%+v err=%v", out.res, out.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("indefinite Wait did not exit promptly after Heartbeat(DONE)")
			}
		})
	}
}

func TestWait_UnregisteredAgentReturnsNotFound(t *testing.T) {
	for _, backend := range []string{"per_agent_doorbell", "sqlite_poll"} {
		backend := backend
		t.Run(backend, func(t *testing.T) {
			s := openWaitTestStore(t, backend)
			start := time.Now()
			res, err := s.Wait(context.Background(), "orch-typo", 0, 0, 25*time.Millisecond)
			if !IsReason(err, "AGENT_NOT_FOUND") {
				t.Fatalf("expected AGENT_NOT_FOUND for unregistered agent, got res=%+v err=%v", res, err)
			}
			if time.Since(start) > 1*time.Second {
				t.Fatalf("expected immediate AGENT_NOT_FOUND, took %v", time.Since(start))
			}
		})
	}
}

func TestWait_DeadTrackedCLIReturnsStoppedCLIExited(t *testing.T) {
	for _, backend := range []string{"per_agent_doorbell", "sqlite_poll"} {
		backend := backend
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			s := openWaitTestStore(t, backend)

			// 1. Agent with DB-recorded (cli_pid, cli_started_at_ns) stops cleanly when CLI exits.
			const fakePID = 424242
			const fakeStartNS = int64(1700000000000000000)
			if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
				AgentID: "a-db", Profile: "p-db", SessionID: "s-db", CLIHarness: "claude-code",
				CLIPID: fakePID, CLIStartedAtNS: fakeStartNS,
			}); err != nil {
				t.Fatal(err)
			}

			var dbCLIAlive atomic.Bool
			dbCLIAlive.Store(true)
			aliveFn := func(pid int, startNS int64) bool {
				return pid == fakePID && startNS == fakeStartNS && dbCLIAlive.Load()
			}

			type waitOut struct {
				res *WaitResult
				err error
			}
			ch := make(chan waitOut, 1)
			go func() {
				r, e := s.WaitWithOptions(ctx, WaitOptions{
					AgentID:          "a-db",
					AfterSeq:         0,
					Timeout:          0,
					PollInterval:     25 * time.Millisecond,
					CLICheckInterval: 30 * time.Millisecond,
					ProcAliveFn:      aliveFn,
				})
				ch <- waitOut{r, e}
			}()

			time.Sleep(100 * time.Millisecond)
			select {
			case out := <-ch:
				t.Fatalf("Wait exited while DB-tracked CLI was still alive: %+v err=%v", out.res, out.err)
			default:
			}

			// A signalled sentinel marking OFFLINE while the CLI is still alive must NOT stop the listener.
			if _, err := s.AgentHeartbeat(ctx, AgentHeartbeatRequest{
				AgentID: "a-db", Status: StatusOffline, ShutdownReason: ShutdownReasonSignal,
			}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(80 * time.Millisecond)
			select {
			case out := <-ch:
				t.Fatalf("Wait stopped on OFFLINE/signal while CLI was still alive: %+v err=%v", out.res, out.err)
			default:
			}

			// Now simulate parent CLI exit -> Wait exits cleanly with stopped/cli_exited on BOTH backends.
			dbCLIAlive.Store(false)
			select {
			case out := <-ch:
				if out.err != nil || out.res == nil || out.res.Status != "stopped" || out.res.StopReason != "cli_exited" {
					t.Fatalf("expected stopped/cli_exited when DB-tracked CLI died, got res=%+v err=%v", out.res, out.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("Wait did not exit after DB-tracked CLI died")
			}

			// 2. Agent with unverified (cli_pid > 0, cli_started_at_ns == 0) must NOT be stopped prematurely.
			if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
				AgentID: "a-unverified", Profile: "p-unv", SessionID: "s-unv", CLIHarness: "custom",
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DB.ExecContext(ctx, `UPDATE agents SET cli_pid = 999999, cli_started_at_ns = 0 WHERE agent_id = 'a-unverified'`); err != nil {
				t.Fatal(err)
			}
			resUnv, err := s.WaitWithOptions(ctx, WaitOptions{
				AgentID:          "a-unverified",
				Timeout:          120 * time.Millisecond,
				PollInterval:     25 * time.Millisecond,
				CLICheckInterval: 20 * time.Millisecond,
				ProcAliveFn:      func(int, int64) bool { return false },
			})
			if err != nil || resUnv.Status != "timeout" {
				t.Fatalf("expected timeout (not cli_exited) when cli_started_at_ns==0, got res=%+v err=%v", resUnv, err)
			}

			// 3. Explicit WaitOptions.CLIPID stops cleanly when that CLI exits.
			if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
				AgentID: "a-exp", Profile: "p-exp", SessionID: "s-exp", CLIHarness: "custom",
			}); err != nil {
				t.Fatal(err)
			}
			var expAlive atomic.Bool
			expAlive.Store(true)
			chExp := make(chan waitOut, 1)
			go func() {
				r, e := s.WaitWithOptions(ctx, WaitOptions{
					AgentID:          "a-exp",
					Timeout:          0,
					PollInterval:     25 * time.Millisecond,
					CLIPID:           777777,
					CLIStartedAtNS:   1700000000000000001,
					CLICheckInterval: 30 * time.Millisecond,
					ProcAliveFn:      func(pid int, st int64) bool { return pid == 777777 && st == 1700000000000000001 && expAlive.Load() },
				})
				chExp <- waitOut{r, e}
			}()
			time.Sleep(80 * time.Millisecond)
			expAlive.Store(false)
			select {
			case out := <-chExp:
				if out.err != nil || out.res == nil || out.res.Status != "stopped" || out.res.StopReason != "cli_exited" {
					t.Fatalf("expected stopped/cli_exited for explicit CLIPID, got res=%+v err=%v", out.res, out.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("Wait did not exit after explicit CLIPID died")
			}
		})
	}
}

func TestWait_WorkerDoneDoesNotCreateWakeDir(t *testing.T) {
	ctx := context.Background()
	s := openWaitTestStore(t, "per_agent_doorbell")
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "parent-1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AgentRegister(ctx, AgentRegisterRequest{
		AgentID: "sub-x", SessionID: "s-sub", AgentTier: TierWorker, ParentAgentID: "parent-1", CLIHarness: "claude-code",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AgentHeartbeat(ctx, AgentHeartbeatRequest{
		AgentID: "sub-x", Status: StatusDone,
	}); err != nil {
		t.Fatal(err)
	}
	wakePath := filepath.Join(s.SwarmHome, "wake", "sub-x")
	if _, err := os.Stat(wakePath); !os.IsNotExist(err) {
		t.Fatalf("expected no wake folder created for worker DONE heartbeat, got err=%v", err)
	}
}

func TestWait_ContextCancelReturnsStoppedSignal_AndExplicitTimeoutReturnsTimeout(t *testing.T) {
	s := openWaitTestStore(t, "per_agent_doorbell")
	if _, err := s.AgentRegister(context.Background(), AgentRegisterRequest{
		AgentID: "a1", Profile: "p1", SessionID: "s1", CLIHarness: "claude-code",
	}); err != nil {
		t.Fatal(err)
	}

	// Parent context canceled (SIGINT/SIGTERM on CLI exit) -> status="stopped", stop_reason="signal".
	cctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(80 * time.Millisecond)
		cancel()
	}()
	resSig, err := s.Wait(cctx, "a1", 0, 0, 25*time.Millisecond)
	if err != nil || resSig.Status != "stopped" || resSig.StopReason != "signal" {
		t.Fatalf("expected stopped/signal on parent ctx cancel, got res=%+v err=%v", resSig, err)
	}

	// Explicit positive timeout still returns status="timeout" (backwards-compatible).
	resTO, err := s.Wait(context.Background(), "a1", 0, 120*time.Millisecond, 25*time.Millisecond)
	if err != nil || resTO.Status != "timeout" || resTO.StopReason != "" {
		t.Fatalf("expected timeout on explicit positive timeout, got res=%+v err=%v", resTO, err)
	}
}
