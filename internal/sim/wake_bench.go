package sim

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

type WakeBenchOptions struct {
	WaiterBinary       string
	Scales             []int   // default 5, 20, 100
	EventsPerConfig    int     // default 200 (Poisson arrivals per Q1)
	IdleSeconds        int     // default 20 (pure Idle Phase duration per B4)
	MeanInterArrivalMs float64 // default 100.0 (realistic active-swarm Poisson rate per B4)
	IncludeControl     bool    // optional in-process 1-Store-per-goroutine control (Q3)
}

type WaiterSummary struct {
	AgentID       string  `json:"agent_id"`
	LatenciesMs   []int   `json:"latencies_ms"`
	IdleDBReads   int64   `json:"idle_db_reads"`
	IdleCPUSec    float64 `json:"idle_cpu_sec"`
	EventDBReads  int64   `json:"event_db_reads"`
	EventCPUSec   float64 `json:"event_cpu_sec"`
	DoorbellWakes int     `json:"doorbell_wakes"`
	FallbackWakes int     `json:"fallback_wakes"`
	DVWakes       int     `json:"dv_wakes"`
	EventWakes    int     `json:"event_wakes"`
}

// RunWaiterChild is the hidden `swarmsim waiter` entry point executed by N real OS child processes (Q3 & B4).
// It runs two strictly separated phases after process startup completes:
//   Phase 1 (Pure Idle Phase): zero URGENT events, steady background heartbeats, zero watcher goroutines;
//     snapshots currentProcessCPUSec() right before and right after store.Wait(idleDur) to exclude startup CPU!
//   Phase 2 (Event Latency Phase): parks in store.Wait until stopFile appears, recording Poisson URGENT latencies and wake paths.
func RunWaiterChild(ctx context.Context, swarmHome, agentID, backendName string, pollMs, idleMs int, startFile, stopFile string) (*WaiterSummary, error) {
	store, err := core.Open(core.OpenOptions{SwarmHome: swarmHome})
	if err != nil {
		return nil, err
	}
	defer store.Close()

	if backendName == "per_agent_doorbell" || backendName == "doorbell" {
		store.Wake = core.NewDoorbellWakeBackend(swarmHome)
	} else {
		store.Wake = core.NewSQLitePollWakeBackend()
	}

	sum := &WaiterSummary{AgentID: agentID}
	pollDur := time.Duration(pollMs) * time.Millisecond
	var cursor int64

	// Signal readiness to parent AFTER Go runtime + SQLite Open + WAL attach complete.
	readyPath := filepath.Join(swarmHome, "ready_"+agentID)
	_ = os.WriteFile(readyPath, []byte("1"), 0o600)

	// Wait for synchronized start barrier so all N processes enter Phase 1 together (zero startup skew).
	if startFile != "" {
		for ctx.Err() == nil {
			if _, err := os.Stat(startFile); err == nil {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
	}

	// Phase 1: Pure Idle Phase (no URGENT events, no extra watcher goroutine, startup CPU excluded!).
	if idleMs > 0 && ctx.Err() == nil {
		idleDur := time.Duration(idleMs) * time.Millisecond
		cpu0 := currentProcessCPUSec()
		res, err := store.Wait(ctx, agentID, cursor, idleDur, pollDur)
		cpu1 := currentProcessCPUSec()
		if cpu1 > cpu0 {
			sum.IdleCPUSec = cpu1 - cpu0
		}
		if err == nil && res != nil {
			sum.IdleDBReads += res.DBReads
			if res.LatestSeq > cursor {
				cursor = res.LatestSeq
			}
		}
		// Signal parent that this waiter has cleanly finished Phase 1.
		_ = os.WriteFile(filepath.Join(swarmHome, "idle_done_"+agentID), []byte("1"), 0o600)
	}

	// Phase 2: Event Latency Phase (watch stopFile in background so store.Wait stays cleanly parked).
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	go func() {
		tk := time.NewTicker(150 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-waitCtx.Done():
				return
			case <-tk.C:
				if stopFile != "" {
					if _, err := os.Stat(stopFile); err == nil {
						cancelWait()
						return
					}
				}
			}
		}
	}()

	evCPU0 := currentProcessCPUSec()
	for waitCtx.Err() == nil {
		res, err := store.Wait(waitCtx, agentID, cursor, 60*time.Second, pollDur)
		if err != nil {
			if waitCtx.Err() != nil {
				break
			}
			continue
		}
		sum.EventDBReads += res.DBReads
		if res.Status == "woken" {
			recvNs := time.Now().UnixNano()
			switch res.WokenBy {
			case core.WokenByDoorbell:
				sum.DoorbellWakes++
			case core.WokenByFallback:
				sum.FallbackWakes++
			case core.WokenByDataVersion:
				sum.DVWakes++
			default:
				sum.EventWakes++
			}
			for _, ev := range res.Events {
				var p struct {
					SentNs int64 `json:"sent_ns"`
				}
				if json.Unmarshal([]byte(ev.Body), &p) == nil && p.SentNs > 0 {
					latMs := int((recvNs - p.SentNs) / 1_000_000)
					if latMs < 0 {
						latMs = 0
					}
					sum.LatenciesMs = append(sum.LatenciesMs, latMs)
				}
			}
			cursor = res.LatestSeq
		}
	}
	if evCPU1 := currentProcessCPUSec(); evCPU1 > evCPU0 {
		sum.EventCPUSec = evCPU1 - evCPU0
	}
	return sum, nil
}

// RunWakeBenchmark runs the real multi-process Windows/POSIX wake benchmark (Q1–Q3 & B4).
func RunWakeBenchmark(ctx context.Context, opts WakeBenchOptions) (*WakeSection, error) {
	if len(opts.Scales) == 0 {
		opts.Scales = []int{5, 20, 100}
	}
	if opts.EventsPerConfig <= 0 {
		opts.EventsPerConfig = 200
	}
	if opts.IdleSeconds <= 0 {
		opts.IdleSeconds = 20
	}
	if opts.MeanInterArrivalMs <= 0 {
		opts.MeanInterArrivalMs = 100.0
	}
	bin := opts.WaiterBinary
	if bin == "" {
		if exe, err := os.Executable(); err == nil {
			bin = exe
		}
	}

	ws := &WakeSection{
		Topology:        "1 process per waiter",
		EventsPerConfig: opts.EventsPerConfig,
	}

	configs := []struct {
		backend    string
		label      string
		intervalMs int
	}{
		{"sqlite_poll", "sqlite_poll", 500},
		{"sqlite_poll", "sqlite_poll", 250},
		{"per_agent_doorbell", "doorbell", 250},
	}

	for _, n := range opts.Scales {
		for _, cfg := range configs {
			if n >= 20 && cfg.intervalMs == 500 {
				continue
			}
			row, err := runMultiProcessWakeConfig(ctx, bin, n, cfg.backend, cfg.label, cfg.intervalMs, opts.IdleSeconds, opts.EventsPerConfig, opts.MeanInterArrivalMs)
			if err != nil {
				return nil, fmt.Errorf("wake bench N=%d %s %dms: %w", n, cfg.backend, cfg.intervalMs, err)
			}
			ws.Rows = append(ws.Rows, *row)
		}
	}

	if opts.IncludeControl {
		for _, cfg := range []struct {
			backend, label string
			intervalMs     int
		}{
			{"sqlite_poll", "sqlite_poll", 250},
			{"per_agent_doorbell", "doorbell", 250},
		} {
			ctrl, err := runInProcessWakeControl(ctx, 20, cfg.backend, cfg.label, cfg.intervalMs, minSim(opts.EventsPerConfig, 100))
			if err == nil {
				ws.ControlRows = append(ws.ControlRows, *ctrl)
			}
		}
	}
	return ws, nil
}

func runMultiProcessWakeConfig(ctx context.Context, waiterBin string, n int, backend, label string, pollMs, idleSec, numEvents int, meanInterArrivalMs float64) (*WakeRow, error) {
	tmpDir, err := os.MkdirTemp("", fmt.Sprintf("swarm-wake-%s-n%d-*", label, n))
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	swarmHome := filepath.Join(tmpDir, ".swarm")
	writer, err := core.Open(core.OpenOptions{SwarmHome: swarmHome, AutoInit: true})
	if err != nil {
		return nil, err
	}
	defer writer.Close()
	if backend == "per_agent_doorbell" {
		writer.Wake = core.NewDoorbellWakeBackend(swarmHome)
	} else {
		writer.Wake = core.NewSQLitePollWakeBackend()
	}

	agentIDs := make([]string, n)
	for i := 0; i < n; i++ {
		aid := fmt.Sprintf("w-%03d", i)
		agentIDs[i] = aid
		_, err := writer.AgentRegister(ctx, core.AgentRegisterRequest{
			AgentID: aid, Profile: aid, SessionID: "s-" + aid,
			AgentTier: core.TierWorker, CLIHarness: "sim-waiter",
			Model: core.ModelInfo{Provider: "sim", Name: "m"},
		})
		if err != nil {
			return nil, err
		}
	}

	startFile := filepath.Join(swarmHome, "START_IDLE")
	stopFile := filepath.Join(swarmHome, "STOP_WAITERS")
	idleMs := idleSec * 1000

	type childProc struct {
		cmd *exec.Cmd
		out bytes.Buffer
	}
	children := make([]*childProc, n)
	for i, aid := range agentIDs {
		cmd := exec.CommandContext(ctx, waiterBin, "waiter",
			"--swarm-home", swarmHome,
			"--agent", aid,
			"--backend", backend,
			"--poll-ms", fmt.Sprintf("%d", pollMs),
			"--idle-ms", fmt.Sprintf("%d", idleMs),
			"--start-file", startFile,
			"--stop-file", stopFile,
		)
		cp := &childProc{cmd: cmd}
		cmd.Stdout = &cp.out
		if err := cmd.Start(); err != nil {
			for j := 0; j < i; j++ {
				_ = children[j].cmd.Process.Kill()
			}
			return nil, fmt.Errorf("spawn waiter %s: %w", aid, err)
		}
		children[i] = cp
	}

	// Wait until all N children have completed process startup + SQLite Open (up to 30s).
	waitForMarkers := func(prefix string, maxWait time.Duration) {
		deadline := time.Now().Add(maxWait)
		for {
			count := 0
			for _, aid := range agentIDs {
				if _, err := os.Stat(filepath.Join(swarmHome, prefix+aid)); err == nil {
					count++
				}
			}
			if count == n || time.Now().After(deadline) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitForMarkers("ready_", 30*time.Second)

	// Start steady background heartbeat load across all N agents (realistic active WAL write traffic during BOTH phases!).
	hbCtx, hbCancel := context.WithCancel(ctx)
	var busyCount atomic.Int64
	var writeTxMsMu sync.Mutex
	var writeTxMs []float64

	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		hbTick := time.NewTicker(300 * time.Millisecond)
		defer hbTick.Stop()
		cursor := 0
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-hbTick.C:
				batch := maxSim(1, n/10)
				for k := 0; k < batch; k++ {
					aid := agentIDs[cursor%n]
					cursor++
					t0 := time.Now()
					_, err := writer.AgentHeartbeat(hbCtx, core.AgentHeartbeatRequest{AgentID: aid})
					dt := float64(time.Since(t0).Microseconds()) / 1000.0
					writeTxMsMu.Lock()
					writeTxMs = append(writeTxMs, dt)
					writeTxMsMu.Unlock()
					if err != nil && strings.Contains(err.Error(), "BUSY") {
						busyCount.Add(1)
					}
				}
			}
		}
	}()

	// Phase 1: Synchronized Pure Idle Phase (zero URGENT events, heartbeats only!).
	idleStart := time.Now()
	_ = os.WriteFile(startFile, []byte("go"), 0o600)
	waitForMarkers("idle_done_", time.Duration(idleSec+15)*time.Second)
	idleDur := time.Since(idleStart).Seconds()
	if idleDur < float64(idleSec) {
		idleDur = float64(idleSec)
	}
	// Let all N waiters park inside Phase 2 store.Wait before emitting the first URGENT event.
	time.Sleep(300 * time.Millisecond)

	// Phase 2: Emit numEvents Poisson-arriving URGENT events at realistic mean spacing (Q1 & B4).
	rng := rand.New(rand.NewPCG(uint64(n*1000+pollMs), 0xfeedface))
	evStart := time.Now()

	for i := 0; i < numEvents; i++ {
		u := rng.Float64()
		if u < 1e-9 {
			u = 1e-9
		}
		sleepMs := -math.Log(u) * meanInterArrivalMs
		if sleepMs > 600 {
			sleepMs = 600
		}
		time.Sleep(time.Duration(sleepMs * float64(time.Millisecond)))

		target := agentIDs[rng.IntN(n)]
		payload, _ := json.Marshal(map[string]any{"sent_ns": time.Now().UnixNano(), "seq": i})
		t0 := time.Now()
		err := emitDirectUrgent(ctx, writer, target, string(payload))
		dt := float64(time.Since(t0).Microseconds()) / 1000.0
		writeTxMsMu.Lock()
		writeTxMs = append(writeTxMs, dt)
		writeTxMsMu.Unlock()
		if err != nil && strings.Contains(err.Error(), "BUSY") {
			busyCount.Add(1)
		}
	}

	// Give waiters 600ms to drain final wakes, then cleanly stop heartbeats and waiters.
	time.Sleep(600 * time.Millisecond)
	hbCancel()
	hbWG.Wait()
	evDur := time.Since(evStart).Seconds()
	_ = os.WriteFile(stopFile, []byte("stop"), 0o600)

	var (
		allLats         []int
		totalIdleReads  int64
		totalIdleCPUSec float64
		totalEvReads    int64
		totalWakes      int
		fallbackWakes   int
	)
	for _, cp := range children {
		_ = cp.cmd.Wait()
		var sum WaiterSummary
		if err := json.Unmarshal(bytes.TrimSpace(cp.out.Bytes()), &sum); err == nil {
			allLats = append(allLats, sum.LatenciesMs...)
			totalIdleReads += sum.IdleDBReads
			totalIdleCPUSec += sum.IdleCPUSec
			totalEvReads += sum.EventDBReads
			totalWakes += sum.DoorbellWakes + sum.FallbackWakes + sum.DVWakes + sum.EventWakes
			fallbackWakes += sum.FallbackWakes
		}
	}

	// Measure N-way ABORT fan-out Notify cost (10 trials after waiters exit so EventDBReads stays clean).
	var fanOutMs []float64
	if n >= 20 {
		for _, aid := range agentIDs {
			_ = writer.Wake.Notify(aid)
		}
		for trial := 0; trial < 10; trial++ {
			t0 := time.Now()
			for _, aid := range agentIDs {
				_ = writer.Wake.Notify(aid)
			}
			fanOutMs = append(fanOutMs, float64(time.Since(t0).Microseconds())/1000.0)
		}
	}

	var fbPtr *float64
	if label == "doorbell" {
		fbPct := 0.0
		if totalWakes > 0 {
			fbPct = 100.0 * float64(fallbackWakes) / float64(totalWakes)
		}
		fbPtr = ptrFloat(fbPct)
	}

	// B4: Compute idle rd/s and CPU s/min STRICTLY from the pure Idle Phase (excluding startup CPU and event load!).
	idleWindow := float64(idleSec)
	idleRdPerS := float64(totalIdleReads) / idleWindow
	cpuPerMin := (totalIdleCPUSec / idleWindow) * 60.0
	evRdPerS := 0.0
	if evDur > 0 {
		evRdPerS = float64(totalEvReads) / evDur
	}

	writeTxMsMu.Lock()
	txP95 := percentileFloat(writeTxMs, 0.95)
	txP99 := percentileFloat(writeTxMs, 0.99)
	writeTxMsMu.Unlock()

	var fanP50, fanP95 float64
	if len(fanOutMs) > 0 {
		fanP50 = percentileFloat(fanOutMs, 0.50)
		fanP95 = percentileFloat(fanOutMs, 0.95)
	}

	return &WakeRow{
		Backend:        label,
		IntervalMs:     pollMs,
		N:              n,
		P50Ms:          percentileInt(allLats, 0.50),
		P95Ms:          percentileInt(allLats, 0.95),
		IdleReadsPerS:  idleRdPerS,
		CPUSecPerMin:   cpuPerMin,
		IdleDurationS:  idleWindow,
		EventReadsPerS: evRdPerS,
		FallbackPct:    fbPtr,
		WriteTxP95Ms:   txP95,
		WriteTxP99Ms:   txP99,
		FanOutMsP50:    fanP50,
		FanOutMsP95:    fanP95,
		SQLiteBusy:     int(busyCount.Load()),
		EventsCount:    len(allLats),
		Topology:       "child_process",
	}, nil
}

// runInProcessWakeControl opens one dedicated Store per waiter goroutine (per W2/Q3).
func runInProcessWakeControl(ctx context.Context, n int, backend, label string, pollMs, numEvents int) (*WakeRow, error) {
	tmpDir, err := os.MkdirTemp("", "swarm-wake-ctrl-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	swarmHome := filepath.Join(tmpDir, ".swarm")
	writer, err := core.Open(core.OpenOptions{SwarmHome: swarmHome, AutoInit: true})
	if err != nil {
		return nil, err
	}
	defer writer.Close()
	if backend == "per_agent_doorbell" {
		writer.Wake = core.NewDoorbellWakeBackend(swarmHome)
	}

	agentIDs := make([]string, n)
	for i := 0; i < n; i++ {
		aid := fmt.Sprintf("cw-%03d", i)
		agentIDs[i] = aid
		_, _ = writer.AgentRegister(ctx, core.AgentRegisterRequest{
			AgentID: aid, Profile: aid, SessionID: "s-" + aid,
			AgentTier: core.TierWorker, CLIHarness: "sim-ctrl",
			Model: core.ModelInfo{Provider: "sim", Name: "m"},
		})
	}

	runCtx, cancel := context.WithCancel(ctx)
	var mu sync.Mutex
	var allLats []int
	var totalReads atomic.Int64
	var wg sync.WaitGroup

	for _, aid := range agentIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			st, err := core.Open(core.OpenOptions{SwarmHome: swarmHome})
			if err != nil {
				return
			}
			defer st.Close()
			if backend == "per_agent_doorbell" {
				st.Wake = core.NewDoorbellWakeBackend(swarmHome)
			}
			var cur int64
			for runCtx.Err() == nil {
				res, err := st.Wait(runCtx, id, cur, 300*time.Millisecond, time.Duration(pollMs)*time.Millisecond)
				if err != nil {
					continue
				}
				totalReads.Add(res.DBReads)
				if res.Status == "woken" {
					recvNs := time.Now().UnixNano()
					for _, ev := range res.Events {
						var p struct {
							SentNs int64 `json:"sent_ns"`
						}
						if json.Unmarshal([]byte(ev.Body), &p) == nil && p.SentNs > 0 {
							mu.Lock()
							allLats = append(allLats, maxSim(0, int((recvNs-p.SentNs)/1_000_000)))
							mu.Unlock()
						}
					}
					cur = res.LatestSeq
				}
			}
		}(aid)
	}

	time.Sleep(150 * time.Millisecond)
	start := time.Now()
	rng := rand.New(rand.NewPCG(777, 888))
	for i := 0; i < numEvents; i++ {
		time.Sleep(time.Duration(10+rng.IntN(30)) * time.Millisecond)
		payload, _ := json.Marshal(map[string]any{"sent_ns": time.Now().UnixNano()})
		_ = emitDirectUrgent(ctx, writer, agentIDs[rng.IntN(n)], string(payload))
	}
	time.Sleep(400 * time.Millisecond)
	dur := time.Since(start).Seconds()
	cancel()
	wg.Wait()

	return &WakeRow{
		Backend:       label,
		IntervalMs:    pollMs,
		N:             n,
		P50Ms:         percentileInt(allLats, 0.50),
		P95Ms:         percentileInt(allLats, 0.95),
		IdleReadsPerS: float64(totalReads.Load()) / math.Max(0.1, dur),
		EventsCount:   len(allLats),
		Topology:      "in_process_control",
	}, nil
}

func emitDirectUrgent(ctx context.Context, writer *core.Store, recipientID, body string) error {
	conn, err := writer.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE;"); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx,
		`INSERT INTO agent_seq_counters (agent_id, next_inbox_seq) VALUES (?, 1)
		 ON CONFLICT(agent_id) DO UPDATE SET next_inbox_seq = next_inbox_seq + 1`, recipientID)
	if err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK;")
		return err
	}
	var seq int64
	if err := conn.QueryRowContext(ctx, "SELECT next_inbox_seq FROM agent_seq_counters WHERE agent_id = ?", recipientID).Scan(&seq); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK;")
		return err
	}
	_, err = conn.ExecContext(ctx,
		`INSERT INTO inbox_items (inbox_id, inbox_seq, recipient_id, lane, event_type, relevance, summary, body, critical, created_at)
		 VALUES (?, ?, ?, ?, 'WAKE_PING', 1.0, 'wake ping', ?, 1, ?)`,
		core.NewID("inb"), seq, recipientID, core.LaneUrgent, body, core.FormatTime(time.Now().UTC()))
	if err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK;")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT;"); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK;")
		return err
	}
	return writer.Wake.Notify(recipientID)
}

// Unused import guard for sql.
var _ *sql.Conn
