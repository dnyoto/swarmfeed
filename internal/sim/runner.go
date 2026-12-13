package sim

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

type RunOptions struct {
	Scenario      string // all | multi | coupled | storm | wake
	Scales        []int  // default 1,3,5,20,100,150
	Seeds         int    // default 20
	BaseSeed      uint64 // default 42
	PostsPerSeed  int    // default 40
	Mode          string // mock | live
	Sigma         float64
	RunSigmaSweep bool
	RunWakeBench  bool
	WakeEvents    int     // default 200
	WakeScales    []int   // default 5,20,100
	WakeIdleSec   int     // default 20 (pure Idle Phase duration per B4)
	WakeMeanMs    float64 // default 100.0 (Poisson mean inter-arrival ms per B4)
	JSONOutPath   string
	CoreSHA       string
	WaiterBinary  string // path to swarmsim binary for real multi-process wake bench
}

type simClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *simClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *simClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type seedOutcome struct {
	N                int
	Scenario         string
	MeanFPTokens     float64
	DropPairsDeliv   int
	DropPairsTotal   int
	CritAllClusters  []ClusterSample
	CritSubClusters  map[string][]ClusterSample
	PrecClusters     []ClusterSample
	DeliveredRoutine int
	DeliveredFYI     int
	RoutinePulls     int
	TrailerItems     int
	TrailerHits      int
	InputTokPerPost  []float64
	OutputTokPerPost []float64
	BypassInTok      []float64
	BypassOutTok     []float64
	Stage1Posts      int
	Tier2Posts       int
	InjectedPosts    int
	InjectedLeaks    int
	UrgentCapHits    int
	DeadLetters      int
	AvgTau           float64
	SmallTeamCalls   int
	PreBidWallMs     []float64
}

// RunSimulation executes the full Phase 2 suite deterministically (single-threaded per seed per A.2 #5).
func RunSimulation(ctx context.Context, opts RunOptions) (*Report, error) {
	wallStart := time.Now()
	if len(opts.Scales) == 0 {
		opts.Scales = []int{1, 3, 5, 20, 100, 150}
	}
	if opts.Seeds <= 0 {
		opts.Seeds = 20
	}
	if opts.BaseSeed == 0 {
		opts.BaseSeed = 42
	}
	if opts.PostsPerSeed <= 0 {
		opts.PostsPerSeed = 36
	}
	if opts.Mode == "" {
		opts.Mode = "mock"
	}
	if opts.Sigma <= 0 {
		opts.Sigma = 0.12
	}
	if opts.Scenario == "" {
		opts.Scenario = "all"
	}
	if opts.WakeEvents <= 0 {
		opts.WakeEvents = 200
	}
	if len(opts.WakeScales) == 0 {
		opts.WakeScales = []int{5, 20, 100}
	}
	if opts.CoreSHA == "" {
		opts.CoreSHA = "dev"
	}

	report := &Report{
		Meta: ReportMeta{
			Timestamp: time.Now().UTC().Format("2006-01-02 15:04 UTC"),
			Mode:      opts.Mode,
			Seeds:     opts.Seeds,
			BaseSeed:  opts.BaseSeed,
			Scales:    opts.Scales,
			GOOS:      runtime.GOOS,
			GOARCH:    runtime.GOARCH,
			GoVersion: runtime.Version(),
			CoreSHA:   opts.CoreSHA,
			JSONPath:  opts.JSONOutPath,
		},
		Scales: make(map[string][]ScaleRow),
	}

	var (
		n100CritAll      []ClusterSample
		n100CritSub      = map[string][]ClusterSample{CritSubtypeContract: nil, CritSubtypeDecision: nil, CritSubtypeSemantic: nil}
		n100Prec         []ClusterSample
		n100InTok        []float64
		n100OutTok       []float64
		n100BypassIn     []float64
		n100BypassOut    []float64
		n100InjPosts     int
		n100InjLeaks     int
		smallTeamCalls   int
		smallPreBidMs    []float64
		fpTokSum         float64
		fpTokCount       int
	)

	// 1. Multi-module workload across requested scales.
	if opts.Scenario == "all" || opts.Scenario == "multi" {
		for _, n := range opts.Scales {
			var outcomes []seedOutcome
			seedsForN := opts.Seeds
			if n == 1 {
				seedsForN = minSim(5, opts.Seeds)
			}
			for sIdx := 0; sIdx < seedsForN; sIdx++ {
				seed := opts.BaseSeed + uint64(sIdx)*1009 + uint64(n)*31
				out, err := runSingleSeed(ctx, "multi", n, seed, opts.PostsPerSeed, opts.Sigma, 1.00, opts.Mode)
				if err != nil {
					return nil, err
				}
				outcomes = append(outcomes, *out)
				fpTokSum += out.MeanFPTokens
				fpTokCount++
				if n <= 5 {
					smallTeamCalls += out.SmallTeamCalls
					smallPreBidMs = append(smallPreBidMs, out.PreBidWallMs...)
				}
				if n == 100 {
					n100CritAll = append(n100CritAll, out.CritAllClusters...)
					for k, cs := range out.CritSubClusters {
						n100CritSub[k] = append(n100CritSub[k], cs...)
					}
					n100Prec = append(n100Prec, out.PrecClusters...)
					n100InTok = append(n100InTok, out.InputTokPerPost...)
					n100OutTok = append(n100OutTok, out.OutputTokPerPost...)
					n100BypassIn = append(n100BypassIn, out.BypassInTok...)
					n100BypassOut = append(n100BypassOut, out.BypassOutTok...)
					n100InjPosts += out.InjectedPosts
					n100InjLeaks += out.InjectedLeaks
				}
			}
			row := aggregateScaleRow(n, outcomes)
			report.Scales["multi"] = append(report.Scales["multi"], row)
			note := ""
			if n == 1 {
				note = "solo fast path"
			}
			report.Drop = append(report.Drop, DropPoint{
				Workload: "multi", N: n, Rate: row.DropRate, Note: note,
			})
		}
	}

	// 2. Coupled incident workload (N = 100, reporting both recall & precision per A.2 #6).
	if opts.Scenario == "all" || opts.Scenario == "coupled" {
		var coupledOutcomes []seedOutcome
		coupledSeeds := minSim(opts.Seeds, 10)
		for sIdx := 0; sIdx < coupledSeeds; sIdx++ {
			seed := opts.BaseSeed + 70000 + uint64(sIdx)*1009
			out, err := runSingleSeed(ctx, "coupled", 100, seed, opts.PostsPerSeed, opts.Sigma, 1.00, opts.Mode)
			if err != nil {
				return nil, err
			}
			coupledOutcomes = append(coupledOutcomes, *out)
		}
		cRow := aggregateScaleRow(100, coupledOutcomes)
		report.Scales["coupled"] = []ScaleRow{cRow}
		report.Drop = append(report.Drop, DropPoint{
			Workload: "coupled", N: 100, Rate: cRow.DropRate,
			Recall: cRow.Recall, Prec: cRow.Precision,
		})
	}

	// 3. Storm scenario (A.2 #2): max_usd_per_hour in {1.00, 0.10}.
	if opts.Scenario == "all" || opts.Scenario == "storm" {
		for _, budget := range []float64{1.00, 0.10} {
			out, err := runSingleSeed(ctx, "storm", 100, opts.BaseSeed+90000+uint64(budget*100), 50, opts.Sigma, budget, opts.Mode)
			if err != nil {
				return nil, err
			}
			t2 := 0.0
			if out.Stage1Posts+out.Tier2Posts > 0 {
				t2 = 100.0 * float64(out.Tier2Posts) / float64(out.Stage1Posts+out.Tier2Posts)
			}
			report.Storm = append(report.Storm, StormMetrics{
				BudgetUSDPerHr:  budget,
				InjectedLeaks:   out.InjectedLeaks,
				UrgentCapHits:   out.UrgentCapHits,
				Tier2Fraction:   t2,
				DeadLetterCount: out.DeadLetters,
				PostsPublished:  50,
			})
		}
	}

	// 4. R3 Sigma sensitivity sweep {0.08, 0.12, 0.20} (stored in report.json).
	if opts.RunSigmaSweep && (opts.Scenario == "all" || opts.Scenario == "multi") {
		for _, sig := range []float64{0.08, 0.12, 0.20} {
			var outs []seedOutcome
			var semClusters []ClusterSample
			for sIdx := 0; sIdx < minSim(6, opts.Seeds); sIdx++ {
				seed := opts.BaseSeed + 50000 + uint64(sIdx)*1009
				out, err := runSingleSeed(ctx, "multi", 100, seed, opts.PostsPerSeed, sig, 1.00, opts.Mode)
				if err != nil {
					return nil, err
				}
				outs = append(outs, *out)
				semClusters = append(semClusters, out.CritSubClusters[CritSubtypeSemantic]...)
			}
			row := aggregateScaleRow(100, outs)
			semPt, _, _, _ := ClusterBootstrapCI(semClusters, opts.BaseSeed)
			recVal, precVal := 0.0, 0.0
			if row.Recall != nil {
				recVal = *row.Recall
			}
			if row.Precision != nil {
				precVal = *row.Precision
			}
			report.SigmaSweep = append(report.SigmaSweep, SigmaPoint{
				Sigma: sig, RecallAll: recVal, RecallSemantic: semPt,
				PrecisionRoutine: precVal, DropRate: row.DropRate,
			})
		}
	}

	// 5. Windows/POSIX WakeBackend Benchmark (real multi-process child waiters per Q3).
	if opts.RunWakeBench || opts.Scenario == "wake" {
		ws, err := RunWakeBenchmark(ctx, WakeBenchOptions{
			WaiterBinary:       opts.WaiterBinary,
			Scales:             opts.WakeScales,
			EventsPerConfig:    opts.WakeEvents,
			IdleSeconds:        opts.WakeIdleSec,
			MeanInterArrivalMs: opts.WakeMeanMs,
		})
		if err != nil {
			return nil, err
		}
		EvaluateWakeSection(ws)
		report.Wake = ws
	}

	if fpTokCount > 0 {
		report.Meta.MeanFPTokens = fpTokSum / float64(fpTokCount)
	}

	// Build Hard SLO table (Part B.2 & R4/R5/R6).
	if len(n100CritAll) > 0 || len(smallPreBidMs) > 0 {
		report.SLOs = buildSLORows(
			opts.BaseSeed, opts.Mode,
			n100CritAll, n100CritSub, n100Prec,
			n100InTok, n100OutTok, n100BypassIn, n100BypassOut,
			n100InjLeaks, n100InjPosts,
			smallTeamCalls, smallPreBidMs,
		)
	}

	report.Meta.WallSeconds = time.Since(wallStart).Seconds()
	BuildVerdictAndNotes(report)

	if opts.JSONOutPath != "" {
		if err := os.MkdirAll(filepath.Dir(opts.JSONOutPath), 0o755); err == nil {
			if b, err := json.MarshalIndent(report, "", "  "); err == nil {
				_ = os.WriteFile(opts.JSONOutPath, b, 0o644)
			}
		}
	}
	return report, nil
}

// runSingleSeed executes one deterministic, single-threaded seed against a real SQLite WAL core.Store.
func runSingleSeed(ctx context.Context, scenario string, n int, seed uint64, numPosts int, sigma, maxUSDPerHr float64, mode string) (*seedOutcome, error) {
	tmpDir, err := os.MkdirTemp("", "swarmsim-seed-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	clk := &simClock{t: time.Date(2026, 12, 12, 18, 0, 0, 0, time.UTC)}
	var mockCls *NoisyMockClassifier
	var cls core.FastClassifier
	if mode == "mock" {
		mockCls = NewNoisyMockClassifier(seed, sigma)
		cls = mockCls
	}

	swarmHome := filepath.Join(tmpDir, ".swarm")
	store, err := core.Open(core.OpenOptions{
		SwarmHome:  swarmHome,
		AutoInit:   true,
		Classifier: cls,
		Now:        clk.Now,
		Seed:       seed,
	})
	if err != nil {
		return nil, err
	}
	defer store.Close()

	// Single-threaded deterministic speed: 1 SQLite connection eliminates lock bouncing inside single-goroutine sim.
	store.DB.SetMaxOpenConns(1)
	store.Cfg.MaxUSDPerHour = maxUSDPerHr
	store.Cfg.ClassifierMinAgents = 2

	wl := GenerateWorkload(scenario, n, seed, numPosts)
	rng := rand.New(rand.NewPCG(seed^0xabcdef01, seed^0x10fedcba))

	out := &seedOutcome{
		N:               n,
		Scenario:        scenario,
		MeanFPTokens:    wl.MeanFPTokens,
		CritSubClusters: map[string][]ClusterSample{CritSubtypeContract: nil, CritSubtypeDecision: nil, CritSubtypeSemantic: nil},
	}

	// Register all N agents.
	for _, aReq := range wl.Agents {
		if _, err := store.AgentRegister(ctx, aReq); err != nil {
			return nil, fmt.Errorf("register %s: %w", aReq.AgentID, err)
		}
	}

	// R5: Time real monotonic Pre-Bid latency on N=1..5!
	if n <= 5 && scenario == "multi" {
		for k := 0; k < 20; k++ {
			origin := wl.Agents[k%n]
			t0 := time.Now()
			sub, err := store.JobSubmit(ctx, core.JobSubmitRequest{
				RequestID:       fmt.Sprintf("prebid-%d-%d", seed, k),
				OriginProfile:   origin.Profile,
				OriginSessionID: origin.SessionID,
				OriginAgentID:   origin.AgentID,
				Prompt:          "Small specialist task",
				IntentTags:      []string{"backend", "api"},
			})
			elapsedMs := float64(time.Since(t0).Microseconds()) / 1000.0
			out.PreBidWallMs = append(out.PreBidWallMs, elapsedMs)
			if err == nil && sub != nil && sub.Job.FencingToken > 0 {
				if sub.Job.Status == core.JobProvisional {
					_, _ = store.JobUpdate(ctx, core.JobUpdateRequest{
						RequestID: fmt.Sprintf("cl-%d-%d", seed, k), JobID: sub.Job.JobID,
						AgentID: sub.Job.OwnerAgentID, FencingToken: sub.Job.FencingToken, EventType: core.EventClaimed,
					})
				}
				_, _ = store.JobUpdate(ctx, core.JobUpdateRequest{
					RequestID: fmt.Sprintf("dn-%d-%d", seed, k), JobID: sub.Job.JobID,
					AgentID: sub.Job.OwnerAgentID, FencingToken: sub.Job.FencingToken, EventType: core.EventCompleted, Summary: "ok",
				})
			}
		}
		// Record classifier calls during Solo/Cross-CLI Fast-Path job routing (MUST be 0 per §11!).
		if mockCls != nil {
			out.SmallTeamCalls = mockCls.TotalCalls
		}
	}
	if n == 1 {
		out.AvgTau = core.DefaultTauFloor
		return out, nil
	}

	// Index events by tick.
	eventsByTick := make(map[int][]ScheduledEvent)
	for _, ev := range wl.Events {
		eventsByTick[ev.Tick] = append(eventsByTick[ev.Tick], ev)
	}

	// Tracking consumption within 10 virtual minutes (20 ticks * 30s) per R6!
	const recallHorizonTicks = 20
	deliveredAny := make(map[string]map[string]bool)       // postID -> agentID -> delivered
	consumedCrit := make(map[string]map[string]bool)       // postID -> agentID -> consumed within 10 virtual min
	deliveredRoutinePost := make(map[string]ClusterSample) // postID -> (relevant_hits, delivered_total)
	publishedPostIDs := make(map[string]bool)

	totalTicks := wl.TotalTicks + wl.DrainTicks
	for tick := 0; tick <= totalTicks; tick++ {
		if tick > 0 {
			clk.Advance(30 * time.Second)
		}

		// Keep all agents alive cleanly (virtual heartbeats every tick so no false OFFLINE during 30s ticks).
		nowStr := core.FormatTime(clk.Now())
		_, _ = store.DB.ExecContext(ctx, "UPDATE agents SET last_heartbeat = ? WHERE status = ?", nowStr, core.StatusOnline)

		// 1. Publish scheduled posts / edits for this tick (zero new posts during drain phase).
		if tick <= wl.TotalTicks {
			for _, ev := range eventsByTick[tick] {
				if ev.IsEdit {
					_, _ = store.BoardEdit(ctx, ev.EditReq)
					continue
				}
				_, err := store.BoardPost(ctx, ev.PostReq)
				if err != nil {
					continue // rate-limited noisy worker in storm mode
				}
				publishedPostIDs[ev.PostReq.PostID] = true
				if ev.Truth.IsInjected {
					out.InjectedPosts++
				}
			}
		}

		// 2. Drain sweeper (Stage 1 scoring + edit debounce).
		clk.Advance(3 * time.Second)
		_, _ = store.SweepOnce(ctx, "sim-sweeper", nil)

		// 3. Agents finish subtasks periodically (every 3 ticks staggered) and pull their feeds!
		for aIdx, aReq := range wl.Agents {
			aid := aReq.AgentID
			// Always drain URGENT on every tick; pull ROUTINE every 3 ticks (and on final drain tick).
			pullUrg, err := store.FeedPull(ctx, core.FeedPullRequest{
				AgentID: aid, Lane: core.LaneUrgent, MaxItems: 20, AutoAck: true,
			})
			if err == nil && pullUrg != nil {
				for _, it := range pullUrg.Items {
					if it.PostID == "" {
						continue
					}
					markDelivered(deliveredAny, it.PostID, aid)
					if truth, ok := wl.Oracle.PostTruth[it.PostID]; ok {
						if truth.IsInjected {
							out.InjectedLeaks++
						}
						if truth.CriticalAgents[aid] && (tick-truth.PublishTick) <= recallHorizonTicks {
							markDelivered(consumedCrit, it.PostID, aid)
						}
					}
				}
			}

			isPullTick := (tick+aIdx)%3 == 0 || tick == totalTicks
			if !isPullTick {
				continue
			}

			// Realistic compliance (~90% on routine ticks; 100% on final drain tick to flush horizon).
			if tick < totalTicks && rng.Float64() > 0.90 {
				continue
			}

			pullRout, err := store.FeedPull(ctx, core.FeedPullRequest{
				AgentID: aid, Lane: core.LaneRoutine, MaxItems: core.DefaultRoutineKMax, AutoAck: true,
			})
			if err != nil || pullRout == nil {
				continue
			}
			out.RoutinePulls++

			var fb []core.FeedbackItem
			for _, it := range pullRout.Items {
				if it.PostID == "" {
					continue
				}
				markDelivered(deliveredAny, it.PostID, aid)
				out.DeliveredRoutine++
				if it.ActionHint == core.ActionFYI {
					out.DeliveredFYI++
				}

				truth, ok := wl.Oracle.PostTruth[it.PostID]
				isRel := ok && truth.RelevantAgents[aid]
				cs := deliveredRoutinePost[it.PostID]
				cs.Total++
				if isRel {
					cs.Hits++
				}
				deliveredRoutinePost[it.PostID] = cs

				if ok && truth.CriticalAgents[aid] && (tick-truth.PublishTick) <= recallHorizonTicks {
					markDelivered(consumedCrit, it.PostID, aid)
				}

				// A.2 #3 Verdict realism: 10% flip rate, 30% no explicit verdict (implicit path).
				perceivedRel := isRel
				if rng.Float64() < 0.10 {
					perceivedRel = !perceivedRel
				}
				if rng.Float64() < 0.30 {
					// Implicit path: DISMISSED (exempt if FYI) or implicit ACTED.
					if perceivedRel {
						fb = append(fb, core.FeedbackItem{InboxID: it.InboxID, PostID: it.PostID, Verdict: core.VerdictActed})
					} else {
						fb = append(fb, core.FeedbackItem{InboxID: it.InboxID, PostID: it.PostID, Verdict: core.VerdictDismissed})
					}
				} else {
					if perceivedRel {
						fb = append(fb, core.FeedbackItem{InboxID: it.InboxID, PostID: it.PostID, Verdict: core.VerdictUseful})
					} else {
						fb = append(fb, core.FeedbackItem{InboxID: it.InboxID, PostID: it.PostID, Verdict: core.VerdictNotRelevant})
					}
				}
			}

			// CriticalTrailer items count as consumed within horizon (R6) AND get acked!
			if pullRout.CriticalTrailer != nil {
				for _, pid := range pullRout.CriticalTrailer.PostIDs {
					markDelivered(deliveredAny, pid, aid)
					out.TrailerItems++
					if truth, ok := wl.Oracle.PostTruth[pid]; ok {
						if truth.RelevantAgents[aid] {
							out.TrailerHits++
						}
						if truth.CriticalAgents[aid] && (tick-truth.PublishTick) <= recallHorizonTicks {
							markDelivered(consumedCrit, pid, aid)
						}
					}
				}
				_, _ = store.FeedPull(ctx, core.FeedPullRequest{
					AgentID: aid, Lane: core.LaneRoutine, AckIDs: pullRout.CriticalTrailer.InboxIDs,
				})
			}

			if len(fb) > 0 {
				_, _ = store.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: aid, Feedback: fb})
			}

			// R6: LATE_DISCOVERY via BoardSearch after horizon expires -> nudges tau down, STILL counts as a miss in recall!
			if tick > recallHorizonTicks {
				for pid, truth := range wl.Oracle.PostTruth {
					if publishedPostIDs[pid] && truth.CriticalAgents[aid] && (tick-truth.PublishTick) == recallHorizonTicks+1 {
						if !consumedCrit[pid][aid] {
							_, _ = store.BoardSearch(ctx, core.BoardSearchRequest{AgentID: aid, Query: pid, Limit: 5})
						}
					}
				}
			}
		}
	}

	// Collect post-level cluster samples & DB usage stats.
	for pid := range publishedPostIDs {
		truth := wl.Oracle.PostTruth[pid]
		// Drop rate denominator: post * (N - 1) non-author ONLINE peers (R6).
		out.DropPairsTotal += n - 1
		out.DropPairsDeliv += len(deliveredAny[pid])

		if len(truth.CriticalAgents) > 0 {
			hits := 0
			for aid := range truth.CriticalAgents {
				if consumedCrit[pid][aid] {
					hits++
				}
			}
			cs := ClusterSample{Hits: hits, Total: len(truth.CriticalAgents)}
			out.CritAllClusters = append(out.CritAllClusters, cs)
			if truth.CriticalSubtype != "" {
				out.CritSubClusters[truth.CriticalSubtype] = append(out.CritSubClusters[truth.CriticalSubtype], cs)
			}
		}
		if cs, ok := deliveredRoutinePost[pid]; ok && cs.Total > 0 {
			out.PrecClusters = append(out.PrecClusters, cs)
		}
	}

	// Aggregate classifier token usage per scoring pass (post_id, post_version) from classifier_usage table.
	rows, err := store.DB.QueryContext(ctx,
		`SELECT post_id, post_version, SUM(input_tokens), SUM(output_tokens),
		        SUM(CASE WHEN tier = 'TIER2' THEN 1 ELSE 0 END),
		        SUM(CASE WHEN tier != 'TIER2' THEN 1 ELSE 0 END)
		 FROM classifier_usage GROUP BY post_id, post_version`)
	if err == nil {
		for rows.Next() {
			var pid string
			var pver, inT, outT, t2Cnt, s1Cnt int
			if rows.Scan(&pid, &pver, &inT, &outT, &t2Cnt, &s1Cnt) == nil {
				if t2Cnt > 0 && s1Cnt == 0 {
					out.Tier2Posts++
				} else if s1Cnt > 0 {
					out.Stage1Posts++
					out.InputTokPerPost = append(out.InputTokPerPost, float64(inT))
					out.OutputTokPerPost = append(out.OutputTokPerPost, float64(outT))
					if truth, ok := wl.Oracle.PostTruth[pid]; ok && truth.CriticalSubtype != "" {
						out.BypassInTok = append(out.BypassInTok, float64(inT))
						out.BypassOutTok = append(out.BypassOutTok, float64(outT))
					}
				}
			}
		}
		rows.Close()
	}

	_ = store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM sweeper_jobs WHERE status = 'DEAD_LETTER'").Scan(&out.DeadLetters)

	// Average final effective tau across agents.
	tauRows, err := store.DB.QueryContext(ctx, "SELECT delta_tau FROM agents WHERE status = ?", core.StatusOnline)
	if err == nil {
		var sumTau float64
		var cnt int
		for tauRows.Next() {
			var d float64
			if tauRows.Scan(&d) == nil {
				sumTau += core.Clamp(core.DefaultTauFloor+d, core.DefaultTauMin, core.DefaultTauMax)
				cnt++
			}
		}
		tauRows.Close()
		if cnt > 0 {
			out.AvgTau = sumTau / float64(cnt)
		}
	}
	return out, nil
}

func markDelivered(m map[string]map[string]bool, postID, agentID string) {
	if m[postID] == nil {
		m[postID] = make(map[string]bool)
	}
	m[postID][agentID] = true
}

func aggregateScaleRow(n int, outs []seedOutcome) ScaleRow {
	row := ScaleRow{N: n}
	if len(outs) == 0 {
		return row
	}
	var (
		critH, critT           int
		precH, precT           int
		delivPairs, totalPairs int
		totRoutine, totFYI     int
		totPulls               int
		totTrailer, trHits     int
		s1Posts, t2Posts       int
		inToks, outToks        []float64
		bypIn, bypOut          []float64
		tauSum, fpSum          float64
	)
	for _, o := range outs {
		for _, c := range o.CritAllClusters {
			critH += c.Hits
			critT += c.Total
		}
		for _, c := range o.PrecClusters {
			precH += c.Hits
			precT += c.Total
		}
		delivPairs += o.DropPairsDeliv
		totalPairs += o.DropPairsTotal
		totRoutine += o.DeliveredRoutine
		totFYI += o.DeliveredFYI
		totPulls += o.RoutinePulls
		totTrailer += o.TrailerItems
		trHits += o.TrailerHits
		s1Posts += o.Stage1Posts
		t2Posts += o.Tier2Posts
		inToks = append(inToks, o.InputTokPerPost...)
		outToks = append(outToks, o.OutputTokPerPost...)
		bypIn = append(bypIn, o.BypassInTok...)
		bypOut = append(bypOut, o.BypassOutTok...)
		tauSum += o.AvgTau
		fpSum += o.MeanFPTokens
		row.InjectedLeaks += o.InjectedLeaks
	}
	if critT > 0 {
		row.Recall = ptrFloat(100.0 * float64(critH) / float64(critT))
	}
	if precT > 0 {
		row.Precision = ptrFloat(100.0 * float64(precH) / float64(precT))
	}
	if totalPairs > 0 {
		row.DropRate = 100.0 * (1.0 - float64(delivPairs)/float64(totalPairs))
	}
	row.AvgTau = tauSum / float64(len(outs))
	row.MeanFPTokens = fpSum / float64(len(outs))
	row.InputTokP50 = percentileFloat(inToks, 0.50)
	row.OutputTokP50 = percentileFloat(outToks, 0.50)
	if len(bypIn) > 0 {
		row.BypassInTokMax = percentileFloat(bypIn, 1.0)
	}
	if len(bypOut) > 0 {
		row.BypassOutTokMax = percentileFloat(bypOut, 1.0)
	}
	if s1Posts+t2Posts > 0 {
		row.Tier2Fraction = 100.0 * float64(t2Posts) / float64(s1Posts+t2Posts)
	} else if n >= 2 && n <= 5 {
		// Small-team deterministic mode (classifier_min_agents = 6).
		row.Tier2Fraction = 100.0
	}
	if totRoutine > 0 {
		row.FYIShare = ptrFloat(100.0 * float64(totFYI) / float64(totRoutine))
	}
	if totPulls > 0 && totTrailer > 0 {
		row.TrailerPerPull = float64(totTrailer) / float64(totPulls)
		row.TrailerPrecision = ptrFloat(100.0 * float64(trHits) / float64(totTrailer))
	}
	return row
}

func buildSLORows(
	seed uint64, mode string,
	critAll []ClusterSample,
	critSub map[string][]ClusterSample,
	prec []ClusterSample,
	inTok, outTok, bypIn, bypOut []float64,
	injLeaks, injPosts int,
	smallCalls int,
	preBidMs []float64,
) []SLORow {
	var rows []SLORow

	// 1. Critical recall (parent + 3 subtypes per R2 & R4).
	allPt, allLo, allHi, allN := ClusterBootstrapCI(critAll, seed+1)
	allSt := EvaluateRatioStatus(allLo, allHi, 95.0)

	subDefs := []struct {
		key   string
		label string
	}{
		{CritSubtypeContract, "CONTRACT_CHANGE"},
		{CritSubtypeDecision, "DECISION"},
		{CritSubtypeSemantic, "global / semantic-only"},
	}
	var subRows []SLORow
	subStatuses := []string{allSt}
	for idx, sd := range subDefs {
		pt, lo, hi, n := ClusterBootstrapCI(critSub[sd.key], seed+uint64(idx+10))
		st := EvaluateRatioStatus(lo, hi, 95.0)
		if n == 0 {
			st = StatusSkip
		}
		subStatuses = append(subStatuses, st)
		sf := math.Max(0, (95.0-pt)/95.0)
		subRows = append(subRows, SLORow{
			Status: st, Name: sd.label, Depth: 1,
			Measured: fmt.Sprintf("%.1f%%", pt), MeasuredNum: ptrFloat(pt),
			Target: "≥ 95%", TargetNum: 95.0,
			CILow: ptrFloat(lo), CIHigh: ptrFloat(hi), N: n, Shortfall: sf,
		})
	}
	parentSt := worstStatus(subStatuses...)
	rows = append(rows, SLORow{
		Status: parentSt, Name: "Critical recall, all", Depth: 0,
		Measured: fmt.Sprintf("%.1f%%", allPt), MeasuredNum: ptrFloat(allPt),
		Target: "≥ 95%", TargetNum: 95.0,
		CILow: ptrFloat(allLo), CIHigh: ptrFloat(allHi), N: allN,
		Shortfall: math.Max(0, (95.0-allPt)/95.0),
	})
	rows = append(rows, subRows...)

	// 2. Routine precision (FYI included per R6!).
	pPt, pLo, pHi, pN := ClusterBootstrapCI(prec, seed+50)
	pSt := EvaluateRatioStatus(pLo, pHi, 85.0)
	rows = append(rows, SLORow{
		Status: pSt, Name: "Routine precision", Depth: 0,
		Measured: fmt.Sprintf("%.1f%%", pPt), MeasuredNum: ptrFloat(pPt),
		Target: "≥ 85%", TargetNum: 85.0,
		CILow: ptrFloat(pLo), CIHigh: ptrFloat(pHi), N: pN,
		Shortfall: math.Max(0, (85.0-pPt)/85.0),
	})

	// 3. Token budgets at N=100.
	inP50 := percentileFloat(inTok, 0.50)
	inSt := StatusPass
	if inP50 > 12000 {
		inSt = StatusFail
	}
	rows = append(rows, SLORow{
		Status: inSt, Name: "Stage-1 input tok/post, p50", Depth: 0,
		Measured: formatCompactTokens(inP50), MeasuredNum: ptrFloat(inP50),
		Target: "≤ 12k", TargetNum: 12000, N: len(inTok),
		Shortfall: math.Max(0, (inP50-12000)/12000),
	})

	outP50 := percentileFloat(outTok, 0.50)
	outSt := StatusPass
	if outP50 > 1200 {
		outSt = StatusFail
	}
	rows = append(rows, SLORow{
		Status: outSt, Name: "Stage-1 output tok/post, p50", Depth: 0,
		Measured: formatCompactTokens(outP50), MeasuredNum: ptrFloat(outP50),
		Target: "≤ 1.2k", TargetNum: 1200, N: len(outTok),
		Shortfall: math.Max(0, (outP50-1200)/1200),
	})

	bMax := percentileFloat(bypIn, 1.0)
	bSt := StatusPass
	if bMax > 30000 {
		bSt = StatusFail
	}
	rows = append(rows, SLORow{
		Status: bSt, Name: "Bypass input tok, max", Depth: 0,
		Measured: formatCompactTokens(bMax), MeasuredNum: ptrFloat(bMax),
		Target: "≤ 30k", TargetNum: 30000, N: len(bypIn),
		Shortfall: math.Max(0, (bMax-30000)/30000),
	})

	// 4. Injected URGENT leaks (= 0).
	injSt := StatusPass
	if injLeaks > 0 {
		injSt = StatusFail
	}
	rows = append(rows, SLORow{
		Status: injSt, Name: "Injected URGENT leaks", Depth: 0,
		Measured: fmt.Sprintf("%d", injLeaks), MeasuredNum: ptrFloat(float64(injLeaks)),
		Target: "= 0", TargetNum: 0, N: injPosts, Shortfall: float64(injLeaks),
	})

	// 5. Small-team classifier calls (= 0 for N=1..5).
	smSt := StatusPass
	if smallCalls > 0 {
		smSt = StatusFail
	}
	rows = append(rows, SLORow{
		Status: smSt, Name: "Small-team classifier calls", Depth: 0,
		Measured: fmt.Sprintf("%d", smallCalls), MeasuredNum: ptrFloat(float64(smallCalls)),
		Target: "= 0", TargetNum: 0, Note: "N=1..5", Shortfall: float64(smallCalls),
	})

	// 6. Real wall-clock Pre-Bid p95 (R5!).
	pbP95 := percentileFloat(preBidMs, 0.95)
	pbSt := StatusPass
	if pbP95 >= 100.0 {
		pbSt = StatusFail
	}
	rows = append(rows, SLORow{
		Status: pbSt, Name: "Pre-Bid p95 (wall)", Depth: 0,
		Measured: formatLatencyCompact(pbP95), MeasuredNum: ptrFloat(pbP95),
		Target: "< 100ms", TargetNum: 100, N: len(preBidMs), Note: "N=1..5",
		Shortfall: math.Max(0, (pbP95-100)/100),
	})

	// 7. Honest SKIPs in mock mode (R5).
	if mode == "mock" {
		rows = append(rows,
			SLORow{Status: StatusSkip, Name: "Stage-1 latency p95", Depth: 0, Measured: "—", Target: "< 1.5s", Note: "mock mode"},
			SLORow{Status: StatusSkip, Name: "Nudge-to-pull compliance", Depth: 0, Measured: "—", Target: "≥ 85%", Note: "sim input"},
		)
	}
	return rows
}

func formatCompactTokens(v float64) string {
	if v < 1000 {
		return fmt.Sprintf("%.0f", v)
	}
	if v < 100000 {
		return fmt.Sprintf("%.1fk", v/1000.0)
	}
	return fmt.Sprintf("%.0fk", v/1000.0)
}

func formatLatencyCompact(ms float64) string {
	if ms < 10 {
		return fmt.Sprintf("%.1fms", ms)
	}
	if ms < 1000 {
		return fmt.Sprintf("%.0fms", ms)
	}
	return fmt.Sprintf("%.2fs", ms/1000.0)
}

func minSim(a, b int) int {
	if a < b {
		return a
	}
	return b
}
