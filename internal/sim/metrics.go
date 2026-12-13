package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
)

const (
	StatusPass    = "PASS"
	StatusFail    = "FAIL"
	StatusInconcl = "INCONCL"
	StatusSkip    = "SKIP"
	StatusError   = "ERROR"

	WakeRecKeepPoll = "keep sqlite_poll"
	WakeRecDoorbell = "switch to doorbell"
	WakeRecNoData   = "no wake data"
)

type ReportMeta struct {
	Timestamp     string  `json:"timestamp"`
	Mode          string  `json:"mode"`
	Seeds         int     `json:"seeds"`
	BaseSeed      uint64  `json:"base_seed"`
	Scales        []int   `json:"scales"`
	GOOS          string  `json:"goos"`
	GOARCH        string  `json:"goarch"`
	GoVersion     string  `json:"go_version"`
	CoreSHA       string  `json:"core_sha"`
	WallSeconds   float64 `json:"wall_seconds"`
	JSONPath      string  `json:"json_path"`
	MeanFPTokens  float64 `json:"mean_fingerprint_tokens"`
}

type VerdictDetail struct {
	Status   string  `json:"status"` // FAIL | INCONCL
	Text     string  `json:"text"`
	Pointer  string  `json:"pointer"` // "see HARD SLOs" | "run more seeds"
	Shortfall float64 `json:"-"`
}

type VerdictBlock struct {
	Badge         string          `json:"badge"` // PASS | FAIL | INCONCL | ERROR
	Failed        int             `json:"failed"`
	Inconclusive  int             `json:"inconclusive"`
	Passed        int             `json:"passed"`
	WakeRec       string          `json:"wake_rec"`
	Details       []VerdictDetail `json:"details,omitempty"`
	OverflowCount int             `json:"overflow_count,omitempty"`
}

type SLORow struct {
	Status       string   `json:"status"`
	Name         string   `json:"name"`
	Depth        int      `json:"depth"` // 0 = top-level, 1 = subtype
	Measured     string   `json:"measured"`
	MeasuredNum  *float64 `json:"measured_num,omitempty"`
	Target       string   `json:"target"`
	TargetNum    float64  `json:"target_num,omitempty"`
	CILow        *float64 `json:"ci_low,omitempty"`
	CIHigh       *float64 `json:"ci_high,omitempty"`
	N            int      `json:"n,omitempty"`
	Note         string   `json:"note,omitempty"`
	Shortfall    float64  `json:"-"`
}

type DropPoint struct {
	Workload string   `json:"workload"` // multi | coupled
	N        int      `json:"n"`
	Rate     float64  `json:"rate"` // percentage 0..100
	Note     string   `json:"note,omitempty"`
	Recall   *float64 `json:"recall,omitempty"`
	Prec     *float64 `json:"prec,omitempty"`
}

type ScaleRow struct {
	N               int      `json:"n"`
	Recall          *float64 `json:"recall,omitempty"` // percentage 0..100
	Precision       *float64 `json:"precision,omitempty"`
	DropRate        float64  `json:"drop_rate"`
	AvgTau          float64  `json:"avg_tau"`
	InputTokP50     float64  `json:"input_tok_p50"`
	OutputTokP50    float64  `json:"output_tok_p50"`
	BypassInTokMax  float64  `json:"bypass_in_tok_max"`
	BypassOutTokMax float64  `json:"bypass_out_tok_max"`
	Tier2Fraction   float64  `json:"tier2_fraction"` // percentage 0..100
	FYIShare         *float64 `json:"fyi_share,omitempty"`
	TrailerPerPull   float64  `json:"trailer_per_pull,omitempty"`
	TrailerPrecision *float64 `json:"trailer_precision,omitempty"`
	InjectedLeaks    int      `json:"injected_leaks"`
	MeanFPTokens    float64  `json:"mean_fp_tokens"`
}

type WakeRow struct {
	Backend        string   `json:"backend"` // sqlite_poll | doorbell
	IntervalMs     int      `json:"interval_ms"`
	N              int      `json:"n"`
	P50Ms          int      `json:"p50_ms"`
	P95Ms          int      `json:"p95_ms"`
	IdleReadsPerS  float64  `json:"idle_reads_per_s"`
	CPUSecPerMin   float64  `json:"cpu_sec_per_min"`
	IdleDurationS  float64  `json:"idle_duration_s,omitempty"`
	EventReadsPerS float64  `json:"event_reads_per_s,omitempty"`
	FallbackPct    *float64 `json:"fallback_pct,omitempty"`
	WriteTxP95Ms   float64  `json:"write_tx_p95_ms"`
	WriteTxP99Ms   float64  `json:"write_tx_p99_ms"`
	FanOutMsP50    float64  `json:"fanout_ms_p50,omitempty"`
	FanOutMsP95    float64  `json:"fanout_ms_p95,omitempty"`
	SQLiteBusy     int      `json:"sqlite_busy"`
	EventsCount    int      `json:"events_count"`
	Topology       string   `json:"topology"` // child_process | in_process_control
	BestP50        bool     `json:"best_p50"`
	BestP95        bool     `json:"best_p95"`
	BestIdle       bool     `json:"best_idle"`
	BestCPU        bool     `json:"best_cpu"`
}

type WakeSection struct {
	Topology        string    `json:"topology"`
	EventsPerConfig int       `json:"events_per_config"`
	Rows            []WakeRow `json:"rows"`
	ControlRows     []WakeRow `json:"control_rows,omitempty"`
	Footnote        string    `json:"footnote,omitempty"`
	RecLine1        string    `json:"rec_line_1,omitempty"`
	RecLine2        string    `json:"rec_line_2,omitempty"`
	Recommendation  string    `json:"recommendation"`
}

type SigmaPoint struct {
	Sigma            float64 `json:"sigma"`
	RecallAll        float64 `json:"recall_all"`
	RecallSemantic   float64 `json:"recall_semantic"`
	PrecisionRoutine float64 `json:"precision_routine"`
	DropRate         float64 `json:"drop_rate"`
}

type StormMetrics struct {
	BudgetUSDPerHr  float64 `json:"budget_usd_per_hr"`
	InjectedLeaks   int     `json:"injected_leaks"`
	UrgentCapHits   int     `json:"urgent_cap_hits"`
	Tier2Fraction   float64 `json:"tier2_fraction"`
	DeadLetterCount int     `json:"dead_letter_count"`
	PostsPublished  int     `json:"posts_published"`
}

type Note struct {
	Level string `json:"level"` // "!" | "i"
	Text  string `json:"text"`
}

// Report is the single JSON source of truth rendered purely by report.go (Part B.6).
type Report struct {
	Meta       ReportMeta            `json:"meta"`
	Error      string                `json:"error,omitempty"`
	Verdict    VerdictBlock          `json:"verdict"`
	SLOs       []SLORow              `json:"slos"`
	Drop       []DropPoint           `json:"drop"`
	Scales     map[string][]ScaleRow `json:"scales"` // "multi", "coupled"
	Wake       *WakeSection          `json:"wake,omitempty"`
	Notes      []Note                `json:"notes,omitempty"`
	SigmaSweep []SigmaPoint          `json:"sigma_sweep,omitempty"`
	Storm      []StormMetrics        `json:"storm,omitempty"`
}

// ClusterSample holds numerator/denominator counts for one post cluster (R4).
type ClusterSample struct {
	Hits  int
	Total int
}

// ClusterBootstrapCI performs deterministic 1,000-resample cluster bootstrap over post clusters (R4).
// Returns (pointPct, ciLowPct, ciHighPct, nClusters).
func ClusterBootstrapCI(clusters []ClusterSample, seed uint64) (point, lo, hi float64, n int) {
	var valid []ClusterSample
	var totHits, totDen int
	for _, c := range clusters {
		if c.Total > 0 {
			valid = append(valid, c)
			totHits += c.Hits
			totDen += c.Total
		}
	}
	n = len(valid)
	if n == 0 || totDen == 0 {
		return 0, 0, 0, 0
	}
	point = 100.0 * float64(totHits) / float64(totDen)
	if n == 1 {
		return point, point, point, 1
	}

	const B = 1000
	rng := rand.New(rand.NewPCG(seed^0x123456789abcdef, seed^0xfedcba987654321))
	samples := make([]float64, B)
	for b := 0; b < B; b++ {
		h, d := 0, 0
		for i := 0; i < n; i++ {
			pick := valid[rng.IntN(n)]
			h += pick.Hits
			d += pick.Total
		}
		if d > 0 {
			samples[b] = 100.0 * float64(h) / float64(d)
		}
	}
	sort.Float64s(samples)
	lo = samples[int(0.025*float64(B))]
	hi = samples[int(0.975*float64(B))]
	return point, lo, hi, n
}

func EvaluateRatioStatus(ciLow, ciHigh, targetPct float64) string {
	if ciLow >= targetPct {
		return StatusPass
	}
	if ciHigh < targetPct {
		return StatusFail
	}
	return StatusInconcl
}

func worstStatus(statuses ...string) string {
	rank := func(s string) int {
		switch s {
		case StatusFail:
			return 3
		case StatusInconcl:
			return 2
		case StatusPass:
			return 1
		default:
			return 0
		}
	}
	best := StatusPass
	for _, s := range statuses {
		if rank(s) > rank(best) {
			best = s
		}
	}
	return best
}

func percentileFloat(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	idx := int(math.Ceil(p*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func percentileInt(vals []int, p float64) int {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]int(nil), vals...)
	sort.Ints(cp)
	idx := int(math.Ceil(p*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

// EvaluateWakeSection fills best-in-group flags, write-tx footnote, and the wake recommendation (Part B.3).
func EvaluateWakeSection(ws *WakeSection) {
	if ws == nil || len(ws.Rows) == 0 {
		return
	}
	// Group row indices by N.
	byN := make(map[int][]int)
	var ns []int
	for i := range ws.Rows {
		n := ws.Rows[i].N
		if _, ok := byN[n]; !ok {
			ns = append(ns, n)
		}
		byN[n] = append(byN[n], i)
	}
	sort.Ints(ns)

	// Mark best value per column in each N group.
	for _, n := range ns {
		idxs := byN[n]
		minP50, minP95 := math.MaxInt, math.MaxInt
		minIdle, minCPU := math.MaxFloat64, math.MaxFloat64
		for _, i := range idxs {
			r := ws.Rows[i]
			if r.P50Ms < minP50 {
				minP50 = r.P50Ms
			}
			if r.P95Ms < minP95 {
				minP95 = r.P95Ms
			}
			if r.IdleReadsPerS < minIdle {
				minIdle = r.IdleReadsPerS
			}
			if r.CPUSecPerMin < minCPU {
				minCPU = r.CPUSecPerMin
			}
		}
		for _, i := range idxs {
			ws.Rows[i].BestP50 = ws.Rows[i].P50Ms == minP50
			ws.Rows[i].BestP95 = ws.Rows[i].P95Ms == minP95
			ws.Rows[i].BestIdle = ws.Rows[i].IdleReadsPerS == minIdle
			ws.Rows[i].BestCPU = ws.Rows[i].CPUSecPerMin == minCPU
		}
	}

	// Recommendation rule (Part B.3): at largest measured N, doorbell p95 <= 1.10 * poll p95 at equal interval
	// AND doorbell idle reads/s <= poll idle reads/s / 5.0.
	maxN := ns[len(ns)-1]
	matchesRule := func(n int) (ok bool, ratio float64, pollTx, doorTx float64) {
		var pollRow, doorRow *WakeRow
		for _, i := range byN[n] {
			r := &ws.Rows[i]
			if r.Backend == "doorbell" {
				doorRow = r
			}
		}
		if doorRow == nil {
			return false, 0, 0, 0
		}
		for _, i := range byN[n] {
			r := &ws.Rows[i]
			if r.Backend == "sqlite_poll" && r.IntervalMs == doorRow.IntervalMs {
				pollRow = r
				break
			}
		}
		if pollRow == nil {
			return false, 0, 0, 0
		}
		pollTx = pollRow.WriteTxP95Ms
		doorTx = doorRow.WriteTxP95Ms
		if doorRow.IdleReadsPerS > 0 {
			ratio = pollRow.IdleReadsPerS / doorRow.IdleReadsPerS
		} else if pollRow.IdleReadsPerS > 0 {
			ratio = 99.0
		}
		p95OK := float64(doorRow.P95Ms) <= 1.10*float64(pollRow.P95Ms)+1.0
		idleOK := ratio >= 5.0
		// B4: Require CPU not worse (within 10% of poll CPU s/min) before recommending switch!
		cpuOK := pollRow.CPUSecPerMin <= 0 || doorRow.CPUSecPerMin <= 1.10*pollRow.CPUSecPerMin+0.05
		return p95OK && idleOK && cpuOK, ratio, pollTx, doorTx
	}

	okMax, ratioMax, pollTx, doorTx := matchesRule(maxN)
	ws.Footnote = fmt.Sprintf("write-tx p95 at N=%d: poll %.1f ms · doorbell %.1f ms", maxN, pollTx, doorTx)
	if okMax {
		smallestN := maxN
		for _, n := range ns {
			if ok, _, _, _ := matchesRule(n); ok {
				smallestN = n
				break
			}
		}
		ws.Recommendation = WakeRecDoorbell
		ws.RecLine1 = fmt.Sprintf("doorbell matches poll latency at %.0f× fewer idle reads (N=%d).", ratioMax, maxN)
		ws.RecLine2 = fmt.Sprintf("Recommend per_agent_doorbell as the Windows default from N=%d up.", smallestN)
	} else {
		ws.Recommendation = WakeRecKeepPoll
		ws.RecLine1 = fmt.Sprintf("sqlite_poll stays within latency/idle bounds at N=%d (%.1f× read ratio).", maxN, ratioMax)
		ws.RecLine2 = "Keep sqlite_poll as default; revisit per_agent_doorbell at higher N."
	}
}

// BuildVerdictAndNotes computes VerdictBlock and capped Notes purely from Report data (Part B.3).
func BuildVerdictAndNotes(r *Report) {
	if r.Error != "" {
		r.Verdict = VerdictBlock{Badge: StatusError, WakeRec: WakeRecNoData}
		return
	}

	wakeRec := WakeRecNoData
	if r.Wake != nil && r.Wake.Recommendation != "" {
		wakeRec = r.Wake.Recommendation
	}

	// Count top-level SLOs only (SKIP not counted).
	var failed, inconcl, passed int
	var details []VerdictDetail
	for _, row := range r.SLOs {
		if row.Depth == 0 {
			switch row.Status {
			case StatusFail:
				failed++
			case StatusInconcl:
				inconcl++
			case StatusPass:
				passed++
			}
		}
		if row.Status == StatusFail || row.Status == StatusInconcl {
			// Skip redundant parent row when a subtype already carries the failure/inconclusive detail.
			if row.Depth == 0 && row.Name == "Critical recall, all" {
				hasSubIssue := false
				for _, sub := range r.SLOs {
					if sub.Depth == 1 && (sub.Status == StatusFail || sub.Status == StatusInconcl) {
						hasSubIssue = true
						break
					}
				}
				if hasSubIssue {
					continue
				}
			}
			ptr := "see HARD SLOs"
			txt := fmt.Sprintf("%s %s vs %s", row.Name, row.Measured, row.Target)
			if row.Status == StatusInconcl {
				ptr = "run more seeds"
				if row.CILow != nil && row.CIHigh != nil {
					txt = fmt.Sprintf("%s: CI %.1f–%.1f %%", row.Name, *row.CILow, *row.CIHigh)
				}
			}
			details = append(details, VerdictDetail{
				Status:    row.Status,
				Text:      txt,
				Pointer:   ptr,
				Shortfall: row.Shortfall,
			})
		}
	}

	// Sort worst first: FAIL before INCONCL, then largest relative shortfall first.
	sort.SliceStable(details, func(i, j int) bool {
		if details[i].Status != details[j].Status {
			return details[i].Status == StatusFail
		}
		return details[i].Shortfall > details[j].Shortfall
	})

	overflow := 0
	if len(details) > 3 {
		overflow = len(details) - 2
		details = details[:2]
	}

	badge := StatusPass
	if failed > 0 {
		badge = StatusFail
	} else if inconcl > 0 {
		badge = StatusInconcl
	}
	r.Verdict = VerdictBlock{
		Badge:         badge,
		Failed:        failed,
		Inconclusive:  inconcl,
		Passed:        passed,
		WakeRec:       wakeRec,
		Details:       details,
		OverflowCount: overflow,
	}

	// Build Notes (max 6 lines; drop 'i' before '!').
	var warns []Note
	var infos []Note
	if inconcl > 0 {
		warns = append(warns, Note{Level: "!", Text: fmt.Sprintf("inconclusive SLO(s): rerun with --seeds %d", maxSim(40, r.Meta.Seeds*2))})
	}
	if r.Meta.Seeds > 0 && r.Meta.Seeds < 20 {
		warns = append(warns, Note{Level: "!", Text: fmt.Sprintf("seeds=%d < 20 recommended minimum for 95%% CI power", r.Meta.Seeds)})
	}
	if r.Meta.MeanFPTokens > 0 && r.Meta.MeanFPTokens < 150 {
		warns = append(warns, Note{Level: "!", Text: fmt.Sprintf("mean fingerprint %.0f tok < 150 tok realism target", r.Meta.MeanFPTokens)})
	}
	if r.Wake != nil {
		maxFB := 0.0
		for _, wr := range r.Wake.Rows {
			if wr.FallbackPct != nil && *wr.FallbackPct > maxFB {
				maxFB = *wr.FallbackPct
			}
		}
		if maxFB > 0 {
			warns = append(warns, Note{Level: "!", Text: fmt.Sprintf("%.1f %% doorbell wakes came from 5 s fallback: check Notify sites", maxFB)})
		}
	}
	hasSkip := false
	for _, row := range r.SLOs {
		if row.Status == StatusSkip {
			hasSkip = true
			break
		}
	}
	if hasSkip {
		infos = append(infos, Note{Level: "i", Text: "Stage-1 latency and compliance are SKIP in mock mode; use --mode live"})
	}

	notes := append([]Note{}, warns...)
	for _, inf := range infos {
		if len(notes) >= 6 {
			break
		}
		notes = append(notes, inf)
	}
	if len(notes) > 6 {
		notes = notes[:6]
	}
	r.Notes = notes
}

func ptrFloat(v float64) *float64 { return &v }
