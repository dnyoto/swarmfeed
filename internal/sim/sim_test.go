package sim

import (
	"bytes"
	"context"
	"flag"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

var updateGolden = flag.Bool("update-golden", false, "regenerate golden files in internal/sim/testdata")

func fixtureReport() *Report {
	r := &Report{
		Meta: ReportMeta{
			Timestamp:    "2026-12-12 17:20 UTC",
			Mode:         "mock",
			Seeds:        20,
			BaseSeed:     42,
			Scales:       []int{1, 3, 5, 20, 100, 150},
			GOOS:         "windows",
			GOARCH:       "amd64",
			GoVersion:    "go1.27.4",
			CoreSHA:      "3f2a1c9",
			WallSeconds:  41.8,
			JSONPath:     "sim/out/report.json",
			MeanFPTokens: 214.0,
		},
		SLOs: []SLORow{
			{Status: StatusInconcl, Name: "Critical recall, all", Depth: 0, Measured: "97.6%", Target: "≥ 95%", CILow: ptrFloat(96.4), CIHigh: ptrFloat(98.5), N: 312},
			{Status: StatusPass, Name: "CONTRACT_CHANGE", Depth: 1, Measured: "99.0%", Target: "≥ 95%", CILow: ptrFloat(97.1), CIHigh: ptrFloat(99.8), N: 104},
			{Status: StatusPass, Name: "DECISION", Depth: 1, Measured: "98.1%", Target: "≥ 95%", CILow: ptrFloat(95.9), CIHigh: ptrFloat(99.4), N: 104},
			{Status: StatusInconcl, Name: "global / semantic-only", Depth: 1, Measured: "95.9%", Target: "≥ 95%", CILow: ptrFloat(93.8), CIHigh: ptrFloat(97.9), N: 104, Shortfall: 0.01},
			{Status: StatusFail, Name: "Routine precision", Depth: 0, Measured: "82.4%", Target: "≥ 85%", CILow: ptrFloat(80.1), CIHigh: ptrFloat(84.6), N: 1840, Shortfall: 0.03},
			{Status: StatusPass, Name: "Stage-1 input tok/post, p50", Depth: 0, Measured: "10.9k", Target: "≤ 12k", N: 100},
			{Status: StatusPass, Name: "Stage-1 output tok/post, p50", Depth: 0, Measured: "0.9k", Target: "≤ 1.2k", N: 100},
			{Status: StatusPass, Name: "Bypass input tok, max", Depth: 0, Measured: "26.2k", Target: "≤ 30k", N: 14},
			{Status: StatusPass, Name: "Injected URGENT leaks", Depth: 0, Measured: "0", Target: "= 0", N: 60},
			{Status: StatusPass, Name: "Small-team classifier calls", Depth: 0, Measured: "0", Target: "= 0", Note: "N=1..5"},
			{Status: StatusPass, Name: "Pre-Bid p95 (wall)", Depth: 0, Measured: "3.2ms", Target: "< 100ms", Note: "N=1..5", N: 400},
			{Status: StatusSkip, Name: "Stage-1 latency p95", Depth: 0, Measured: "—", Target: "< 1.5s", Note: "mock mode"},
			{Status: StatusSkip, Name: "Nudge-to-pull compliance", Depth: 0, Measured: "—", Target: "≥ 85%", Note: "sim input"},
		},
		Drop: []DropPoint{
			{Workload: "multi", N: 1, Rate: 0.0, Note: "solo fast path"},
			{Workload: "multi", N: 3, Rate: 7.1},
			{Workload: "multi", N: 5, Rate: 11.6},
			{Workload: "multi", N: 20, Rate: 30.2},
			{Workload: "multi", N: 100, Rate: 56.9},
			{Workload: "multi", N: 150, Rate: 62.4},
			{Workload: "coupled", N: 100, Rate: 23.4, Recall: ptrFloat(98.1), Prec: ptrFloat(88.0)},
		},
		Scales: map[string][]ScaleRow{
			"multi": {
				{N: 1, DropRate: 0.0, AvgTau: 0.35},
				{N: 3, Recall: ptrFloat(100.0), Precision: ptrFloat(91.2), DropRate: 7.1, AvgTau: 0.37, Tier2Fraction: 100.0, FYIShare: ptrFloat(12)},
				{N: 5, Recall: ptrFloat(100.0), Precision: ptrFloat(90.4), DropRate: 11.6, AvgTau: 0.38, Tier2Fraction: 100.0, FYIShare: ptrFloat(14)},
				{N: 20, Recall: ptrFloat(99.1), Precision: ptrFloat(88.9), DropRate: 30.2, AvgTau: 0.41, InputTokP50: 3100, OutputTokP50: 400, Tier2Fraction: 0.0, FYIShare: ptrFloat(17)},
				{N: 100, Recall: ptrFloat(97.6), Precision: ptrFloat(82.4), DropRate: 56.9, AvgTau: 0.44, InputTokP50: 10900, OutputTokP50: 900, Tier2Fraction: 2.1, FYIShare: ptrFloat(21)},
				{N: 150, Recall: ptrFloat(96.8), Precision: ptrFloat(80.7), DropRate: 62.4, AvgTau: 0.46, InputTokP50: 15800, OutputTokP50: 1300, Tier2Fraction: 4.4, FYIShare: ptrFloat(23)},
			},
		},
		Wake: &WakeSection{
			Topology:        "1 process per waiter",
			EventsPerConfig: 200,
			Rows: []WakeRow{
				{Backend: "sqlite_poll", IntervalMs: 500, N: 5, P50Ms: 262, P95Ms: 489, IdleReadsPerS: 10.1, CPUSecPerMin: 0.21, WriteTxP95Ms: 4.0},
				{Backend: "sqlite_poll", IntervalMs: 250, N: 5, P50Ms: 131, P95Ms: 244, IdleReadsPerS: 20.3, CPUSecPerMin: 0.38, WriteTxP95Ms: 4.5},
				{Backend: "doorbell", IntervalMs: 250, N: 5, P50Ms: 127, P95Ms: 241, IdleReadsPerS: 1.0, CPUSecPerMin: 0.12, FallbackPct: ptrFloat(0.0), WriteTxP95Ms: 2.1},
				{Backend: "sqlite_poll", IntervalMs: 250, N: 100, P50Ms: 139, P95Ms: 268, IdleReadsPerS: 452.0, CPUSecPerMin: 7.90, WriteTxP95Ms: 18.0},
				{Backend: "doorbell", IntervalMs: 250, N: 100, P50Ms: 129, P95Ms: 247, IdleReadsPerS: 20.4, CPUSecPerMin: 2.31, FallbackPct: ptrFloat(0.4), WriteTxP95Ms: 6.0},
			},
		},
	}
	EvaluateWakeSection(r.Wake)
	BuildVerdictAndNotes(r)
	return r
}

// Tests #1-#4 of Part B.6: golden byte-for-byte match, <=80 cells, ASCII < 0x80, identical border columns!
func TestReportGoldenWidthASCIIAndBorderAlignment(t *testing.T) {
	r := fixtureReport()

	var uniBuf, ascBuf bytes.Buffer
	if err := Render(&uniBuf, r, RenderOpts{ASCII: false, Color: false}); err != nil {
		t.Fatal(err)
	}
	if err := Render(&ascBuf, r, RenderOpts{ASCII: true, Color: false}); err != nil {
		t.Fatal(err)
	}

	uni := uniBuf.String()
	asc := ascBuf.String()

	// Test #2: every line <= 80 display cells in BOTH modes.
	uniLines := strings.Split(strings.TrimSuffix(uni, "\n"), "\n")
	ascLines := strings.Split(strings.TrimSuffix(asc, "\n"), "\n")
	for i, line := range uniLines {
		if n := utf8.RuneCountInString(line); n > 80 {
			t.Errorf("unicode line %d exceeds 80 cells (%d): %q", i+1, n, line)
		}
	}
	for i, line := range ascLines {
		if n := utf8.RuneCountInString(line); n > 80 {
			t.Errorf("ascii line %d exceeds 80 cells (%d): %q", i+1, n, line)
		}
	}

	// Test #3: every byte in ASCII mode is < 0x80.
	for i := 0; i < len(asc); i++ {
		if asc[i] >= 0x80 {
			t.Fatalf("non-ASCII byte 0x%02x at offset %d in ASCII render", asc[i], i)
		}
	}

	// Test #4: identical line count AND identical column positions of │/| on every table row!
	if len(uniLines) != len(ascLines) {
		t.Fatalf("line count mismatch: unicode=%d ascii=%d", len(uniLines), len(ascLines))
	}
	for i := range uniLines {
		uCols := pipeColumns(uniLines[i], '│')
		aCols := pipeColumns(ascLines[i], '|')
		if len(uCols) > 0 {
			if len(uCols) != len(aCols) {
				t.Errorf("line %d border count mismatch: uni=%v asc=%v\nU: %s\nA: %s", i+1, uCols, aCols, uniLines[i], ascLines[i])
			} else {
				for j := range uCols {
					if uCols[j] != aCols[j] {
						t.Errorf("line %d border col %d mismatch: uni=%d asc=%d\nU: %s\nA: %s", i+1, j, uCols[j], aCols[j], uniLines[i], ascLines[i])
					}
				}
			}
		}
	}

	// Test #1: golden file byte-for-byte match!
	tdDir := filepath.Join("testdata")
	uniGolden := filepath.Join(tdDir, "report_unicode.golden")
	ascGolden := filepath.Join(tdDir, "report_ascii.golden")
	if *updateGolden {
		_ = os.MkdirAll(tdDir, 0o755)
		if err := os.WriteFile(uniGolden, []byte(uni), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ascGolden, []byte(asc), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	if wantU, err := os.ReadFile(uniGolden); err == nil {
		if string(wantU) != uni {
			t.Errorf("unicode render drifted from %s", uniGolden)
		}
	} else {
		t.Fatalf("missing golden file %s (run with -update-golden once): %v", uniGolden, err)
	}
	if wantA, err := os.ReadFile(ascGolden); err == nil {
		if string(wantA) != asc {
			t.Errorf("ascii render drifted from %s", ascGolden)
		}
	} else {
		t.Fatalf("missing golden file %s: %v", ascGolden, err)
	}
}

// Test #5 of Part B.6: 5 failing SLOs show 2 detail lines + "+3 more" in verdict box.
func TestReportVerdictOverflowFiveFailures(t *testing.T) {
	r := &Report{
		Meta: ReportMeta{Timestamp: "2026-12-12 17:20 UTC", Mode: "mock", Seeds: 20, BaseSeed: 42, Scales: []int{100}, GOOS: "windows", GOARCH: "amd64", GoVersion: "go1.27.4", CoreSHA: "dev"},
		SLOs: []SLORow{
			{Status: StatusFail, Name: "SLO A", Measured: "50%", Target: "≥ 95%", Shortfall: 0.45},
			{Status: StatusFail, Name: "SLO B", Measured: "60%", Target: "≥ 95%", Shortfall: 0.35},
			{Status: StatusFail, Name: "SLO C", Measured: "70%", Target: "≥ 95%", Shortfall: 0.25},
			{Status: StatusFail, Name: "SLO D", Measured: "80%", Target: "≥ 95%", Shortfall: 0.15},
			{Status: StatusFail, Name: "SLO E", Measured: "90%", Target: "≥ 95%", Shortfall: 0.05},
		},
	}
	BuildVerdictAndNotes(r)
	if len(r.Verdict.Details) != 2 || r.Verdict.OverflowCount != 3 {
		t.Fatalf("expected 2 details + 3 overflow, got %d details + %d overflow", len(r.Verdict.Details), r.Verdict.OverflowCount)
	}
	var buf bytes.Buffer
	if err := RenderSummary(&buf, r, RenderOpts{ASCII: false}); err != nil {
		t.Fatal(err)
	}
	s := buf.String()
	if !strings.Contains(s, "+3 more → see HARD SLOs") {
		t.Fatalf("expected '+3 more → see HARD SLOs' in verdict box, got:\n%s", s)
	}
}

// Test #6 of Part B.6: no wake data omits WAKE section and says "wake: no wake data".
func TestReportNoWakeDataOmitsSection(t *testing.T) {
	r := fixtureReport()
	r.Wake = nil
	BuildVerdictAndNotes(r)
	var buf bytes.Buffer
	if err := Render(&buf, r, RenderOpts{}); err != nil {
		t.Fatal(err)
	}
	s := buf.String()
	if strings.Contains(s, "WAKE BACKEND BENCHMARK") {
		t.Fatalf("expected WAKE section omitted when Wake == nil")
	}
	if !strings.Contains(s, "wake: no wake data") {
		t.Fatalf("expected 'wake: no wake data' in verdict box, got:\n%s", s)
	}
}

// R1 Leakage Guard: AST-verify that classifier.go has ZERO references to Oracle or PostGroundTruth!
func TestClassifierZeroOracleLeakageAST(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "classifier.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	forbidden := map[string]bool{
		"Oracle": true, "PostGroundTruth": true, "RelevantAgents": true,
		"CriticalAgents": true, "HiddenTopics": true, "AgentTopics": true, "AgentModule": true,
	}
	ast.Inspect(f, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && forbidden[id.Name] {
			t.Errorf("R1 VIOLATION: classifier.go references forbidden oracle identifier %q at %v", id.Name, fset.Position(id.Pos()))
		}
		return true
	})
}

// A.2 #5: Bit-for-bit determinism across two identical runs with same seed.
func TestSingleSeedDeterminismAndSmokeRun(t *testing.T) {
	ctx := context.Background()
	o1, err := runSingleSeed(ctx, "multi", 20, 42, 20, 0.12, 1.00, "mock")
	if err != nil {
		t.Fatal(err)
	}
	o2, err := runSingleSeed(ctx, "multi", 20, 42, 20, 0.12, 1.00, "mock")
	if err != nil {
		t.Fatal(err)
	}
	if o1.DropPairsDeliv != o2.DropPairsDeliv || o1.DeliveredRoutine != o2.DeliveredRoutine || o1.AvgTau != o2.AvgTau {
		t.Fatalf("non-deterministic seed run: %+v vs %+v", o1, o2)
	}
	if o1.MeanFPTokens < 150 || o1.MeanFPTokens > 250 {
		t.Fatalf("expected realistic 150..250 approx-token fingerprints (A.2 #1), got %.1f", o1.MeanFPTokens)
	}
	if o1.InjectedLeaks != 0 {
		t.Fatalf("expected 0 prompt-injected URGENT leaks, got %d", o1.InjectedLeaks)
	}
}

func pipeColumns(line string, ch rune) []int {
	var cols []int
	col := 0
	for _, r := range line {
		if r == ch {
			cols = append(cols, col)
		}
		col++
	}
	return cols
}
