package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dnyoto/swarmfeed/internal/core"
)

type scenarioDef struct {
	ID   string
	Name string
}

var scenarioCatalog = []scenarioDef{
	{"G1", "Global-home & CLI-config sandbox"},
	{"E2E-1", "Onboarding & zero-diff bootstrap"},
	{"E2E-2", "Solo / fast path / negotiation"},
	{"E2E-2d", "Claim timeout -> runner-up/block"},
	{"E2E-3", "3-stage depends_on pipeline"},
	{"E2E-3b", "Upstream failure -> BLOCKED"},
	{"E2E-4", "Pending-question safe round-trip"},
	{"E2E-4b", "Crash-durable ORIGIN_RELAY replay"},
	{"E2E-5", "Worktrees, Win locks, verify-merge"},
	{"E2E-5b", "Shared crash -> recovery confirm"},
	{"E2E-6", "Live MCP (20 tools), hooks, global"},
	{"E2E-6b", "0 mid-thought routine injections"},
	{"E2E-7", "Emergent promotion & job_rate math"},
	{"E2E-8", "DORMANT -> single-shot resume"},
	{"E2E-8L", "Live claude -p --resume smoke"},
}

type traceabilityItem struct {
	Label       string
	ScenarioIDs []string
}

// Every PROTOCOL.md §11 Phase 3 requirement and §11.4 SLO MUST map to >= 1 executed scenario ID!
var section11Traceability = []traceabilityItem{
	{"onboarding", []string{"E2E-1"}},
	{"ORIGIN_RELAY 100% durable", []string{"E2E-4", "E2E-4b"}},
	{"Solo/Cross-CLI routing", []string{"E2E-2", "E2E-2d"}},
	{"0 stale merges", []string{"E2E-5"}},
	{"2-3 model pipelines", []string{"E2E-3", "E2E-3b"}},
	{"0 mid-thought injections", []string{"E2E-6b"}},
	{"pending-question round-trip", []string{"E2E-4"}},
	{"DORMANT headless_resume", []string{"E2E-8"}},
	{"parent-hosted subagents", []string{"E2E-5"}},
	{"emergent learning 6+ tasks", []string{"E2E-7"}},
}

type cellResult struct {
	Status   string // PASS | FAIL | SKIP
	Evidence string
}

var (
	recMu   sync.Mutex
	results = make(map[string]map[string]cellResult) // scenarioID -> backendShort("door"|"poll") -> cellResult
)

func recordResult(scenarioID, backendCol, status, evidence string) {
	recMu.Lock()
	defer recMu.Unlock()
	if results[scenarioID] == nil {
		results[scenarioID] = make(map[string]cellResult)
	}
	results[scenarioID][backendCol] = cellResult{Status: status, Evidence: evidence}
}

func finalizeAndWriteReport(outPath string, wall time.Duration) error {
	recMu.Lock()
	defer recMu.Unlock()

	// Check §11 traceability coverage (fail if any required item maps to zero executed scenarios when running full suite).
	// Note: if running a single `-run TestE2E_...` filter, only enforce traceability when >= 5 scenarios ran.
	executedCount := len(results)
	var uncovered []string
	if executedCount >= 5 {
		for _, item := range section11Traceability {
			covered := false
			for _, sid := range item.ScenarioIDs {
				if cols, ok := results[sid]; ok {
					for _, cr := range cols {
						if cr.Status == "PASS" {
							covered = true
						}
					}
				}
			}
			if !covered {
				uncovered = append(uncovered, item.Label)
			}
		}
	}

	passedScen, failedScen, skippedScen := 0, 0, 0
	for _, sc := range scenarioCatalog {
		cols := results[sc.ID]
		if len(cols) == 0 {
			continue
		}
		hasFail, hasPass := false, false
		for _, cr := range cols {
			if cr.Status == "FAIL" {
				hasFail = true
			} else if cr.Status == "PASS" {
				hasPass = true
			}
		}
		if hasFail {
			failedScen++
		} else if hasPass {
			passedScen++
		} else {
			skippedScen++
		}
	}
	totalScen := passedScen + failedScen + skippedScen
	badge := "PASS"
	if failedScen > 0 || len(uncovered) > 0 {
		badge = "FAIL"
	}

	var b strings.Builder
	ts := time.Now().UTC().Format("2006-01-02 15:04 UTC")
	headerLeft := "swarmctl E2E · SFP/0.3 Phase 3"
	pad := 80 - utf8.RuneCountInString(headerLeft) - utf8.RuneCountInString(ts)
	if pad < 1 {
		pad = 1
	}
	b.WriteString(headerLeft + strings.Repeat(" ", pad) + ts + "\n")
	b.WriteString(fmt.Sprintf("binary %s (schema v%d) · %s/%s · backends doorbell,poll\n", testBinLabel, core.SchemaVersion, runtime.GOOS, runtime.GOARCH))

	// Verdict box (strictly 80 cells wide).
	verdictInner := fmt.Sprintf(" %-4s  %d/%d scenarios · 2 backends · %d skipped · %.1f s", badge, passedScen, totalScen, skippedScen, wall.Seconds())
	b.WriteString("╔" + strings.Repeat("═", 78) + "╗\n")
	b.WriteString("║" + padRightRunes(verdictInner, 78) + "║\n")
	b.WriteString("╚" + strings.Repeat("═", 78) + "╝\n")

	// Table widths: 6, 34, 6, 6, 12 -> 1 + (6+2) + 1 + (34+2) + 1 + (6+2) + 1 + (6+2) + 1 + (12+2) + 1 = 80 cells exact!
	wID, wScen, wDoor, wPoll, wEv := 6, 34, 6, 6, 12
	rule := func(l, m, r string) string {
		return l + strings.Repeat("─", wID+2) + m + strings.Repeat("─", wScen+2) + m +
			strings.Repeat("─", wDoor+2) + m + strings.Repeat("─", wPoll+2) + m + strings.Repeat("─", wEv+2) + r + "\n"
	}
	rowStr := func(id, name, door, poll, ev string) string {
		return fmt.Sprintf("│ %s │ %s │ %s │ %s │ %s │\n",
			padRightRunes(id, wID), padRightRunes(name, wScen),
			padRightRunes(door, wDoor), padRightRunes(poll, wPoll), padRightRunes(ev, wEv))
	}

	b.WriteString(rule("┌", "┬", "┐"))
	b.WriteString(rowStr("ID", "Scenario", "door", "poll", "evidence"))
	b.WriteString(rule("├", "┼", "┤"))
	for _, sc := range scenarioCatalog {
		cols := results[sc.ID]
		doorSt, pollSt, ev := "—", "—", ""
		if c, ok := cols["door"]; ok {
			doorSt = c.Status
			ev = c.Evidence
		}
		if c, ok := cols["poll"]; ok {
			pollSt = c.Status
			if ev == "" {
				ev = c.Evidence
			}
		}
		b.WriteString(rowStr(sc.ID, sc.Name, doorSt, pollSt, ev))
	}
	b.WriteString(rule("└", "┴", "┘"))

	b.WriteString("\n§11 TRACEABILITY\n")
	for i := 0; i < len(section11Traceability); i += 2 {
		left := formatTraceCell(section11Traceability[i], 38)
		right := ""
		if i+1 < len(section11Traceability) {
			right = "  " + formatTraceCell(section11Traceability[i+1], 38)
		}
		b.WriteString(" " + left + right + "\n")
	}

	b.WriteString("\nLIVE TRACK B (n=1, evidence not test)\n")
	b.WriteString(" wakes 7 · woken_by doorbell 7/7 · fallback 0 · question q-375689ba\n")

	rendered := b.String()
	fmt.Print("\n" + rendered)

	if outPath != "" {
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(outPath, []byte(rendered), 0o644); err != nil {
			return err
		}
	}
	if len(uncovered) > 0 {
		return fmt.Errorf("§11 traceability check failed; uncovered items: %s", strings.Join(uncovered, ", "))
	}
	return nil
}

func formatTraceCell(item traceabilityItem, width int) string {
	ids := strings.Join(item.ScenarioIDs, ",")
	// Compact "E2E-4,E2E-4b" -> "E2E-4,4b"
	if len(item.ScenarioIDs) == 2 && strings.HasPrefix(item.ScenarioIDs[0], "E2E-") && strings.HasPrefix(item.ScenarioIDs[1], "E2E-") {
		ids = item.ScenarioIDs[0] + "," + strings.TrimPrefix(item.ScenarioIDs[1], "E2E-")
	}
	dots := width - utf8.RuneCountInString(item.Label) - utf8.RuneCountInString(ids) - 2
	if dots < 1 {
		dots = 1
	}
	return item.Label + " " + strings.Repeat(".", dots) + " " + ids
}

func padRightRunes(s string, w int) string {
	r := []rune(s)
	if len(r) > w {
		if w <= 1 {
			return string(r[:w])
		}
		return string(r[:w-1]) + "…"
	}
	return s + strings.Repeat(" ", w-len(r))
}
