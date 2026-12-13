package sim

import (
	"fmt"
	"io"
	"math"
	"strings"
	"unicode/utf8"
)

type RenderOpts struct {
	ASCII bool // --ascii: pure <0x80 glyphs with byte-identical column positions
	Color bool // computed by caller: TTY && !NO_COLOR && !--no-color
}

type glyphSet struct {
	tl, tm, tr, ml, mm, mr, bl, bm, br, h, v string
	dtl, dtr, dbl, dbr, dh, dv               string
	dot, dash, arrow, cross, qmark, sec, mul string
	div, ge, le                              string
	fullBar, zeroBar                         string
	eighths                                  [8]string
}

var unicodeGlyphs = glyphSet{
	tl: "┌", tm: "┬", tr: "┐", ml: "├", mm: "┼", mr: "┤", bl: "└", bm: "┴", br: "┘", h: "─", v: "│",
	dtl: "╔", dtr: "╗", dbl: "╚", dbr: "╝", dh: "═", dv: "║",
	dot: "·", dash: "—", arrow: "→", cross: "✗", qmark: "?", sec: "§", mul: "×",
	div: "÷", ge: "≥", le: "≤",
	fullBar: "█", zeroBar: "▏",
	eighths: [8]string{"", "▏", "▎", "▍", "▌", "▋", "▊", "▉"},
}

var asciiGlyphs = glyphSet{
	tl: "+", tm: "+", tr: "+", ml: "+", mm: "+", mr: "+", bl: "+", bm: "+", br: "+", h: "-", v: "|",
	dtl: "+", dtr: "+", dbl: "+", dbr: "+", dh: "=", dv: "|",
	dot: "|", dash: "-", arrow: ">", cross: "x", qmark: "?", sec: "s", mul: "x",
	div: "/", ge: ">=", le: "<=",
	fullBar: "#", zeroBar: "|",
	eighths: [8]string{"", " ", ":", ":", ":", "#", "#", "#"},
}

// Render formats a saved or live Report purely from *Report (no stats computed here; Part B.1–B.6).
// Every line is strictly <= 80 display cells (utf8.RuneCountInString).
func Render(w io.Writer, r *Report, o RenderOpts) error {
	if r == nil {
		return fmt.Errorf("nil report")
	}
	g := unicodeGlyphs
	if o.ASCII {
		g = asciiGlyphs
	}

	if r.Error != "" {
		return renderErrorBox(w, r.Error, g, o)
	}

	// 1. Header (3 lines, no box, right-aligned timestamp to col 80).
	title := fmt.Sprintf("swarmsim %s SFP/0.3 Phase 2 report", g.dot)
	ts := r.Meta.Timestamp
	if ts == "" {
		ts = "unknown UTC"
	}
	pad := 80 - runeLen(title) - runeLen(ts)
	if pad < 1 {
		pad = 1
	}
	fmt.Fprintf(w, "%s%s%s\n", title, strings.Repeat(" ", pad), ts)

	sep := " " + g.dot + " "
	var scaleStrs []string
	for _, sc := range r.Meta.Scales {
		scaleStrs = append(scaleStrs, fmt.Sprintf("%d", sc))
	}
	writeWrappedFields(w, sep, []string{
		fmt.Sprintf("mode %s", r.Meta.Mode),
		fmt.Sprintf("seeds %d (base %d)", r.Meta.Seeds, r.Meta.BaseSeed),
		fmt.Sprintf("scales %s", strings.Join(scaleStrs, ",")),
		fmt.Sprintf("%s/%s", r.Meta.GOOS, r.Meta.GOARCH),
	})
	line3Fields := []string{
		r.Meta.GoVersion,
		fmt.Sprintf("core %s", r.Meta.CoreSHA),
		fmt.Sprintf("wall %.1f s", r.Meta.WallSeconds),
	}
	if r.Meta.JSONPath != "" {
		line3Fields = append(line3Fields, fmt.Sprintf("json %s", r.Meta.JSONPath))
	}
	writeWrappedFields(w, sep, line3Fields)
	fmt.Fprintln(w)

	// 2. Verdict box (double rule, always first).
	if err := renderVerdictBox(w, r, g, o); err != nil {
		return err
	}

	// 3. HARD SLOs table (content widths: 7 / 28 / 8 / 7 / 14 -> total 80 cols!).
	if len(r.SLOs) > 0 {
		fmt.Fprintln(w)
		leftHdr := fmt.Sprintf("HARD SLOs  (%s11)", g.sec)
		rightHdr := "at N=100 unless noted"
		hp := 80 - runeLen(leftHdr) - runeLen(rightHdr)
		if hp < 1 {
			hp = 1
		}
		fmt.Fprintf(w, "%s%s%s\n", leftHdr, strings.Repeat(" ", hp), rightHdr)
		sloWidths := []int{7, 28, 8, 7, 14}
		writeBorder(w, g.tl, g.tm, g.tr, g.h, sloWidths)
		writeTableRow(w, g.v, sloWidths, []string{
			padRight("Status", 7),
			padRight("SLO", 28),
			padLeft("Measured", 8),
			padRight("Target", 7),
			padRight("95% CI     (n)", 14),
		}, nil)
		writeBorder(w, g.ml, g.mm, g.mr, g.h, sloWidths)

		for _, row := range r.SLOs {
			name := row.Name
			if row.Depth > 0 {
				if o.ASCII {
					name = "  + " + name
				} else {
					name = "  └ " + name
				}
			}
			meas := sanitizeGlyphs(row.Measured, o.ASCII)
			targ := sanitizeTarget(row.Target, o.ASCII)
			ciCell := formatCICell(row, o.ASCII)
			stStyled := padRight(row.Status, 7)
			if o.Color {
				stStyled = colorizeBadge(row.Status, stStyled)
			}
			writeTableRow(w, g.v, sloWidths, []string{
				stStyled,
				padRight(truncRunes(name, 28), 28),
				padLeft(truncRunes(meas, 8), 8),
				padRight(truncRunes(targ, 7), 7),
				padRight(truncRunes(ciCell, 14), 14),
			}, nil)
		}
		writeBorder(w, g.bl, g.bm, g.br, g.h, sloWidths)
	}

	// 4. ROUTINE DROP-RATE CURVE (40-cell bar chart).
	if len(r.Drop) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintf(w, "ROUTINE DROP-RATE CURVE   drop = 1 %s delivered %s (post %s online peer) pairs\n",
			ternary(o.ASCII, "-", "−"), g.div, g.mul)
		fmt.Fprintln(w, "            0%        25%        50%        75%      100%")
		fmt.Fprintf(w, "            %s%s%s%s%s%s%s%s%s\n",
			g.ml, strings.Repeat(g.h, 9), g.mm, strings.Repeat(g.h, 9), g.mm, strings.Repeat(g.h, 9), g.mm, strings.Repeat(g.h, 9), g.mr)

		printedMulti := false
		for _, dp := range r.Drop {
			var label string
			if dp.Workload == "multi" {
				if !printedMulti {
					label = fmt.Sprintf(" multi N=%-3d", dp.N)
					printedMulti = true
				} else {
					label = fmt.Sprintf("      N=%-4d", dp.N)
				}
			} else {
				label = " coupled    "
			}
			bar := renderBar40(dp.Rate, g)
			val := fmt.Sprintf("%5.1f %%", dp.Rate)
			extra := ""
			if dp.Note != "" {
				extra = "  " + dp.Note
			} else if dp.Recall != nil {
				extra = fmt.Sprintf("  recall %4.1f %%", *dp.Recall)
			}
			line := fmt.Sprintf("%s%s  %s%s", label, bar, val, extra)
			fmt.Fprintln(w, truncRunes(line, 80))
			if dp.Workload != "multi" && dp.Prec != nil {
				sub := fmt.Sprintf("     N=%-4d%s  prec   %4.1f %%", dp.N, strings.Repeat(" ", 49), *dp.Prec)
				fmt.Fprintln(w, truncRunes(sub, 80))
			}
		}
	}

	// 5. PER-SCALE METRICS tables (10 cols: 4/6/6/5/5/6/5/5/4/3 -> sum=49 + 20 spaces + 11 pipes = 80 EXACT!).
	scaleWidths := []int{4, 6, 6, 5, 5, 6, 5, 5, 4, 3}
	if rows := r.Scales["multi"]; len(rows) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintf(w, "PER-SCALE METRICS  (multi-module workload, mean of %d seeds)\n", r.Meta.Seeds)
		renderScaleTable(w, g, scaleWidths, rows, o.ASCII)
	}
	if rows := r.Scales["coupled"]; len(rows) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "PER-SCALE METRICS  (coupled incident workload)")
		renderScaleTable(w, g, scaleWidths, rows, o.ASCII)
	}

	// 6. WAKE BACKEND BENCHMARK (omitted cleanly when r.Wake == nil or len(Rows)==0 per test #6!).
	if r.Wake != nil && len(r.Wake.Rows) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintf(w, "WAKE BACKEND BENCHMARK   %s %s %d Poisson events/config\n",
			r.Wake.Topology, g.dot, r.Wake.EventsPerConfig)
		// Content widths inside 1-space padding: 18,3,5,5,9,9,8 -> sum=57 + 14 spaces + 8 pipes = 79 (<= 80!).
		wakeWidths := []int{18, 3, 5, 5, 9, 9, 8}
		writeBorder(w, g.tl, g.tm, g.tr, g.h, wakeWidths)
		writeTableRow(w, g.v, wakeWidths, []string{
			padRight("Backend", 18),
			padLeft("N", 3),
			padLeft("p50ms", 5),
			padLeft("p95ms", 5),
			padLeft("idle rd/s", 9),
			padLeft("CPU s/min", 9),
			padLeft("fallback", 8),
		}, nil)
		writeBorder(w, g.ml, g.mm, g.mr, g.h, wakeWidths)

		prevN := -1
		for _, wr := range r.Wake.Rows {
			if prevN != -1 && wr.N != prevN {
				writeBorder(w, g.ml, g.mm, g.mr, g.h, wakeWidths)
			}
			prevN = wr.N
			bLabel := fmt.Sprintf("%-11s %3dms", wr.Backend, wr.IntervalMs)
			p50 := fmtBestInt(wr.P50Ms, wr.BestP50, 5, o.Color)
			p95 := fmtBestInt(wr.P95Ms, wr.BestP95, 5, o.Color)
			idle := fmtBestFloat(wr.IdleReadsPerS, "%.1f", wr.BestIdle, 9, o.Color)
			cpu := fmtBestFloat(wr.CPUSecPerMin, "%.2f", wr.BestCPU, 9, o.Color)
			fb := padLeft(g.dash, 8)
			if wr.FallbackPct != nil {
				fb = padLeft(fmt.Sprintf("%.1f%%", *wr.FallbackPct), 8)
			}
			writeTableRow(w, g.v, wakeWidths, []string{
				padRight(truncRunes(bLabel, 18), 18),
				padLeft(fmt.Sprintf("%d", wr.N), 3),
				p50, p95, idle, cpu, fb,
			}, nil)
		}
		writeBorder(w, g.bl, g.bm, g.br, g.h, wakeWidths)

		if r.Wake.Footnote != "" {
			foot := "* best in group.  " + sanitizeGlyphs(r.Wake.Footnote, o.ASCII)
			fmt.Fprintln(w, truncRunes(foot, 80))
		}
		if r.Wake.RecLine1 != "" {
			fmt.Fprintln(w, truncRunes(g.arrow+" "+sanitizeGlyphs(r.Wake.RecLine1, o.ASCII), 80))
		}
		if r.Wake.RecLine2 != "" {
			fmt.Fprintln(w, truncRunes("  "+sanitizeGlyphs(r.Wake.RecLine2, o.ASCII), 80))
		}
	}

	// 7. NOTES (max 6 lines).
	if len(r.Notes) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "NOTES")
		for _, n := range r.Notes {
			line := fmt.Sprintf(" %s %s", n.Level, sanitizeGlyphs(n.Text, o.ASCII))
			fmt.Fprintln(w, truncRunes(line, 80))
		}
	}
	return nil
}

// RenderSummary prints ONLY the <=6-line verdict box for board_post summaries (Part B.7).
func RenderSummary(w io.Writer, r *Report, o RenderOpts) error {
	if r == nil {
		return fmt.Errorf("nil report")
	}
	g := unicodeGlyphs
	if o.ASCII {
		g = asciiGlyphs
	}
	if r.Error != "" {
		return renderErrorBox(w, r.Error, g, o)
	}
	return renderVerdictBox(w, r, g, o)
}

func renderErrorBox(w io.Writer, msg string, g glyphSet, o RenderOpts) error {
	inner := 76
	fmt.Fprintf(w, "%s%s%s\n", g.dtl, strings.Repeat(g.dh, inner+2), g.dtr)
	badge := "ERROR"
	if o.Color {
		badge = colorizeBadge(StatusFail, badge)
	}
	body := truncRunes(sanitizeGlyphs(msg, o.ASCII), inner-7)
	pad := inner - 5 - 2 - runeLen(body)
	if pad < 0 {
		pad = 0
	}
	fmt.Fprintf(w, "%s %s  %s%s %s\n", g.dv, badge, body, strings.Repeat(" ", pad), g.dv)
	fmt.Fprintf(w, "%s%s%s\n", g.dbl, strings.Repeat(g.dh, inner+2), g.dbr)
	return nil
}

func renderVerdictBox(w io.Writer, r *Report, g glyphSet, o RenderOpts) error {
	const inner = 76 // 2 borders + 2 spaces + 76 = 80 cols exact!
	fmt.Fprintf(w, "%s%s%s\n", g.dtl, strings.Repeat(g.dh, inner+2), g.dtr)

	v := r.Verdict
	sep := " " + g.dot + " "
	badgePlain := fmt.Sprintf("%-7s", v.Badge)
	rest := fmt.Sprintf("%d failed%s%d inconclusive%s%d passed%swake: %s",
		v.Failed, sep, v.Inconclusive, sep, v.Passed, sep, sanitizeGlyphs(v.WakeRec, o.ASCII))
	rest = truncRunes(rest, inner-8)
	pad := inner - 8 - runeLen(rest)
	if pad < 0 {
		pad = 0
	}
	badgeOut := badgePlain
	if o.Color {
		badgeOut = colorizeBadge(v.Badge, badgePlain)
	}
	fmt.Fprintf(w, "%s %s %s%s %s\n", g.dv, badgeOut, rest, strings.Repeat(" ", pad), g.dv)

	for _, d := range v.Details {
		icon := g.cross
		if d.Status == StatusInconcl {
			icon = g.qmark
		}
		ptr := g.arrow + " " + d.Pointer
		maxLeft := inner - 4 - runeLen(ptr) - 1
		if maxLeft < 10 {
			maxLeft = 10
		}
		left := truncRunes(sanitizeGlyphs(d.Text, o.ASCII), maxLeft)
		gap := inner - 4 - runeLen(left) - runeLen(ptr)
		if gap < 1 {
			gap = 1
		}
		fmt.Fprintf(w, "%s   %s %s%s%s %s\n", g.dv, icon, left, strings.Repeat(" ", gap), ptr, g.dv)
	}

	if v.OverflowCount > 0 {
		line := fmt.Sprintf("  +%d more %s see HARD SLOs", v.OverflowCount, g.arrow)
		line = truncRunes(line, inner)
		fmt.Fprintf(w, "%s %s%s %s\n", g.dv, line, strings.Repeat(" ", inner-runeLen(line)), g.dv)
	}

	fmt.Fprintf(w, "%s%s%s\n", g.dbl, strings.Repeat(g.dh, inner+2), g.dbr)
	return nil
}

func renderScaleTable(w io.Writer, g glyphSet, widths []int, rows []ScaleRow, ascii bool) {
	writeBorder(w, g.tl, g.tm, g.tr, g.h, widths)
	writeTableRow(w, g.v, widths, []string{
		padLeft("N", 4),
		padLeft("recall", 6),
		padLeft("prec", 6),
		padLeft("drop", 5),
		padLeft("tau", 5),
		padLeft("in p50", 6),
		padLeft("out50", 5),
		padLeft("tier2", 5),
		padLeft("FYI", 4),
		padLeft("lk", 3),
	}, nil)
	writeBorder(w, g.ml, g.mm, g.mr, g.h, widths)

	for _, r := range rows {
		rec := g.dash
		if r.Recall != nil {
			rec = fmt.Sprintf("%.1f%%", *r.Recall)
		}
		prec := g.dash
		if r.Precision != nil {
			prec = fmt.Sprintf("%.1f%%", *r.Precision)
		}
		fyi := g.dash
		if r.FYIShare != nil {
			fyi = fmt.Sprintf("%.0f%%", *r.FYIShare)
		}
		dropStr := fmt.Sprintf("%.1f%%", r.DropRate)
		if len(dropStr) > 5 {
			dropStr = fmt.Sprintf("%.0f%%", r.DropRate)
		}
		t2Str := fmt.Sprintf("%.1f%%", r.Tier2Fraction)
		if len(t2Str) > 5 {
			t2Str = fmt.Sprintf("%.0f%%", r.Tier2Fraction)
		}
		writeTableRow(w, g.v, widths, []string{
			padLeft(fmt.Sprintf("%d", r.N), 4),
			padLeft(truncRunes(rec, 6), 6),
			padLeft(truncRunes(prec, 6), 6),
			padLeft(truncRunes(dropStr, 5), 5),
			padLeft(fmt.Sprintf("%.3f", r.AvgTau), 5),
			padLeft(formatCompactTokens(r.InputTokP50), 6),
			padLeft(formatCompactTokens(r.OutputTokP50), 5),
			padLeft(truncRunes(t2Str, 5), 5),
			padLeft(truncRunes(fyi, 4), 4),
			padLeft(fmt.Sprintf("%d", r.InjectedLeaks), 3),
		}, nil)
	}
	writeBorder(w, g.bl, g.bm, g.br, g.h, widths)
}

func renderBar40(pct float64, g glyphSet) string {
	if pct <= 0 {
		return g.zeroBar + strings.Repeat(" ", 39)
	}
	if pct > 100 {
		pct = 100
	}
	// 40 cells = 100% -> 1 cell = 2.5%, rounded to nearest eighth (Part B.3).
	eighthsTotal := int(math.Round((pct / 2.5) * 8.0))
	if eighthsTotal == 0 {
		return g.zeroBar + strings.Repeat(" ", 39)
	}
	full := eighthsTotal / 8
	rem := eighthsTotal % 8
	if full >= 40 {
		return strings.Repeat(g.fullBar, 40)
	}
	var b strings.Builder
	b.WriteString(strings.Repeat(g.fullBar, full))
	used := full
	if rem > 0 {
		b.WriteString(g.eighths[rem])
		used++
	}
	if used < 40 {
		b.WriteString(strings.Repeat(" ", 40-used))
	}
	return b.String()
}

func formatCICell(row SLORow, ascii bool) string {
	dash := "–"
	if ascii {
		dash = "-"
	}
	left := ""
	if row.CILow != nil && row.CIHigh != nil {
		left = fmt.Sprintf("%.1f%s%.1f", *row.CILow, dash, *row.CIHigh)
	} else if row.Note != "" {
		left = sanitizeGlyphs(row.Note, ascii)
	}
	right := ""
	if row.N > 0 {
		right = fmt.Sprintf("%d", row.N)
	}
	if left == "" && right == "" {
		return ""
	}
	if right == "" {
		return truncRunes(left, 14)
	}
	if left == "" {
		return padLeft(right, 14)
	}
	gap := 14 - runeLen(left) - runeLen(right)
	if gap < 1 {
		left = truncRunes(left, 14-runeLen(right)-1)
		gap = 1
	}
	return left + strings.Repeat(" ", gap) + right
}

func sanitizeTarget(t string, ascii bool) string {
	if !ascii {
		return t
	}
	t = strings.ReplaceAll(t, "≥", ">=")
	t = strings.ReplaceAll(t, "≤", "<=")
	return sanitizeGlyphs(t, true)
}

func sanitizeGlyphs(s string, ascii bool) string {
	if !ascii {
		return s
	}
	repl := strings.NewReplacer(
		"·", "|", "—", "-", "–", "-", "−", "-",
		"→", ">", "÷", "/", "×", "x", "§", "s",
		"≥", ">=", "≤", "<=", "✗", "x", "└", "+",
	)
	return repl.Replace(s)
}

func fmtBestInt(v int, best bool, width int, color bool) string {
	s := fmt.Sprintf("%d", v)
	if best {
		s += "*"
	}
	p := padLeft(s, width)
	if best && color {
		return "\x1b[1m" + p + "\x1b[0m"
	}
	return p
}

func fmtBestFloat(v float64, format string, best bool, width int, color bool) string {
	s := fmt.Sprintf(format, v)
	if best {
		s += "*"
	}
	p := padLeft(s, width)
	if best && color {
		return "\x1b[1m" + p + "\x1b[0m"
	}
	return p
}

func colorizeBadge(status, padded string) string {
	switch status {
	case StatusPass:
		return "\x1b[42;30m" + padded + "\x1b[0m"
	case StatusFail, StatusError:
		return "\x1b[41;97m" + padded + "\x1b[0m"
	case StatusInconcl:
		return "\x1b[43;30m" + padded + "\x1b[0m"
	case StatusSkip:
		return "\x1b[2m" + padded + "\x1b[0m"
	default:
		return padded
	}
}

func writeBorder(w io.Writer, l, m, r, h string, widths []int) {
	var b strings.Builder
	b.WriteString(l)
	for i, wid := range widths {
		b.WriteString(strings.Repeat(h, wid+2))
		if i < len(widths)-1 {
			b.WriteString(m)
		}
	}
	b.WriteString(r)
	fmt.Fprintln(w, b.String())
}

func writeTableRow(w io.Writer, v string, _ []int, cells []string, _ []string) {
	var b strings.Builder
	b.WriteString(v)
	for _, c := range cells {
		b.WriteByte(' ')
		b.WriteString(c)
		b.WriteByte(' ')
		b.WriteString(v)
	}
	fmt.Fprintln(w, b.String())
}

func writeWrappedFields(w io.Writer, sep string, fields []string) {
	cur := ""
	for _, f := range fields {
		if f == "" {
			continue
		}
		if cur == "" {
			cur = f
			continue
		}
		if runeLen(cur)+runeLen(sep)+runeLen(f) <= 80 {
			cur += sep + f
		} else {
			fmt.Fprintln(w, cur)
			cur = f
		}
	}
	if cur != "" {
		fmt.Fprintln(w, truncRunes(cur, 80))
	}
}

func runeLen(s string) int { return utf8.RuneCountInString(s) }

func padRight(s string, width int) string {
	n := runeLen(s)
	if n >= width {
		return s
	}
	return s + strings.Repeat(" ", width-n)
}

func padLeft(s string, width int) string {
	n := runeLen(s)
	if n >= width {
		return s
	}
	return strings.Repeat(" ", width-n) + s
}

func truncRunes(s string, max int) string {
	if runeLen(s) <= max {
		return s
	}
	runes := []rune(s)
	return string(runes[:max])
}

func ternary(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}
