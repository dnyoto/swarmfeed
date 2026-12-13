package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/dnyoto/swarmfeed/internal/sim"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(3)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	switch os.Args[1] {
	case "run":
		os.Exit(runCmd(ctx, os.Args[2:]))
	case "report":
		os.Exit(reportCmd(os.Args[2:]))
	case "waiter":
		os.Exit(waiterCmd(ctx, os.Args[2:]))
	default:
		printUsage()
		os.Exit(3)
	}
}

func runCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	scenario := fs.String("scenario", "all", "all | multi | coupled | storm | wake")
	scalesStr := fs.String("scales", "1,3,5,20,100,150", "comma-separated agent counts")
	seeds := fs.Int("seeds", 20, "number of random seeds per scale (>= 20 recommended)")
	baseSeed := fs.Uint64("base-seed", 42, "base PRNG seed")
	posts := fs.Int("posts", 36, "posts per seed")
	mode := fs.String("mode", "mock", "mock | live")
	sigma := fs.Float64("sigma", 0.12, "correlated mock classifier noise sigma")
	sigmaSweep := fs.Bool("sigma-sweep", true, "run sigma in {0.08,0.12,0.20} sweep into report.json")
	runWake := fs.Bool("wake", true, "run multi-process WakeBackend benchmark")
	wakeEvents := fs.Int("wake-events", 200, "Poisson events per wake config")
	wakeIdleSec := fs.Int("wake-idle-s", 20, "pure Idle Phase duration in seconds per wake config")
	wakeMeanMs := fs.Float64("wake-mean-ms", 100.0, "mean Poisson inter-arrival ms in wake event phase")
	wakeScalesStr := fs.String("wake-scales", "5,20,100", "comma-separated N scales for wake bench")
	outPath := fs.String("out", "sim/out/report.json", "path to write JSON report")
	textOutPath := fs.String("text-out", "", "optional path to write clean UTF-8 rendered text report")
	ascii := fs.Bool("ascii", false, "render ASCII-only report")
	noColor := fs.Bool("no-color", false, "disable ANSI color")
	summary := fs.Bool("summary", false, "print only the <=6-line verdict box (Part B.7)")
	_ = fs.Parse(args)

	useColor := !*noColor && os.Getenv("NO_COLOR") == "" && sim.EnableVTAndCheckTTY(os.Stdout)
	renderOpts := sim.RenderOpts{ASCII: *ascii, Color: useColor}

	report, err := sim.RunSimulation(ctx, sim.RunOptions{
		Scenario:      *scenario,
		Scales:        parseIntCSV(*scalesStr),
		Seeds:         *seeds,
		BaseSeed:      *baseSeed,
		PostsPerSeed:  *posts,
		Mode:          *mode,
		Sigma:         *sigma,
		RunSigmaSweep: *sigmaSweep,
		RunWakeBench:  *runWake,
		WakeEvents:    *wakeEvents,
		WakeIdleSec:   *wakeIdleSec,
		WakeMeanMs:    *wakeMeanMs,
		WakeScales:    parseIntCSV(*wakeScalesStr),
		JSONOutPath:   *outPath,
	})
	if err != nil {
		errRep := &sim.Report{Error: err.Error()}
		_ = sim.Render(os.Stdout, errRep, renderOpts)
		return 3
	}

	if *textOutPath != "" {
		var buf bytes.Buffer
		_ = sim.Render(&buf, report, sim.RenderOpts{ASCII: *ascii, Color: false})
		if err := os.MkdirAll(filepath.Dir(*textOutPath), 0o755); err == nil {
			_ = os.WriteFile(*textOutPath, buf.Bytes(), 0o644)
		}
	}

	if *summary {
		_ = sim.RenderSummary(os.Stdout, report, renderOpts)
	} else {
		_ = sim.Render(os.Stdout, report, renderOpts)
	}
	return exitCodeForBadge(report.Verdict.Badge)
}

func reportCmd(args []string) int {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	ascii := fs.Bool("ascii", false, "render ASCII-only report")
	noColor := fs.Bool("no-color", false, "disable ANSI color")
	summary := fs.Bool("summary", false, "print only the <=6-line verdict box")
	textOutPath := fs.String("text-out", "", "optional path to write clean UTF-8 rendered text report")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "usage: swarmsim report [--ascii] [--no-color] [--summary] [--text-out path] <report.json>")
		return 3
	}
	data, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		fmt.Fprintf(os.Stderr, "read report: %v\n", err)
		return 3
	}
	var r sim.Report
	if err := json.Unmarshal(data, &r); err != nil {
		fmt.Fprintf(os.Stderr, "parse report: %v\n", err)
		return 3
	}
	if *textOutPath != "" {
		var buf bytes.Buffer
		_ = sim.Render(&buf, &r, sim.RenderOpts{ASCII: *ascii, Color: false})
		if err := os.MkdirAll(filepath.Dir(*textOutPath), 0o755); err == nil {
			_ = os.WriteFile(*textOutPath, buf.Bytes(), 0o644)
		}
	}
	useColor := !*noColor && os.Getenv("NO_COLOR") == "" && sim.EnableVTAndCheckTTY(os.Stdout)
	opts := sim.RenderOpts{ASCII: *ascii, Color: useColor}
	if *summary {
		_ = sim.RenderSummary(os.Stdout, &r, opts)
	} else {
		_ = sim.Render(os.Stdout, &r, opts)
	}
	return exitCodeForBadge(r.Verdict.Badge)
}

func waiterCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("waiter", flag.ExitOnError)
	swarmHome := fs.String("swarm-home", "", "swarm home path")
	agentID := fs.String("agent", "", "agent id")
	backend := fs.String("backend", "sqlite_poll", "sqlite_poll | per_agent_doorbell")
	pollMs := fs.Int("poll-ms", 250, "poll interval ms")
	idleMs := fs.Int("idle-ms", 0, "pure idle phase duration ms")
	startFile := fs.String("start-file", "", "synchronized idle start marker file")
	stopFile := fs.String("stop-file", "", "stop marker file path")
	_ = fs.Parse(args)
	sum, err := sim.RunWaiterChild(ctx, *swarmHome, *agentID, *backend, *pollMs, *idleMs, *startFile, *stopFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "waiter error: %v\n", err)
		return 1
	}
	b, _ := json.Marshal(sum)
	fmt.Println(string(b))
	return 0
}

func exitCodeForBadge(badge string) int {
	switch badge {
	case sim.StatusPass:
		return 0
	case sim.StatusFail:
		return 1
	case sim.StatusInconcl:
		return 2
	default:
		return 3
	}
}

func parseIntCSV(s string) []int {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if v, err := strconv.Atoi(p); err == nil && v > 0 {
			out = append(out, v)
		}
	}
	return out
}

func printUsage() {
	fmt.Fprintln(os.Stderr, `swarmsim (SFP/0.3 Phase 2 Simulator & Wake Benchmark)

Commands:
  run [flags]              Run Phase 2 synthetic swarm simulation and/or WakeBackend benchmark
  report <report.json>     Re-render a saved report.json cleanly (Unicode or --ascii)`)
}
