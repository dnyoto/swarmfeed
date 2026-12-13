package main

import (
	"context"
	"flag"
	"fmt"
	"html"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
	"github.com/dnyoto/swarmfeed/internal/ui"
)

type stringSliceFlag []string

func (f *stringSliceFlag) String() string { return strings.Join(*f, ",") }
func (f *stringSliceFlag) Set(v string) error {
	v = strings.TrimSpace(v)
	if v != "" {
		*f = append(*f, v)
	}
	return nil
}

func runUICmd(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("ui", flag.ExitOnError)
	port := fs.Int("port", 0, "loopback port on 127.0.0.1 (default 0 = OS ephemeral free port)")
	openBrowser := fs.Bool("open", false, "open authenticated dashboard in default browser via 0600 redirect file")
	noTranscripts := fs.Bool("no-transcripts", false, "disable opt-in raw native sub-agent transcript endpoint")
	noNativeMirror := fs.Bool("no-native-mirror", false, "disable read-only CLI native sub-agent observers")
	staticDir := fs.String("static-dir", "", "optional directory override for frontend development (same CSP & auth)")
	forgetTarget := fs.String("forget", "", "remove a registered swarm entry (by id or path) from swarms.d/ and exit")
	pruneMissing := fs.Bool("prune-missing", false, "remove missing swarm entries from swarms.d/ and exit")
	var extraSwarms stringSliceFlag
	var scanDirs stringSliceFlag
	fs.Var(&extraSwarms, "swarm", "additional workspace directory or swarm.db path (repeatable)")
	fs.Var(&scanDirs, "scan", "one-shot depth-2 scan directory for */.swarm/swarm.db (repeatable)")
	_ = fs.Parse(args)

	// Explicit registry maintenance flags (exit cleanly without starting server).
	if strings.TrimSpace(*forgetTarget) != "" {
		removed, err := core.ForgetSwarm(*forgetTarget)
		mustPrintOrDie(map[string]any{"forgotten": removed, "target": *forgetTarget}, err)
		return
	}
	if *pruneMissing {
		removed, err := core.PruneMissingSwarms()
		if err != nil {
			die(err)
		}
		if removed == nil {
			removed = []core.SwarmRegistryEntry{}
		}
		mustPrintOrDie(map[string]any{"pruned_count": len(removed), "pruned": removed}, nil)
		return
	}

	cwd, _ := os.Getwd()
	srv, err := ui.NewServer(ui.ServerConfig{
		Port:                *port,
		GlobalHome:          core.GlobalHome(),
		CwdDir:              cwd,
		ExtraSwarmPaths:     extraSwarms,
		ScanDirs:            scanDirs,
		StaticDir:           *staticDir,
		TranscriptsEnabled:  !*noTranscripts,
		NativeMirrorEnabled: !*noNativeMirror,
	})
	if err != nil {
		die(err)
	}
	if err := srv.Start(); err != nil {
		die(err)
	}

	launchURL := srv.LaunchURL()
	// R4: Always print the authenticated URL to stdout (works even for Snap/Flatpak browsers unable to read ~/.config).
	fmt.Printf("SwarmFeed Dashboard (read-only) listening on http://%s\n", srv.Addr())
	fmt.Printf("Authenticated URL: %s\n", launchURL)
	if *noTranscripts {
		fmt.Println("Raw native sub-agent transcripts: DISABLED (--no-transcripts)")
	}
	if *noNativeMirror {
		fmt.Println("Native sub-agent mirroring: DISABLED (--no-native-mirror)")
	}
	fmt.Println("Press Ctrl+C to stop.")

	var redirectFile string
	if *openBrowser {
		rf, rerr := writeOpenRedirectFile(core.GlobalHome(), launchURL)
		if rerr != nil {
			fmt.Fprintf(os.Stderr, "[swarmctl ui] warning: could not create --open redirect file: %v\n", rerr)
		} else {
			redirectFile = rf
			// R4: Delete redirect file immediately on first authenticated API call OR on server exit.
			srv.SetOnFirstAuth(func() {
				_ = os.Remove(redirectFile)
			})
			defer func() { _ = os.Remove(redirectFile) }()
			if berr := openFileInBrowser(redirectFile); berr != nil {
				fmt.Fprintf(os.Stderr, "[swarmctl ui] warning: could not launch browser automatically (%v); open the URL printed above\n", berr)
			}
		}
	}

	<-ctx.Done()
	fmt.Fprintln(os.Stderr, "\n[swarmctl ui] shutting down...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

// writeOpenRedirectFile writes a 0600 HTML redirect file under $SWARM_GLOBAL_HOME/run/ (Jupyter pattern — N2/R4/Item 6)
// using O_CREATE|O_EXCL so the launch secret never appears in OS process arguments (`ps`) or follows an existing symlink.
func writeOpenRedirectFile(globalHome, launchURL string) (string, error) {
	runDir := filepath.Join(globalHome, "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return "", err
	}
	if runtime.GOOS != "windows" {
		_ = os.Chmod(runDir, 0o700)
	}
	name := fmt.Sprintf("ui-open-%s.html", core.NewID("r"))
	dst := filepath.Join(runDir, name)
	escapedURL := html.EscapeString(launchURL)
	doc := fmt.Sprintf(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="0;url=%s">
  <title>Opening SwarmFeed Dashboard...</title>
</head>
<body>
  <p>Opening <a href="%s">SwarmFeed Dashboard</a>…</p>
</body>
</html>
`, escapedURL, escapedURL)
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(doc); err != nil {
		_ = f.Close()
		_ = os.Remove(dst)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(dst)
		return "", err
	}
	return dst, nil
}

func openFileInBrowser(localHTMLPath string) error {
	absPath, err := filepath.Abs(localHTMLPath)
	if err != nil {
		absPath = localHTMLPath
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	fileURI := (&url.URL{Scheme: "file", Path: slash}).String()

	switch runtime.GOOS {
	case "windows":
		// rundll32 avoids cmd.exe shell parsing completely.
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", fileURI).Start()
	case "darwin":
		return exec.Command("open", absPath).Start()
	default:
		return exec.Command("xdg-open", absPath).Start()
	}
}
