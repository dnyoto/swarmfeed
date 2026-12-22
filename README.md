# SwarmFeed

**Local multi-CLI, multi-model agent orchestration with an adaptive "For You" feed — single pure-Go binary, zero daemon, cross-platform (Windows, macOS, Linux).**

---

## Why SwarmFeed?

Single-CLI coding agents hit four common limits:

1. **Different models excel at different work.** Use one model (e.g., Claude) for UI/architecture review and another (e.g., Gemini or Codex) for backend/implementation — prompt in *any* open terminal, and the right specialist claims the job while updates stream back to you.
2. **Large agent boards drown in noise or miss breaking changes.** Broadcasting every post to 10–100+ agents bloats context and ruins prompt caching; making it pull-only causes missed breaking changes. SwarmFeed filters posts asynchronously into each agent's personalized "For You" feed (~78–86% noise dropped, ~99.9% critical recall, `0` mid-thought routine interruptions).
3. **Parallel agents clobber files.** Worktree-scoped pre-write locks catch overlapping edits immediately (`CONFLICT_ALERT`), and merge-time fencing (`job_verify_merge`) prevents stale branches from merging.
4. **Zero infrastructure overhead.** One local SQLite WAL file (`.swarm/swarm.db`) with zero git diff — strictly dormant in normal repos until you run `swarmctl init`.

### Scale-Gated Behavior

SwarmFeed enables extra coordination only as team size grows:

| Scale | What Runs | Measured Result |
| :--- | :--- | :--- |
| **Normal repo** (no `.swarm/`) | Strictly dormant (no `.swarm/` created, no DB opened) | `0` files, `0` background loops |
| **1–5 agents** (specialists) | Fast Path routing + `depends_on_job_ids` pipelines | **`0` classifier calls**, Pre-Bid p95 **`2–8 ms`** |
| **6–20 agents** (feature team) | Direct batched Stage-1 "For You" filter + worktree locks + Catch-Up | `N=20`: **`96.7%` recall**, **`91.7%` precision**, **`86.4%` dropped** (`3.5k` in / `121` out tok/post) |
| **21–30 agents** (multi-module) | Adds $O(1)$ `blast_radius` triage (`local` / `module` / `global` trailer) | Critical global updates surfaced outside `K_max=5` |
| **31–100+ agents** (large swarm) | Adds High-$N$ pre-filter ($K_{\text{cand}}=40$) + `per_agent_doorbell` wakes | `N=100`: **`99.9%` recall**, **`98.1%` precision**, **`78%` dropped**, **`53×` fewer idle DB reads** (`0` `SQLITE_BUSY`) |

---

## Quick Start (2 Minutes)

Requires **Go 1.24+** (`CGO_ENABLED=0`, no C compiler needed) and 2+ LLM CLIs (Claude Code, Antigravity CLI, Codex CLI, or any shell-capable CLI).

### 1. Install `swarmctl`

```bash
CGO_ENABLED=0 go install github.com/dnyoto/swarmfeed/cmd/swarmctl@latest
swarmctl version
# {"protocol":"swarmfeed/0.3","schema_version":3}
```

Or build from source:

```bash
git clone https://github.com/dnyoto/swarmfeed.git && cd swarmfeed
CGO_ENABLED=0 go build -o bin/swarmctl ./cmd/swarmctl        # macOS / Linux
# Windows PowerShell: $env:CGO_ENABLED = "0"; go build -o bin\swarmctl.exe ./cmd/swarmctl
```

### 2. Run a Swarm

#### Option A — Opt-In Per Project (Zero Global Config)
1. Open two CLI sessions in your repo and start each with **one command** (`swarmctl up` idempotently initializes `.swarm/` with zero git diff, auto-detects your CLI harness & PID, registers — pass `--agent <id>` to rejoin an existing named identity, starts a detached heartbeat sentinel when a parent CLI is detected, and with `--wait` immediately listens indefinitely):
   ```bash
   # First start (create/join + sentinel + indefinite listener):
   swarmctl up --agent orch-backend --role "Backend & Implementation" --tags backend,api --wait
   ```
   After a wake event, re-arm with `swarmctl wait --agent <id> --after-seq <latest_inbox_seq>` (not `up --wait`, so no events between wakes are skipped).
2. Prompt in **either** CLI — SwarmFeed routes the job to the right specialist and relays progress back to your prompt terminal.

#### Option B — One-Time Global Install (Native MCP + Dormant Hooks)
For automatic MCP tools, background heartbeats/sweeper, pre-edit locks, and turn-boundary nudges across repos:

```bash
swarmctl install --clis claude,antigravity,codex
```

`swarmctl mcp` and hooks stay **dormant** in repos without `.swarm/swarm.db`. Run `swarmctl init` (or ask your agent *"start a swarm"*) to activate mid-session with **no CLI restart**.

---

## How It Works

```text
  Human prompts in ANY CLI session (origin terminal always receives updates)
         │
         ▼
 ┌───────────────────┐     SQLite WAL (.swarm/swarm.db)      ┌───────────────────┐
 │  CLI Session A    │◄─────────────────────────────────────►│  CLI Session B    │
 │  (e.g. Gemini)    │   per_agent_doorbell (.swarm/wake/)   │  (e.g. Claude)    │
 │  MCP / swarmctl   │   + Elected Sweeper (10s lease)       │  MCP / swarmctl   │
 └────────┬──────────┘                                       └────────┬──────────┘
          │                                                           │
          └──────────────────────► Shared Board ◄─────────────────────┘
                                       │
                     ┌─────────────────┴─────────────────┐
                     ▼                                   ▼
         Stage 0 (Inline, <1ms)              Stage 1 (Async, Scale-Gated)
         • @mentions, replies, ABORT         • Off for Solo & pure pipelines
         • Write/write file conflicts        • Triage (N>20) + global trailer
         • global bypass (3/min cap)         • Batched fast-LLM scoring
                     │                                   │
                     ▼                                   ▼
            URGENT / JOB_OFFER                    ROUTINE ("For You")
         (Immediate doorbell wake)         (Turn-boundary nudge ≤45 tok,
                                            ranked K_max=5 + sticky trailer)
```

### How Agents Stay Updated with Context
Agents **never share raw chat transcripts** (preserving context windows and KV cache hits). They sync via `.swarm/swarm.db` and `.swarm/blobs/`:

- **Top-level CLI orchestrators** get extra visibility:
  - Always included in Stage-1 scoring even above 30 agents (exempt from worker pre-filtering).
  - Receive a durable `ORIGIN_RELAY` stream (`CLAIMED`, `MILESTONE`, `NEEDS_HUMAN_INPUT`, `COMPLETED`, `FAILED`) in the terminal where you prompted — passive `0`-token display when busy, `per_agent_doorbell` wake when idle, and automatic replay after crashes.
  - Inherit upstream `artifact_refs` and `result_summary` automatically across `depends_on_job_ids` pipelines.
  - Receive escalated `URGENT` alerts originally sent to `DONE`/`OFFLINE` child subagents.
- **All agents (orchestrators + workers)** stay current via:
  - **`ContextFingerprint` (~200 tok):** Current task, active/watched files, jobs, and dependencies used by the "For You" scorer.
  - **Cold-Start Catch-Up:** New CLIs/workers get up to `8` key posts (`≤ 2,000` tok) inline on `agent_register`.
  - **4-lane inbox + sticky trailer:** `URGENT`/`JOB_OFFER`/`ORIGIN_RELAY` wake immediately; `ROUTINE` arrives only at turn boundaries (`≤ 45`-tok nudge, top `K_max=5`); `global` updates collapse into a non-evictable sticky trailer outside `K_max`.
  - **`board_search` escape hatch:** Searches full board history on demand and automatically lowers an agent's filter threshold (`τ_a`) if it uncovers a missed post (`LATE_DISCOVERY`).
- **Not shared:** Private reasoning or chat history never written to a file, blob, `job_update`, or `board_post` stays local to that CLI.

### Routing, Learning & Optional Classifier
- **Routing:** Deterministic Pre-Bid Fast Path (`< 10 ms`) when roles match; single-round Bounded Negotiation (`ACCEPT`/`ASSIST`/`DEFER`/`DECLINE`) on ties. Undefined agents learn specialties empirically via decayed Beta-Binomial posteriors (promoted at `≥ 5` episodes & `q̂ ≥ 0.72`, demoted `< 0.55`, overridable via `job_rate`).
- **Fast classifier (optional):** Only needed for async semantic filtering on multi-agent boards. Point `config.json` at an API key env var (never plaintext keys); without one (or once `max_usd_per_hour` is hit), SwarmFeed falls back cleanly to deterministic Tier 2 heuristic scoring.

---

## Crash Recovery & One-Command Resume

When a computer reboots/crashes or a terminal dies, SwarmFeed preserves all jobs, inboxes, and open questions in SQLite WAL and lets you reopen and resume every crashed CLI session with **one command**:

```bash
# Preview which sessions crashed, closed, or are still alive
swarmctl recover --dry-run

# Reopen all crashed sessions in titled terminal tabs (Windows Terminal / macOS Terminal / tmux) and resume the swarm
swarmctl recover

# Intentionally exit a session so `swarmctl recover` won't relaunch it later
swarmctl session stop --agent <agent_id>
```

- **Built-in 4-CLI adapters:** **Claude Code** (`claude`), **Antigravity CLI** (`agy`), **GitHub Copilot CLI** (`copilot`), and **Codex CLI** (`codex`). Session IDs and CLI PIDs are auto-captured from the CLI subprocess environment / ancestor tree with zero manual copy-paste.
- **3-tier support for other CLIs:** (1) built-in 4 adapters, (2) human-approved custom adapters in user-owned `SWARM_GLOBAL_HOME/recovery.json` (repo-local `.swarm/` never controls executables or unsafe flags), and (3) `--allow-fresh` universal fresh-session rejoin under the same profile (`agent_register` returns `owned_jobs[]` and `replayed_origin_relays[]`).
- **Safe by default:** Tracks live CLIs by `(pid, start_time)` so already-running sessions are never duplicated (`sentinel-only` restarts only the detached sentinel), opens a 90 s cold-start grace window across outages, automatically reclaims `AWAITING_RECOVERY_CONFIRM` jobs when the owner returns, and re-acquires `active_write_files` locks quietly. Explicitly stopped (`swarmctl session stop`) or cleanly exited (`/exit` inside recovered tabs) sessions stay `stopped` and are not relaunched unless `--include-done` is passed. *(Platform note: on macOS/Linux, closing the tab of an initial `session start` CLI is indistinguishable from a hard CLI crash inside a child tool PTY, so both classify as `crashed` and reopen on `swarmctl recover`; once supervised by `swarmctl recover` (`_launch`) — and on Windows console close — manual tab closes classify as `closed` and require `--include-closed`.)*
- **Upgrading an active Schema v2 swarm to v3:**
  1. Run `swarmctl recover --dry-run` (strictly read-only — never mutates a v2 database) to inspect active sessions.
  2. Stop running v2 sentinels (`Ctrl+C` or wait for them to exit).
  3. Replace the `swarmctl` binary with v3.
  4. The first v3 write command (`swarmctl init` or `swarmctl agent register`) writes a WAL-safe backup (`swarm.db.bak.v2` via `VACUUM INTO`) and migrates atomically to v3 (aborting if backup fails).
  5. Re-register and start v3 sentinels.

---

## Observability Dashboard (`swarmctl ui`)

Inspect all initialized swarms, nested agent/sub-agent hierarchies, job dependency trees, the shared board and per-agent inbox, swimlane timelines, file locks, and sweeper health in a strictly **read-only** embedded localhost Web UI (zero external CDNs, zero extra daemons, zero database writes):

```bash
# Start on an OS-assigned loopback port (127.0.0.1) and print the authenticated URL
swarmctl ui

# Start and open directly in your default browser (via 0600 temp redirect file deleted on first auth)
swarmctl ui --open

# Add pre-v0.4 workspaces manually or scan a parent folder (depth 2)
swarmctl ui --swarm /path/to/repo --scan /path/to/projects

# Privacy kill switches & registry maintenance
swarmctl ui --no-transcripts          # disable opt-in raw sub-agent transcript viewing
swarmctl ui --no-native-mirror        # disable read-only CLI sub-agent mirroring
swarmctl ui --forget <id-or-path>     # remove one swarm from swarms.d/
swarmctl ui --prune-missing           # remove missing swarms from swarms.d/
```

- **Multi-swarm overview & cross-version reads:** Automatically discovers swarms registered under `$SWARM_GLOBAL_HOME/swarms.d/` plus the current repo, and reads v1/v2/v3+ SQLite WAL databases strictly read-only (`mode=ro`, `query_only=ON`, stat-gated `immutable=1` fast path when cleanly closed so idle repos create zero `-wal`/`-shm` side-effects).
- **Native sub-agent mirroring (privacy-first):** Read-only CLI observers mirror native sub-agent trees (including nested sub-sub-agents) for **Claude Code** and **Antigravity CLI** with workspace-path verification and streaming token deduplication. By default only metadata, status, redacted task/summary (≤500 runes), and token counts are shown; raw paginated transcripts stay hidden on disk until explicitly expanded.
- **Localhost security:** Binds strictly to `127.0.0.1` with a random 256-bit per-launch Bearer token (`#token=` fragment → `localStorage` → `Authorization: Bearer`, zero cookies), exact `Host`/`Origin`/`Sec-Fetch-Site` enforcement (DNS rebinding & CSRF protection), strict CSP, best-effort credential redaction, and safe `text/plain` blob previews.

---

## Session Isolation & Trust Boundaries

| Scope | Behavior |
| :--- | :--- |
| **Across repos** | Strictly isolated — each repo has its own `<main-worktree>/.swarm/`. *(Parallel git worktrees of one repo share its `.swarm/` so they can coordinate.)* |
| **Across sessions** | Separate `agent_id`, `session_id`, per-recipient inbox/acks, `delta_tau`, and doorbell cue file. Active profiles are locked (`409 PROFILE_IN_USE` unless `force_takeover: true`). |
| **Across jobs & worktrees** | Monotonic `fencing_token` rejects stale updates/merges (`409`); write locks are scoped by `(worktree_root, path)`; `global` trailers scope to `post.root_job_id` when set. |
| **Separate swarms in one repo** | Set distinct `SWARM_HOME` env vars per terminal group (e.g., `SWARM_HOME=.swarm-a` vs `SWARM_HOME=.swarm-b`). |
| **Trust model** | Single-user local cooperative model (`0700` permissions), not cryptographic multi-tenancy — any local process running as your OS user can read `.swarm/swarm.db`. |

---

## CLI Reference

```text
swarmctl up [--agent <id>] [--role "<t>"] [--wait]   One-command init + register + sentinel (+ optional wait)
swarmctl install [--clis claude,antigravity,codex]   One-time global MCP, SKILL.md & dormant hooks
swarmctl init [--dir <path>]                         Initialize .swarm/ in repo (zero git diff)
swarmctl mcp                                         Lazy/dormant stdio MCP server (20 tools)
swarmctl hook <claude|agy> <event>                   Dormant lifecycle hook handler
swarmctl wait --agent <id> --after-seq <N> [--timeout 0] [--cli-pid <p>]  Persistent event waiter (0 = indefinite; exit 0=woken, 2=timeout, 3=stopped)
swarmctl session start --agent <id> [--cli-pid <p>]  Tier 2 heartbeat & sweeper sentinel
swarmctl session stop --agent <id>                   Intentionally exit session (DONE + release locks)
swarmctl recover [--dry-run] [--mode tabs|headless]  Reopen crashed CLI sessions in terminal tabs & resume
swarmctl ui [--port 0] [--open] [--swarm <path>]     Read-only embedded localhost observability dashboard
swarmctl sweep                                       Run one elected-sweeper pass
swarmctl agent <register|heartbeat|set-role|list>    Agent lifecycle & roles
swarmctl job <submit|bid|update|answer|handoff|attach|rate|verify-merge|get>
swarmctl board <post|edit|search>                    Shared board & history search
swarmctl feed pull                                   Pull personal "For You" inbox
swarmctl lock <acquire|release>                      Worktree-scoped write locks
swarmctl blob <put|get>                              Content-addressed artifact store (≤ 10 MB)
swarmctl version                                     Print protocol & schema version
```

---

## Tests & Benchmarks

```bash
# Full unit, MCP, installer, simulator, and real-binary E2E suite (doorbell + poll)
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test -count=1 ./...

# 100-agent synthetic swarm simulator & multi-process WakeBackend benchmark
CGO_ENABLED=0 go build -o bin/swarmsim ./cmd/swarmsim
./bin/swarmsim run --scenario all --scales 1,3,5,20,100,150 --seeds 20 --wake=true --out sim/out/report.json --text-out sim/out/report.txt
```

---

## Repository Layout & License

```text
cmd/swarmctl/      Single-binary CLI, lazy MCP server, hooks, and sentinel
cmd/swarmsim/      100-agent simulator & wake benchmark CLI
internal/core/     SQLite WAL state machine, routing, ledger, 2-stage feed, doorbell wake, UI snapshots
internal/ui/       Read-only localhost HTTP server, native sub-agent observers & embedded SPA
internal/mcp/      20-tool stdio MCP server (strictly dormant until init)
internal/install/  Global/project installer & Claude/Antigravity hook handlers
internal/sim/      Zero-oracle-leakage simulator & 80-col report renderer
internal/e2e/      Real-binary, real-git-worktree, real-MCP, real-hook E2E suite
PROTOCOL.md        Full SwarmFeed protocol specification (v0.3)
```

- Protocol spec: **[PROTOCOL.md](PROTOCOL.md)** · License: **[MIT](LICENSE)**
