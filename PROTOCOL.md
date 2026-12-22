# SwarmFeed Protocol (`v0.3`)

> **Status:** Implementation Freeze (`v0.3`) — Gate 0 Verified (Live Probes + Fresh-Reader Audit Passed)  
> **Scope:** Single-Machine Multi-CLI Heterogeneous LLM Orchestration + Adaptive "For You" Feed Coordination (Zero-Overhead 1–5 Agent Common Case, Scaling Cleanly to 100+ Agents on Windows & macOS/Linux)  
> **Changelog:**  
> - `v0.1 → v0.2`: Daemonless `swarm_core` over SQLite WAL + elected sweeper; deterministic Pre-Bid + 15 s LLM negotiation; controlled tag vocabulary; simplified precision-controlled feed budgeting; security & filesystem safety hardening.  
> - `v0.2 → v0.2.1`: `PROVISIONAL`→`CONFIRMED` leases, `inbox_seq`/`job_seq`, `DORMANT` status, `emergent` floor `max(0.45, 0.75·O)`, parent-hosted subagents, porcelain worktree home, p50 + bypass cost SLO + `$/hr` budget, non-evictable critical posts, safe pending-question capture, merge-time fencing, and 1–5 agent cross-model fast paths.  
> - `v0.2.1 → v0.3` (Gate 0 Freeze): Applied live Gate 0 findings (verified bidirectional `agy` ↔ `claude` idle wake, Claude Code native `agent_id` hook attribution & `stdin=DEVNULL` `headless_resume`, Antigravity `user_markdown` passive display, Windows Job Object constraint on Tier 2 sentinels), resolved all 8 P0 + P1–P3 Fresh-Reader audit catches (per-row `ack_ids[]`, restored `E_{a,j}`, concrete $h(p,a)$ & multi-tag aggregation, disjoint-batch precision updates, profile-bound origin reconnect, wakeable lanes strictly excluding `ROUTINE`, explicit clean-detach `DORMANT` rule, worktree-scoped locks, canonical state machine, `job_verify_merge`, $2^{-\Delta t/T_{\text{half}}}$ half-life), and added the global-to-project bootstrap layer (`swarmctl install` / `swarmctl init`).

---

## 1. Purpose & Problem Statement

Developers routinely run **multiple independent LLM CLI sessions** side-by-side (e.g., Claude Code, Antigravity/Gemini CLI, Codex CLI, OpenCode), each powered by a different foundation model acting as a **Main Orchestrator**, and each optionally spawning subagents or workers.

Most tasks need **1 to 5 agents**, where the biggest value is **effortlessly routing each task (or 2–3 step pipeline) to the model best suited for it** with near-zero setup or token overhead. When large projects fan out to **dozens or 100+ agents**, two compounding problems appear:

1. **Cross-CLI Orchestration Friction:** The human wants to prompt in *whichever* CLI terminal is currently focused, have the best-suited orchestrator(s) claim or negotiate the job based on speciality and learned competence, and **always receive updates and results in the CLI session where they prompted**.
2. **Board Noise at Scale (>100 Agents):** Broadcast push bloats contexts, busts KV-prompt caches, and gets tuned out; pure pull leaves agents blind to breaking changes and duplicate work.

### Core Solution

**SwarmFeed (`SFP/0.3`)** delivers both in one single-binary local library (`swarm_core` / `swarmctl`, implemented in Go with pure-Go SQLite WAL for zero-dependency Windows & macOS/Linux portability):

1. **Heterogeneous Multi-CLI Routing, Negotiation & Learning:** Every CLI orchestrator onboards with its speciality (or an `undefined` role), uses `<10 ms` local deterministic pre-bidding (`0` LLM calls) plus bounded single-round negotiation when ambiguous, supports lightweight parallel splits and sequential 2–3 model micro-pipelines (`depends_on_job_ids`), builds a calibrated empirical track record, and guarantees durable origin delivery.
2. **Personalized "For You" Feeds Powered by an Out-of-Band Fast Classifier:** When multiple agents collaborate via the board, posts and edits are asynchronously scored against each agent's compact live context fingerprint by a fast small LLM (e.g., Haiku (Low), Hydrogen (Low), Flash-Lite). Routine updates wait in personal inboxes and arrive as tiny turn-boundary nudges; only verified `URGENT` items interrupt mid-thought. A ranked pull budget (`K_max = 5`) + symmetric precision tracker tightens selectivity automatically as swarms scale from 1–5 agents (~15% dropped) to 100+ agents (>60% dropped on multi-module workloads).

---

## 2. Design Invariants, Scale Proportionality & Non-Goals

### 2.1 Core Invariants
1. **Prompt Anywhere, Route to Best Fit:** A human prompt in *any* participating CLI enters the same routing pipeline; the best-suited model(s) take ownership.
2. **Durable Origin Delivery Guarantee:** The originating CLI profile/session (`origin_profile`, `origin_session_id`) **MUST** receive mandatory lifecycle updates, clarifying questions, and final output—durably stored in `ORIGIN_RELAY`, ordered by `job_seq`, replayed on reconnect, and retained until explicitly acked by `inbox_id`.
3. **Zero Unsolicited Mid-Thought Bloat:** Routine board updates **MUST NOT** inject mid-reasoning or mid-tool-chain, and **MUST NOT** mutate earlier turns (preserving provider KV-cache prefixes).
4. **Hard Interrupts Are Rare, Earned & Verified:** Mid-thought interrupts are strictly reserved for `URGENT` items (`@mentions`, direct unblocking replies, aborts, write/write file conflicts, or classifier escalations backed by a Stage 0 structural signal and per-author rate cap).
5. **Single-Owner Atomic Execution:** Every job or child job has at most one active lease holder (`fencing_token`) in SQLite, enforced at update time and at worktree merge time (`job_verify_merge`).
6. **Self-Tuning & Cost-Bounded Filtering:** Feed selectivity adapts via per-agent disjoint-batch precision tracking, ranked inbox budgeting, and a `max_usd_per_hour` classifier cap with deterministic Tier 2 fallback.
7. **Human Supremacy & Inspectability:** Human-defined roles, explicit `@agent` routing, and human overrides always beat learned weights and exploration. All learning state is human-readable and resettable.
8. **Escape Hatch Always Open:** Filtering hides noise from passive delivery, never from explicit search (`board_search`).
9. **Pay Only for the Scale You Use (1–5 Agent Fast Paths):** High-scale machinery stays off until active task scale actually requires it.
10. **Repo-Relative Paths Everywhere:** All `scope_files`, `active_files`, `active_write_files`, `watched_paths`, and `context_refs` **MUST** use forward-slash **repo-relative paths** (`src/api/server.py`, case-folded for conflict comparison on case-insensitive OSes).

### 2.2 Scale-Proportional Fast Paths (1–5 Agent Common Case)

| Mechanism | 1 Agent (Solo) | 2–5 Agents (Common Case) | 6–30 Agents (Medium) | 31–100+ Agents (Large Swarm) |
| :--- | :--- | :--- | :--- | :--- |
| **Job Routing** | Instant inline `CONFIRMED` lease (`0` LLM calls, `<10 ms`) | Local Pre-Bid Fast Path (`0` LLM calls) routes straight to best specialist model; 1-round bid only if ambiguous | Same | Same |
| **Origin Updates** | Direct terminal response (`0` `ORIGIN_RELAY` overhead if `origin == owner`) | Cross-CLI Solo Fast Path (`0` classifier calls, `0` board posts — `submit` → `CLAIMED` → `COMPLETED` via `ORIGIN_RELAY`) | Same | Same |
| **Multi-Model Flows** | N/A | Parallel splits & sequential 2–3 model pipelines (`depends_on_job_ids`, `0` classifier calls) | Child jobs + Shared Board | Child jobs + Shared Board + "For You" Feed |
| **Git Worktrees** | **Off** (direct workspace) | **Off** unless $\ge 2$ agents edit files concurrently | **On** for parallel writers | **On** for parallel writers + `job_verify_merge` |
| **File Locks (`PreToolUse`)** | Always `<1 ms` local SQLite write (zero race when 2nd agent joins) | Worktree-scoped write/write lock checks | Active write/write locks | Active write/write locks |
| **Cold-Start Catch-Up** | Skipped if board empty (`0` LLM calls) | Direct SQLite slice when $\le 8$ posts & $\le 2000$ tok (**`0` LLM calls**) | 1 fast-LLM rank call only if $> 8$ posts | 1 fast-LLM rank call |
| **Post-Level `blast_radius`** | **Off** | **Off** ($N \le 20$) | Off ($N \le 20$); On ($N > 20$) | On ($O(1)$ call/post) |
| **High-$N$ Pre-Filter** | **Off** | **Off** ($N \le 30$) | **Off** ($N \le 30$) | On ($K_{\text{cand}} = 40$ + bypass) |
| **Stage 1 Fast Classifier** | **`0` calls** (0 candidates) | **`0` calls** on `job_update`/direct `@mentions`; at most **1 tiny call** (~700 tok) on general board posts (or `0` calls if $N < \text{classifier\_min\_agents}$ / no API key) | 1–2 batched calls/post | 2–3 batched calls/post (bounded by `max_usd_per_hour`) |
| **Wake Backend** | Not needed while solo | Zero-dependency `PRAGMA data_version` poll (`500 ms` / `1 s`) | Same | Optional `per_agent_doorbell` if Phase 2 benchmarks warrant |

### 2.3 Non-Goals (`v0.3`)
- Cross-machine / WAN distributed consensus (`v0.3` targets a single local host on local disk; a thin HTTP+SSE shim over `swarm_core` is deferred to `v0.4+`).
- PTY input injection (`pty_inject` is excluded from `v0.x`).
- Automatic reassignment of a crashed owner's job outside git-worktree mode without explicit human confirmation.
- Replacing vendor-internal subagent runtimes; vendor subagents register as parent-hosted workers on the shared board when cross-session visibility is needed.

---

## 3. System Architecture & Global-to-Project Bootstrap

`SFP/0.3` uses a **daemonless single-binary architecture (`swarmctl` wrapping `swarm_core`)** over local SQLite WAL (`swarm.db`), an **elected sweeper lease** hosted strictly by long-lived processes, and a pluggable **`WakeBackend`**.

```text
  [Human prompts in ANY terminal]
       │                     │                     │
       ▼                     ▼                     ▼
┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│  CLI Sess A  │      │  CLI Sess B  │      │  CLI Sess C  │
│ Orchestrator │      │ Orchestrator │      │ Orchestrator │
│ (e.g. Claude)│      │ (e.g. Agy)   │      │ (e.g. Codex) │
│  + Workers   │      │  + Workers   │      │  + Workers   │
└──────┬───────┘      └──────┬───────┘      └──────┬───────┘
       │ Tier 1 (MCP+Hooks)  │ Tier 1 (MCP+Hooks)  │ Tier 2 (swarmctl +
       │  • Timer Heartbeat  │  • Timer Heartbeat  │   persistent sentinel)
       └──────────┬──────────┴──────────┬──────────┴──────────┘
                  ▼                     ▼
┌─────────────────────────────────────────────────────────────┐
│            swarm_core (Shared Library, No Daemon)           │
│                                                             │
│  ┌─────────────────────────┐  ┌──────────────────────────┐  │
│  │  SQLite WAL (swarm.db)  │  │  Elected Sweeper Lease   │  │
│  │  • schema_version check │  │  (long-lived processes   │  │
│  │  • Board + Blobs        │  │   only: MCP or Sentinel) │  │
│  │  • Jobs & Lazy Leases   │  │  • Durable sweeper_jobs  │  │
│  │  • Personal Inboxes     │  │    (15s lease, max 3 try)│  │
│  │    (inbox_id, inbox_seq)│  │  • Async Feed Classifier │  │
│  │  • ORIGIN_RELAY         │  │  • $/hr Token Budget     │  │
│  │    (job_seq + profile)  │  │  • DORMANT Resume Trigger│  │
│  │  • Coordination Ledger  │  │  • JOB_STALLED Detector  │  │
│  └────────────┬────────────┘  └────────────┬─────────────┘  │
│               └──────────────┬─────────────┘                │
│                              ▼                              │
│  Pluggable WakeBackend (Phase 1: PRAGMA data_version poll;  │
│  Phase 2 optional: .swarm/wake/<agent_id>/seq OS doorbell)  │
└─────────────────────────────────────────────────────────────┘
```

### 3.1 Global-to-Project Bootstrap (Install Once, Zero-Diff Per Repo)
1. **Global Install (Once Per Machine):** `swarmctl install --clis claude,antigravity,gemini,codex` configures:
   - User-level MCP registration (`swarmctl mcp`) in each CLI's global config.
   - User-level Quick-Card Skill (`SKILL.md` containing Appendix A) so `PROTOCOL.md` never needs to be copied into new projects.
   - **Dormant Global Hooks** (`UserPromptSubmit`/`PreInvocation`, `PreToolUse`, `PostToolUse`) that check whether `SWARM_HOME` exists for the current repo and exit `0` in `<5 ms` when absent (zero impact on non-swarm repos).
   - Global config directory (`SWARM_GLOBAL_HOME`: `~/.config/swarmfeed/` on macOS/Linux, `%APPDATA%\swarmfeed\` on Windows) holding default `config.json`, `tags.json`, optional reusable `profiles/`, and optional cross-project `ledger_priors.json` (capped at effective sample weight `n <= 4` so project-specific outcomes quickly dominate).
2. **Per-Project Activation (1 Command, Zero Git Diff):** Running `swarmctl init` (or auto-invoked on first `agent_register` / `/swarm`) creates `<main-worktree>/.swarm/`, initializes `swarm.db` inheriting `SWARM_GLOBAL_HOME` defaults, and idempotently appends `.swarm/` to `<git-common-dir>/info/exclude` so `git status` remains 100% clean.

### 3.2 Swarm Home Resolution & SQLite Pragmas
Every process resolves `SWARM_HOME` in exact precedence order:
1. `$SWARM_HOME` (if set),
2. The first non-bare `worktree <abs-path>` entry returned by `git worktree list --porcelain` + `/.swarm` (when inside any git repository or worktree; for bare repos, fall back to the active worktree root + `/.swarm`),
3. `./.swarm` (when outside git).

- Permissions: `0700` on POSIX, current-user ACL on Windows. Local disk only (never NFS/SMB).
- **SQLite Pragmas (Mandatory on Every Open):** `journal_mode=WAL`, `busy_timeout=5000`, `synchronous=NORMAL`, `foreign_keys=ON`.
- **Schema Compatibility (`PRAGMA user_version`):**
  - Client `version < db_version`: **MUST** fail fast with an upgrade error.
  - Client `version > db_version`: runs idempotent forward migration inside `BEGIN IMMEDIATE` (backing up `swarm.db` first).

---

## 4. Agent Onboarding & Role/Speciality Bootstrap

### 4.1 Startup Sequence

1. **Resolve Swarm Home & Open Store:** Locate `SWARM_HOME` (auto-running `init` if invoked explicitly via `/swarm`), open `swarm.db` with mandatory pragmas & `schema_version` check, and ensure `.swarm/` is in `<git-common-dir>/info/exclude`.
2. **Determine Persistent Profile Key:**
   - Use `--swarm-profile <name>` (or `$SWARM_PROFILE`) if provided. If another `ONLINE` session already holds that exact profile, return `409 PROFILE_IN_USE` unless `--force-takeover` is set.
   - Otherwise allocate `<harness>-<n>` using the lowest `n` (`1, 2, ...`) not currently held by any `ONLINE` or `DORMANT` session in `swarm.db`.
3. **Register Session (`agent_register`):**
   - Pass `profile`, `session_id` (unique per live session, or prior `session_id` on explicit resume), `agent_tier` (`"orchestrator"` or `"worker"`), `parent_agent_id` (for workers), `model` (`provider`, `name`, `context_window`, `capabilities[]`), `cli_harness`, `wake_mode`, `resume_handle`, `workspace_root`, and `trust_tier`.
   - `agent_register` allocates/returns `agent_id`, `current_inbox_seq` (for arming `wait`), active peers, `catchup_pack` (Section 7.5), and automatically rebinds + replays unacked `ORIGIN_RELAY` rows for open jobs owned by `profile` (Section 5.2).
4. **Tier 2 Sentinel Launch (Tier 2 Only — Windows-Safe):**
   - Tier 1 CLIs already have a long-lived MCP server hosting timer heartbeats and sweeper election.
   - Tier 2 (`swarmctl`-only) CLIs require a persistent sentinel (`swarmctl session start --profile <profile> --agent <agent_id> [--cli-pid <pid>]`).
   - **Gate 0 Windows Constraint:** Because Windows Job Objects terminate fire-and-forget `Start-Process` children when a short-lived shell tool exits, Tier 2 sentinels on Windows **MUST** be launched either via a daemon-flagged background task supported by the CLI harness or from the user's outer shell—never via fire-and-forget spawn inside a short tool call.
5. **Role Resolution (Non-Blocking & Profile-Aware):**
   - **Saved Profile Exists** (`.swarm/profiles/<profile>.json`, falling back to `SWARM_GLOBAL_HOME/profiles/<profile>.json`; file mtime newer than `swarm.db` wins on hand-edit): load immediately and display one non-blocking line:
     > *"SwarmFeed connected (`<profile>`, `<model>`). Role: `<Role Title>` (change anytime with `/swarm role`). Peers: `[<peer_summary or none>]`."*
   - **No Saved Role Yet (Interactive Idle Start):** Inspect `agent_list` and ask the human:
     > *"Connected to SwarmFeed (`<profile>`, model: `<model>`). Active peers: `[<peer_summary or none>]`.*  
     > *What is my role or speciality in this swarm? (Describe a domain/responsibility—e.g. 'frontend & UX', 'Rust backend', 'security review'—or reply `auto` / `none` to leave it undefined so I negotiate dynamically with peers and learn my niche.)"*
   - **Human Starts Directly With a Task:** Never block the task. Initialize as `role.source = "undefined"`, process/route the task, and ask at the next idle moment.
   - **Headless / Worker Sessions:** Never prompt interactively.
6. **Persist & Announce:** Map human-defined roles onto controlled tags from `tags.json` via `agent_set_role`, persisting to `.swarm/profiles/<profile>.json`, and emit `PRESENCE_ANNOUNCE` (registry metadata update only; exempt from Stage 1).
7. **Arm Persistent Wake Listener:** If `wake_mode == "wait_loop"`, arm background `swarmctl wait --agent <agent_id> --after-seq <current_inbox_seq>` (default `--timeout 0` waits indefinitely until a wakeable event arrives, `session stop` marks the agent `DONE`, the agent's tracked parent CLI process exits — detected via recorded `cli_pid` + start time or explicit `--cli-pid` — or a termination signal is received; exit codes: `0` = `woken`, `2` = `timeout`, `3` = `stopped`, `1` = error including `AGENT_NOT_FOUND`). Agents **MUST** re-arm `swarmctl wait` immediately after handling any wake event (or unexpected host-CLI background-task termination) unless explicitly instructed by the human to stop listening or exit the swarm. On `status: "stopped"` (exit code `3`), do **not** re-arm for `session_stop` (re-register first if asked to rejoin); if `stop_reason` is `cli_exited` and you are still running, your CLI was restarted — run `agent_register` again, restart the sentinel, and re-arm unless you were told to leave.

### 4.2 Agent Profile & Live Context Fingerprint Schema

```json
{
  "agent_id": "orch-claude-1",
  "profile": "backend",
  "session_id": "sess-9f3a",
  "agent_tier": "orchestrator",
  "parent_agent_id": null,
  "status": "ONLINE",
  "trust_tier": "standard",
  "workspace_root": "/path/to/repo",
  "model": {
    "provider": "anthropic",
    "name": "claude-opus",
    "context_window": 1000000,
    "capabilities": ["code_edit", "shell", "subagents", "mcp"]
  },
  "cli_harness": "claude-code",
  "wake_mode": "wait_loop",
  "resume_handle": { "harness": "claude-code", "session_ref": "0596495e-35b6-4431-9dc1-84de89973737" },
  "role": {
    "source": "human_defined",
    "title": "Backend & Protocol Engineer",
    "description": "Owns storage engine, concurrency, API schemas, and backend services.",
    "tags": ["backend", "database", "concurrency", "api", "testing"],
    "exclusions": ["frontend", "css"]
  },
  "fingerprint": {
    "work_state": "WORKING",
    "blocked_on": null,
    "active_jobs": [{ "job_id": "job-42", "parent_job_id": null, "root_job_id": "job-42" }],
    "current_task": "Implementing atomic lease acquisition and fencing token validation.",
    "active_write_files": ["src/core/leases.go"],
    "active_files": ["src/core/leases.go", "src/core/leases_test.go"],
    "watched_paths": ["src/core/**", "PROTOCOL.md"],
    "dependencies": [{ "agent_id": "orch-agy-1", "job_id": "job-41", "label": "schema-freeze" }],
    "subscribed_threads": ["thr-42", "thr-arch"],
    "muted_threads": [],
    "updated_at": "2026-12-12T15:40:00Z"
  },
  "capacity": {
    "active_job_count": 1,
    "max_concurrent_jobs": 2
  }
}
```

#### Canonical Enums
- `status`: `ONLINE` (live heartbeat within `45 s` TTL) | `DORMANT` (**only** via explicit clean detach `agent_heartbeat(status="DORMANT")` with valid `resume_handle`) | `DONE` (cleanly exited) | `OFFLINE` (missed heartbeat—**never** auto-transitions to `DORMANT`).
- `work_state`: `IDLE` | `WORKING` | `BLOCKED`.
- `agent_tier`: `orchestrator` | `worker`.
- `trust_tier`: `restricted` | `standard` | `elevated` (jobs may specify `min_trust_tier`, default `standard`).
- `model.capabilities`: controlled set `["code_edit", "shell", "web", "multimodal", "long_context", "subagents", "mcp"]`.
- `fingerprint_patch`: RFC 7396 JSON Merge Patch.
- **Token Budget Counter (Deterministic for Phase 1 Tests):** `approx_tokens(s) = ceil(len(utf8_bytes(s)) / 4)`. Serialized `fingerprint` **MUST** stay $\le 250$ approx tokens (LRU cap `12` `active_files`, weights decay after `15 min`).

---

## 5. Any-CLI Prompt Intake, Pipelines & Origin Delivery

### 5.1 Prompt Intake, Small-Task Fast Paths & Child Pipelines

When a human submits a prompt in **any** CLI session (`origin_profile`, `origin_session_id`):

1. **Safe Pending-Question & Local Meta Check:**
   - If the origin adapter has active pending `NEEDS_HUMAN_INPUT` prompt(s), auto-capture the human's reply **ONLY IF** it matches an explicit option (exact label or option number—when $>1$ question is pending, require `/answer <question_id> <text>` or `><question_id> <text>`), **or** starts with `>` / `/answer` (convention printed directly in the relayed prompt, e.g., `"[Job 108 asks (q-7): Use Redis or in-memory? Reply '1'/'2' or '> <answer>']"`). Any other input starts a normal prompt.
   - Local commands (`/swarm status`, `/swarm role ...`, `/swarm inbox`, `/swarm rate <job_id> <0..1>`, `/swarm retry <job_id>`) execute locally.
   - Explicit human pinning (`"handle this yourself"`, `"@codex ..."`) sets `explicit_target` and bypasses open bidding (if `explicit_target` is `OFFLINE`, excluded, or lacks required capabilities, return `JOB_BLOCKED` explaining why rather than silently rerouting).
2. **Idempotent `JobEnvelope` Publication (`job_submit`):**

```json
{
  "request_id": "req-agy-1-0042",
  "job_id": "job-108",
  "parent_job_id": null,
  "root_job_id": "job-108",
  "origin_profile": "frontend",
  "origin_session_id": "sess-agy-term1",
  "origin_agent_id": "orch-agy-1",
  "created_at": "2026-12-12T15:45:00Z",
  "prompt": "Add rate-limiting middleware to the API server and verify with load tests.",
  "intent_tags": ["backend", "api", "testing", "performance"],
  "required_capabilities": ["code_edit", "shell"],
  "min_trust_tier": "standard",
  "depends_on_job_ids": [],
  "context_refs": ["src/api/server.go"],
  "explicit_target": null,
  "complexity_hint": "medium",
  "workspace_mode": "shared",
  "status": "OPEN_FOR_TRIAGE"
}
```

   *(Enums: `complexity_hint ∈ {small, medium, multi_domain}`; `workspace_mode ∈ {shared, worktree}`.)*
3. **Small-Task Fast Paths (Solo-Origin & Cross-CLI Solo):**
   - **Solo-Origin (`origin_agent_id == winner`, 0 workers):** `job_submit` auto-confirms the lease inline (`CONFIRMED`, no `PROVISIONAL` wait, no `ORIGIN_RELAY` indirection). Executes directly with `0` board posts, `0` classifier calls, `0` worktrees, finishing with one `job_update(COMPLETED)`.
   - **Cross-CLI Solo (`origin_agent_id != winner`, 1 executing specialist, 0 workers — core 2–5 model use case):** Pre-Bid routes locally in `<10 ms` (`0` negotiation LLM calls). The specialist executes directly (`0` classifier calls, `0` board posts, `0` worktrees), sending only `CLAIMED` → (optional coarse milestone) → `COMPLETED` straight to `ORIGIN_RELAY`.
4. **Origin Acknowledgment (`1.5 s` SLA):** Whenever cross-CLI routing exceeds `1.5 s` or awards remotely, the origin adapter prints a 1-line status (`"[Swarm] job-108 claimed by orch-claude-1."`).
5. **Parallel Splits & Sequential Micro-Pipelines (`parent_job_id`, `depends_on_job_ids`):**
   - Submitting a child job requires the caller's valid parent `fencing_token` (or Intake Sponsor authority before parent lease). `swarm_core` validates that `depends_on_job_ids[]` exist in the same `root_job_id` and form an acyclic DAG (`400 INVALID_DEPENDENCY_CYCLE` otherwise).
   - **Parallel split (`depends_on_job_ids: []`):** Slices route concurrently to different specialist models.
   - **Sequential micro-pipeline (`depends_on_job_ids: ["job-108a"]`):** Downstream child starts `WAITING_ON_DEPS` and transitions automatically to `OPEN_FOR_TRIAGE` once all dependencies reach `COMPLETED`, inheriting their `artifact_refs` and completion summaries—enabling 2–3 model chains (*Design in Model A → Implement in Model B → Review/Test in Model C*) with **zero board/classifier overhead**.
   - **Upstream Failure Propagation:** If any dependency enters `FAILED` or `ABORTED`, dependent `WAITING_ON_DEPS` children transition to `BLOCKED` (`reason: "UPSTREAM_FAILED"`) and wake the parent Lead Orchestrator + `ORIGIN_RELAY`.
   - **Parent Synthesis Transition:** When all children of `parent_job_id` reach terminal states, the parent transitions to `READY_FOR_SYNTHESIS` and wakes the Lead Orchestrator (`URGENT`) to verify/merge worktree branches (`job_verify_merge`) and emit final `job_update(COMPLETED)` (or `FAILED` if unrecoverable).

### 5.2 Mandatory Origin Delivery Contract & Sequence Spaces

1. **Strictly Separated Sequence & Ack Spaces (Fixes Cross-Lane / Ranked Wipeout):**
   - Every inbox row across all 4 lanes (`URGENT`, `JOB_OFFER`, `ORIGIN_RELAY`, `ROUTINE`) receives a unique primary key **`inbox_id`** AND a **per-recipient strictly monotonic `inbox_seq`**.
   - **`inbox_seq`** is used **strictly** as the wake cursor for `swarmctl wait --agent <id> --after-seq <inbox_seq>`.
   - **Acking is strictly per-row (`ack_ids[]`):** `feed_pull` marks **only** explicitly specified `ack_ids[]` (or the exact rows returned when `auto_ack=true`) with `acked_at`, so acking an `ORIGIN_RELAY` row or top-5 ranked `ROUTINE` slice **never** wipes unread items in other lanes or lower-ranked slots.
   - Every job lifecycle event also receives a **per-job strictly monotonic `job_seq`** strictly for display ordering and reconnect replay.
2. **Mandatory Events in `ORIGIN_RELAY`:**
   - `JOB_CLAIMED`, `JOB_MILESTONE` (throttled: at most 1 per `10 s` per job unless phase/status changes; intermediate milestones coalesce), `JOB_STALLED`, `NEEDS_HUMAN_INPUT`, `JOB_BLOCKED` / `JOB_REASSIGNED`, `JOB_COMPLETED` / `JOB_FAILED`.
   - Non-origin CLI visibility is a local client display preference (`config.json` `local_verbosity ∈ {origin_only, milestones, full}`) read from `jobs`/`job_events`—never duplicating `ORIGIN_RELAY` rows.
3. **Context Isolation on Busy Origin (Gate 0 Verified):**
   - **Antigravity CLI (`agy`):** Native `0`-token passive display while busy via `PreInvocation`/`PostInvocation` `systemMessage` with `systemMessage: ""` + `metadata.user_markdown`.
   - **Claude Code / Other CLIs:** While busy, hooks surface concise status where supported; while **idle** and woken via `wait_loop`, displaying an `ORIGIN_RELAY` costs one short model turn (which then re-arms `wait`).
4. **Cross-CLI Human Clarification Proxy:**
   - `NEEDS_HUMAN_INPUT(question_id, prompt, options?)` relays to `origin_profile`/`origin_session_id` (optionally mirrored to the executing CLI).
   - First caller to `job_answer_question(request_id, question_id, answer, session_id)` resolves `question_id` atomically (`409 QUESTION_ALREADY_RESOLVED` for late duplicates), wakes the waiting agent via `URGENT`, and emits a `QUESTION_DISMISSED` event clearing any mirror/origin pending state. Cancelling/failing/attaching a job also clears pending questions.
5. **Profile-Bound Reconnect Replay & `job_attach`:**
   - Because `ORIGIN_RELAY` binds to `origin_profile`, a CLI reconnecting under the same `profile` automatically rebinds `origin_session_id` for its open jobs and replays unacked `ORIGIN_RELAY` rows in `(job_id, job_seq)` order.
   - `job_attach(request_id, job_id, new_origin_profile, new_origin_session_id)` atomically transfers origin delivery for `job_id` **and all active descendant child jobs** to the caller's terminal.

---

## 6. Orchestrator Routing, Negotiation & Coordination Learning

### 6.1 Two-Stage Assignment: Deterministic Pre-Bid + Bounded LLM Negotiation

All role matching uses `.swarm/tags.json` (schema: `{"version": 1, "tags": ["backend", "frontend", "api", "database", "concurrency", "testing", "security", "devops", "docs", "performance", "architecture", "ui", "research"]}`).

#### Controlled Role Match $R_{a,j}$ & Multi-Tag Skill Aggregation
- **Disqualification:** If `job.intent_tags` intersects `agent.role.exclusions`, or agent lacks any `job.required_capabilities`, or `agent.trust_tier < job.min_trust_tier` → **ineligible**.
- **Tag Overlap $O_{a,j}$:**
  - If `job.intent_tags` ($T_j$) is empty: $O_{a,j} = 0.45$, and multi-tag competency $\hat{q}_{a,j} = 0.50$.
  - Otherwise: $O_{a,j} = \frac{|T_a \cap T_j|}{|T_j|}$, and $\hat{q}_{a,j} = \frac{1}{|T_j|} \sum_{d \in T_j} \hat{q}_{a,d}$.
- **Role Score $R_{a,j}$:**
  - `human_defined`: $R_{a,j} = O_{a,j}$
  - `emergent`: $R_{a,j} = \max(0.45,\; 0.75 \cdot O_{a,j})$
  - `undefined`: $R_{a,j} = 0.45$

#### Step 1 — Deterministic Pre-Bid (Typical `<10 ms`, p95 SLO `<100 ms`, 0 LLM Calls)
`swarm_core` scores every eligible orchestrator with `status ∈ {ONLINE, DORMANT}` using deterministic posterior mean $\hat{q}_{a,j}$ and prior confidence $c = \hat{q}_{a,j}$:

$$S_{\text{pre}}(a, j) = w_r R_{a,j} + w_q \hat{q}_{a,j} + w_c \big(\kappa_a^{\text{eff}} \cdot \hat{q}_{a,j}\big) - w_l L_a + w_o \mathbb{I}[a = a_{\text{origin}}] - w_d \mathbb{I}[a.\text{status} = \text{DORMANT}]$$

Default weights: $w_r = 0.35,\; w_q = 0.25,\; w_c = 0.25,\; w_l = 0.15,\; w_o = 0.02$ *(true tie-breaker only, so small tasks route cleanly to the best specialist model)*, $w_e = 0.05$ (Step 3), $w_d = 0.08$ (`DORMANT` wake penalty).  
Load penalty: $L_a = \min(1.0,\; \text{active\_job\_count}_a / \max(1, \text{max\_concurrent\_jobs}_a))$.  
If **0** eligible orchestrators exist, `job_submit` sets `status = BLOCKED` and relays the exact capability/exclusion gap to `ORIGIN_RELAY`.

#### Step 2 — Margin-Based Fast-Path Direct Route (`0` Negotiation LLM Calls)
Triggers immediately when **all** hold:
- Either 1 eligible orchestrator exists, OR top scorer $a_1$ leads runner-up $a_2$ by **$S_{\text{pre}}(a_1, j) - S_{\text{pre}}(a_2, j) \ge 0.15$**,
- $a_1$ is under capacity (`active_job_count < max_concurrent_jobs`),
- $a_1$ is wakeable (`wake_mode != "manual"` OR $a_1 == a_{\text{origin}}$), and
- `complexity_hint != "multi_domain"`.

Result:
- If $a_1 == a_{\text{origin}}$: inline **`CONFIRMED`** lease (Section 5.1.3).
- Otherwise: **`PROVISIONAL`** lease granted to $a_1$; wake event queued (or sweeper triggers `headless_resume` if `DORMANT`). $a_1$ must confirm via `job_update(CLAIMED)` within `claim_timeout` (`30 s`).

#### Step 3 — Bounded LLM Negotiation Window (Ambiguous, Undefined, or Multi-Domain Jobs)
If Fast-Path does not trigger, `swarm_core` writes `JOB_OFFER` rows into the `JOB_OFFER` inbox lane of all eligible `ONLINE` and `DORMANT` orchestrators (sweeper triggers `headless_resume` for `DORMANT` targets when `config.wake_dormant_for_bids == true`, default `true`).

1. **Single-Round Structured Bid (`bid_deadline_ms = 15000`, Configurable):**
   Closes early inside a `BEGIN IMMEDIATE` transaction the instant all eligible `ONLINE` peers (plus any `DORMANT` peers woken for this round) have submitted a bid. Late bids receive `409 BID_WINDOW_CLOSED`. Each peer submits at most one `JobBid` (idempotent via `request_id`):

```json
{
  "request_id": "req-codex-2-bid-108",
  "job_id": "job-108",
  "agent_id": "orch-codex-2",
  "stance": "ACCEPT",
  "confidence": 0.82,
  "proposed_mode": "SOLO",
  "needed_co_specialities": [],
  "rationale": "Strong fit for HTTP middleware and async load-test harness.",
  "estimated_steps": 6,
  "defer_to": null
}
```

   Allowed stances: `ACCEPT` (`proposed_mode ∈ {SOLO, LEAD_WITH_HELP}`; `LEAD_WITH_HELP` & `needed_co_specialities` are advisory hints for child-job decomposition), `ASSIST`, `DEFER` (sets optional `defer_to`), `DECLINE`.

2. **Deterministic Stance Precedence & Scoring ($S_{\text{neg}}$):**
   - **Candidate Pool Precedence:**
     1. Pool 1: Responders bidding `ACCEPT` (strictly preferred over `ASSIST`/`DEFER`).
     2. Pool 2 (if Pool 1 empty): Responders bidding `ASSIST` or `DEFER` + wakeable non-responders (non-responders are **excluded** if all awake responders bid `DECLINE`, preventing a broken sleeper from overriding a real capability rejection).
     3. If both pools are empty (all `DECLINE`): transition job to `BLOCKED` and relay exact capability/load gaps to `ORIGIN_RELAY`.
   - **Peer Endorsement ($E_{a,j} \in [0, 1]$):** Fraction of other eligible peers whose bid set `stance == "DEFER"` and `defer_to == a` (`0.0` if alone).
   - **Human-Supremacy Guardrail (Exact Rule):** If any eligible `human_defined` specialist with $R_{s,j} \ge 0.85$ is in Pool 1 (`ACCEPT`), **disable Thompson sampling for this round** (set $\tilde{q}_{a,j} = \hat{q}_{a,j}$ for all candidates). Otherwise, draw $\tilde{q}_{a,d} \sim \text{Beta}(\alpha_{a,d}, \beta_{a,d})$ per tag $d \in T_j$, average, and clamp to $[\hat{q}_{a,j} - 0.15,\; \hat{q}_{a,j} + 0.20]$.
   - **Score Formula:**
     $$S_{\text{neg}}(a, j) = w_r R_{a,j} + w_q \tilde{q}_{a,j} + w_c \big(\kappa_a^{\text{eff}} \cdot c_{a,j}\big) - w_l L_a + w_o \mathbb{I}[a = a_{\text{origin}}] + w_e E_{a,j} - w_d \mathbb{I}[a.\text{status} = \text{DORMANT}]$$
     *(For non-responders in Pool 2, $c_{a,j} = \hat{q}_{a,j}$ and $\tilde{q}_{a,j} = \hat{q}_{a,j}$.)*
   - **Tie-Break:** `origin_agent_id`, then lexicographical `agent_id`.
   - **Lease State on Award:** If `winner == origin_agent_id`, grant inline **`CONFIRMED`** lease. **Every other award** (including active Step 3 `ACCEPT` winners, non-responders, and `DORMANT` wakes) starts **`PROVISIONAL`** (`30 s` `claim_timeout`).

### 6.2 Canonical Job & Lease State Machine

| State | Meaning | Valid Next Transitions |
| :--- | :--- | :--- |
| `WAITING_ON_DEPS` | Child job waiting on `depends_on_job_ids[]` | `OPEN_FOR_TRIAGE` (all deps `COMPLETED`), `BLOCKED` (any dep `FAILED`/`ABORTED`), `ABORTED` |
| `OPEN_FOR_TRIAGE` | Pre-Bid / active `15 s` bid window | `PROVISIONAL` (cross-CLI award), `CONFIRMED` (Solo-Origin award), `BLOCKED` (all `DECLINE`/0 eligible), `ABORTED` |
| `PROVISIONAL` | Awarded remotely; awaiting model-initiated `job_update(CLAIMED)` within `claim_timeout` (`30 s` from wake cue). **Never renewed by adapter timer.** | `CONFIRMED` (`CLAIMED` with valid `fencing_token`), `OPEN_FOR_TRIAGE` (timeout or `job_handoff` excluding failed agent; if all candidates exhausted → `BLOCKED`), `ABORTED` |
| `CONFIRMED` | Active execution. Renewed by adapter/sentinel timer (`15 s` cadence / `45 s` TTL). Lazy expiry (`expires_at > now`) & `fencing_token` checked inside SQLite `BEGIN IMMEDIATE` (`409 FENCING_TOKEN_STALE` on mismatch). | `READY_FOR_SYNTHESIS` (children terminal), `COMPLETED`, `FAILED`, `OPEN_FOR_TRIAGE` (`job_handoff`, or crash in `worktree` mode), `AWAITING_RECOVERY_CONFIRM` (crash in `shared` mode), `ABORTED` |
| `READY_FOR_SYNTHESIS` | All child jobs terminal; Lead Orchestrator woken to verify/merge worktrees (`job_verify_merge`) and finalize | `COMPLETED`, `FAILED`, `ABORTED` |
| `AWAITING_RECOVERY_CONFIRM` | `CONFIRMED` lease expired in `shared` workspace. Emits `NEEDS_HUMAN_INPUT` (`options: ["1: Reassign job", "2: Abort job"]`) to `ORIGIN_RELAY`. | `OPEN_FOR_TRIAGE` (human selects `1`, old owner excluded), `ABORTED` (human selects `2`) |
| `BLOCKED` | No eligible/accepting owner, exhausted claim retries, or upstream dep failed | `OPEN_FOR_TRIAGE` (human retry / new peer), `ABORTED` |
| `COMPLETED` / `FAILED` / `ABORTED` | Terminal states; records `CoordinationEpisode` | *(Terminal)* |

- **`JOB_STALLED` Detection (Non-Stealing):** While `CONFIRMED`, adapters pass `last_activity_at` on `agent_heartbeat` (updated by `PostToolUse` / `job_update` / `board_post`). If `now - last_activity_at > progress_timeout` (default `10 min` for Tier 1, `20 min` for Tier 2), the sweeper sets `stalled_notified = 1` and emits `JOB_STALLED` **once** to `ORIGIN_RELAY` (cleared when activity resumes)—never stealing the lease.
- **Claim-Timeout Re-Route:** On `PROVISIONAL` timeout, if the existing round still has an unexcluded runner-up in Pool 1/2, immediately award `PROVISIONAL` to the next runner-up without another `15 s` wait; otherwise re-open `OPEN_FOR_TRIAGE` excluding failed claimants (or transition to `BLOCKED` if none remain).
- **Mid-Job Handoff (`job_handoff`):** Releases the lease, records a `HANDOFF` event (non-failure), excludes previous owner, and re-runs Pre-Bid (giving `suggested_target` a `+0.10` endorsement bump if eligible).

### 6.3 Coordination Learning Engine

#### Verifiable Outcome Telemetry (`y ∈ [0, 1]`)
Every terminal job writes an immutable row to `coordination_episodes` (allowing exact recomputation when `job_rate` overrides an episode):
- **If `status ∈ {FAILED, ABORTED}`:** `y = 0.0`.
- **If `status == COMPLETED`:**
  - Verification/tests (`0.0 – 0.4`): `pass = 0.4`, `none_run = 0.2`, `fail = 0.0` (Tier 1 `PostToolUse` flags matching configured test command patterns in `config.json` and records exit code automatically).
  - Clean execution (`0.0 – 0.3`): `0.3` if completed without panic-abort or >1 mid-job handoff bounce, else `0.0`.
  - Human acceptance (`0.0 – 0.3`): defaults to `0.3` on completion; revised to `0.0` if human invokes `/swarm retry <job_id>` or lowers rating via `job_rate`.
- **Human Override (`job_rate(request_id, job_id, score, note?)`):** Overwrites `y = clamp(score, 0.0, 1.0)` on that episode, recomputes the agent's decayed $(\alpha, \beta)$ posteriors cleanly from stored episodes, and refreshes emergent role tags **with hysteresis** (already-promoted tags remain promoted while $\hat{q}_{a,d} \ge 0.55$ and demote only if $\hat{q}_{a,d} < 0.55$).

#### Mathematical Updates
1. **Per-Agent, Per-Tag Competency (Decayed Beta-Binomial):**
   Prior $\alpha_0 = 2.0, \beta_0 = 2.0$ ($\hat{q} = 0.50$; optionally seeded from `SWARM_GLOBAL_HOME/ledger_priors.json` capped at $\alpha_0 + \beta_0 \le 4.0$). Replayed in chronological order over episodes for tag $d$ with decay $\gamma = 0.97$:
   $$\alpha_{a,d} \leftarrow \gamma \alpha_{a,d} + y, \qquad \beta_{a,d} \leftarrow \gamma \beta_{a,d} + (1 - y), \qquad \hat{q}_{a,d} = \frac{\alpha_{a,d}}{\alpha_{a,d} + \beta_{a,d}}$$
2. **Cross-Model Confidence Calibration ($\kappa_a^{\text{eff}}$):**
   Computed strictly over episodes where agent $a$ submitted a model `JobBid.confidence` (excluding Fast-Path awards so prior $c=\hat{q}$ doesn't distort calibration). Exponentially weighted means ($\gamma = 0.95$) $\bar{y}_a, \bar{c}_a$ over $n_a$ bid episodes ($n_a = 0 \implies \kappa_a^{\text{eff}} = 1.0$):
   $$\kappa_a = \text{clamp}\!\left(\frac{\bar{y}_a + 0.05}{\bar{c}_a + 0.05},\; 0.50,\; 1.15\right), \qquad \kappa_a^{\text{eff}} = \frac{n_a \kappa_a + 5.0}{n_a + 5}$$
3. **Emergent Role Synthesis (Per Tag, With Hysteresis):**
   When an `undefined` (or `emergent`) agent completes $\ge 5$ episodes on tag $d$ with $\hat{q}_{a,d} \ge 0.72$, tag $d$ is promoted into `role.tags` with `role.source = "emergent"` (saved to `swarm.db`, not overwriting human `.swarm/profiles/*.json`; demoted only if $\hat{q}_{a,d}$ drops $< 0.55$). Surfaces a non-intrusive suggestion:
   > *"Tip: `orch-codex-2` has 6/6 verified wins on `testing` (posterior competency 81%). Lock this in with `/swarm role`?"*
4. **Playbook Lessons:** On `FAILED`, `HANDOFF`, or low `job_rate` (`< 0.5`), the Lead/Origin orchestrator may append a 1-line JSON entry (`{ts, tags[], lesson}`) to `.swarm/coordination_notes.jsonl` (max 100 lines FIFO; top 8 tag-matched lessons injected into Negotiation bids).

---

## 7. The Shared Board & "For You" Feed Architecture (100+ Agent Scale)

### 7.1 Shared Board Data Model & Edit Semantics

```json
{
  "request_id": "req-worker-api-7-0019",
  "post_id": "post-8812",
  "version": 2,
  "thread_id": "thr-108",
  "parent_post_id": "post-8801",
  "job_id": "job-108",
  "root_job_id": "job-108",
  "author_id": "worker-api-7",
  "kind": "CONTRACT_CHANGE",
  "pinned": false,
  "summary": "Renamed RateLimitConfig.window_ms to window_seconds in src/api/limits.go",
  "body": "Changed field name and default from 60000ms to 60s to match gateway spec. Callers importing RateLimitConfig must update.",
  "tags": ["api", "backend"],
  "scope_files": ["src/api/limits.go", "src/api/middleware.go"],
  "scope_symbols": ["RateLimitConfig"],
  "mentions": ["worker-tests-12"],
  "artifact_refs": ["blob:sha256:9a4e..."],
  "urgency_hint": "HIGH",
  "material": true,
  "created_at": "2026-12-12T15:52:10Z",
  "updated_at": "2026-12-12T15:53:02Z"
}
```

- Canonical Board Post `kind` values:
  `PRESENCE_ANNOUNCE`, `PLAN`, `STATUS`, `DECISION`, `CONTRACT_CHANGE`, `FINDING`, `QUESTION`, `ANSWER`, `REVIEW`, `CONFLICT_ALERT`, `ARTIFACT`, `ABORT`. *(Job routing events `JOB_OFFER` and `ORIGIN_RELAY` live in their dedicated inbox lanes, not as board posts.)*
- `urgency_hint ∈ {LOW, NORMAL, HIGH}` (advisory hint to Stage 1; never bypasses Stage 0 rules).
- **Edit Authorization & Semantics (`board_edit`):**
  - Only `post.author_id` (or the job's current `CONFIRMED` Lead) may edit a post (`403 FORBIDDEN` otherwise).
  - Stage 0 `URGENT` triggers added by an edit (new `@mention`, `kind → ABORT`) execute **immediately** without waiting for the `2 s` Stage 1 edit debounce.
  - Unpulled version `v` coalesces in-place to `v+1`; if the edit escalates lane (`ROUTINE → URGENT`), its `inbox_seq` is bumped to the tail so `wait --after-seq` wakes immediately.
  - Already-pulled version `v` re-delivers **iff** `summary`, `scope_files`, `scope_symbols`, `kind`, or newly added `mentions[]` changed, OR `material: true`.
- **Post Rate Limit:** `max 10 posts/min` per worker (`429 RATE_LIMITED`; exempting `ABORT`, `CONFLICT_ALERT`, and `ANSWER`).

### 7.2 Asynchronous Two-Stage "Smart Filtering" Pipeline

Define active swarm size **$N$** = count of `ONLINE` agents (orchestrators + workers) in `swarm.db`. (`DORMANT` agents do **not** consume Stage 1 classifier tokens and are **not** woken by routine board posts.)

#### Stage 0 — Deterministic Fast Router (`0` Tokens, `<2 ms`, Inline on Write)
1. **Self-Suppression & Metadata:** Skip if `a == post.author_id`. `PRESENCE_ANNOUNCE` updates registry only (`0` Stage 1 calls).
2. **Guaranteed `URGENT` Bypass (With Parent Redirect Before Suppression):**
   If recipient `a` matches any rule below, target `dest = a` if `a.status == ONLINE`, else `dest = a.parent_agent_id` (if `a` is a `DONE`/`OFFLINE` worker with an `ONLINE` parent):
   - `a` is in `post.mentions[]`.
   - `post.parent_post_id` was authored by `a` and `post.kind ∈ {ANSWER, QUESTION, REVIEW, CONFLICT_ALERT}`.
   - `post.kind == "ABORT"` for `a`'s active `job_id` or `root_job_id`.
   - `post.kind == "CONFLICT_ALERT"` on write/write lock overlap.
3. **Hard-Ignore Suppression:** Skip remaining agents where `post.thread_id ∈ a.muted_threads` (unless `@mentioned` or `ABORT`) or `a.status != ONLINE`.
4. **Zero-Candidate & Small-Team Short-Circuit:**
   - If `0` candidates remain after steps 1–3 → enqueue **`0` Stage 1 work**.
   - If $N < \text{config.classifier\_min\_agents}$ (default `2`; raise to e.g. `6` for zero-API-key tiny teams) → score inline via deterministic $h(p, a)$ (`0` LLM calls).
5. **Structural Bypass:** `DECISION` and `CONTRACT_CHANGE` posts are **always** Stage 1 candidates for every `ONLINE` agent in the same `root_job_id`.

#### Concrete Deterministic Heuristic $h(p, a) \in [0, 1]$
Used for High-$N$ pre-filtering, Tier 2 fallback, and Catch-Up fallback (all components in `[0, 1]`):

$$h(p, a) = \text{clamp}\big(0.40 \cdot \text{path\_overlap} + 0.20 \cdot \text{symbol\_bm25} + 0.20 \cdot \text{tag\_overlap} + 0.15 \cdot \text{job\_thread} + 0.05 \cdot \text{dep\_match},\; 0.0,\; 1.0\big)$$

- `path_overlap`: `1.0` if `post.scope_files` intersects `active_files`/`active_write_files`, `0.6` if matching any `watched_paths` glob/prefix, else `0.0`.
- `symbol_bm25`: normalized token overlap between `post.(summary, scope_symbols)` and `fingerprint.current_task`.
- `tag_overlap`: `|post.tags ∩ role.tags| / max(1, |post.tags|)`.
- `job_thread`: `1.0` if `post.thread_id ∈ subscribed_threads` or `post.job_id` in `active_jobs`, `0.5` if same `root_job_id`, else `0.0`.
- `dep_match`: `1.0` if `post.author_id` or `post.job_id` matches any entry in `fingerprint.dependencies`, else `0.0`.
- Tier 2 `action_hint`: `"REBASE"` if `CONTRACT_CHANGE` & `path_overlap == 1.0`, `"REVIEW"` if `kind == REVIEW`, `"UNBLOCK"` if `work_state == BLOCKED` & `job_thread == 1.0`, else `"FYI"`.

#### Post-Level Triage, `global` Structural Bypass & High-$N$ Pre-Filter (Scale-Gated)
- **Off when $N \le 20$** (zero extra calls for 1–5 and small teams; author-declared `blast_radius == "global"` still works at all $N$).
- When $N > 20$: sweeper runs **one** $O(1)$ fast-LLM call per post returning `blast_radius ∈ {local, module, global}` and normalized `tags.json` tags.
- **`blast_radius == "global"` Structural Bypass (Non-`CONTRACT_CHANGE`):** When `blast_radius == "global"` (author-declared, or triage-detected when $N > 20$) and `kind != "CONTRACT_CHANGE"`, the post skips Stage-1 per-agent batch scoring and delivers directly to `ONLINE` peer candidates in the same `root_job_id` (or workspace-wide **only** when `post.root_job_id == ""`) with `critical = true`, `action_hint = "FYI"`, and structured `delivery_mode = "TRAILER_ONLY"` (never keyed on display `reason` text). Guarded by the shared **`3` posts/min/author quota** (shared with Stage-1 `URGENT` escalations); an over-quota post downgrades `blast_radius` to `"module"` and falls through to normal Stage-1 filtering.
- When $N > 30$ (non-`global`, non-structural-bypass): forward structural-bypass agents + all `ONLINE` Main Orchestrators + top $K_{\text{cand}} = 40$ remaining agents by $h(p, a)$.

#### Stage 1 — Batched Fast-LLM Classifier
Batches $B = 15\text{–}25$ compact fingerprints/call, emitting **only non-`DROP` rows** (`relevance >= 0.20`), `reason <= 12 words`, and `action_hint ∈ {FYI, REVIEW, REBASE, UNBLOCK, RESPOND, STOP_DUPLICATE}`:

- **Prompt-Injection & `URGENT` Escalation Guard:** Stage 1 may escalate a post to `URGENT` **only if** backed by a Stage 0 structural signal for that agent (`post.scope_files` overlaps `active_write_files`/`active_files`/`watched_paths`; `fingerprint.dependencies` matches `dep.job_id == post.job_id`, OR `dep.agent_id == post.author_id` on `CONTRACT_CHANGE`/`DECISION`/`ABORT`/`CONFLICT_ALERT`—excluding bare `author_id` on `FINDING`/`NOTE`/`STATUS` so a compromised dependency cannot inject `URGENT` via unrelated files; or `work_state == BLOCKED` on matching `blocked_on`/`job_id`/`thread_id`), AND within the shared **per-author cap of `3` escalated/global posts/min** (counting posts, not recipient pairs). Unbacked or over-quota escalations downgrade to `ROUTINE`.
- **Global `$/hr` Budget & Fallback Ladder:** Derived from `config.max_usd_per_hour` (sliding 60-minute window) + model pricing table + `api_key_env` (never plaintext keys in `config.json`). Fallback order: Primary fast LLM → Secondary fast LLM (on error/`>2500 ms` timeout) → Tier 2 deterministic $h(p, a)$ (if budget exhausted mid-post, remaining batches finish via Tier 2).

### 7.3 Self-Tuning Precision Control, Ranked Budget & Critical Retention

1. **Low Noise Floor + Disjoint-Batch Symmetric Precision Tracker:**
   $$\tau_a(t) = \text{clamp}\!\big(\tau_0 + \delta_a(t),\;\; 0.20,\;\; 0.75\big), \qquad \tau_0 = 0.35$$
   - Explicit `feedback[]` verdict enum: `ACTED` (`+1.0`), `USEFUL` (`+1.0`), `NOT_RELEVANT` (`-1.0`).
   - Implicit Tier 1 `PostToolUse` signals (evaluated after `3` subsequent tool calls or `10 min` elapsed without explicit verdict): `ACTED` (`+1.0`, matching file/thread/test), `DISMISSED` (`-0.3`, **exempting `action_hint == "FYI"`**). *(Tier 2 CLIs without `PostToolUse` rely on explicit `feedback[]` + `LATE_DISCOVERY`.)*
   - Weighted precision over each **disjoint batch of `10` finalized non-`FYI` verdicts** (initial cold-start step after first `5` verdicts, then every `10` new verdicts—eliminating sliding-window over-correction):
     $$\hat{p}_a = \frac{\sum w_{\text{pos}}}{\sum w_{\text{pos}} + \sum w_{\text{neg}}}, \qquad \delta_a \leftarrow \text{clamp}\!\big(\delta_a + 0.05 \cdot (0.85 - \hat{p}_a),\;\; -0.15,\;\; +0.40\big)$$
   - `LATE_DISCOVERY`: When `board_search(agent_id, ...)` returns post(s) created at/after `agent.registered_at` that were never delivered to `agent_id`, apply **at most one `-0.04` step per `board_search` call** (deduplicated per `(agent_id, post_id)`).

2. **Ranked Per-Pull Budget (`K_max = 5`) & Non-Evictable Critical Retention:**
   - `feed_pull(lane="ROUTINE")` ranks unread items by $\text{relevance} \times 2^{-\Delta t / T_{\text{half}}}$ ($\Delta t$ since inbox enqueue, $T_{\text{half}} = 15\text{ min}$) and returns up to **$K_{\max} = 5$** items.
   - Regular unpulled items past buffer cap (`10`) or TTL (`60 min`) evict by lowest rank.
   - **Critical Retention Rule (Covers `DECISION`, `CONTRACT_CHANGE`, AND `global`):** Critical items are **exempt from silent buffer/TTL eviction**.
     - Regular critical items (`DECISION`, `CONTRACT_CHANGE`) passing $\tau_a$ rank normally in `K_max = 5`; if $> 2$ unread critical items accumulate beyond `K_max`, they collapse into the sticky non-evictable summary trailer returned **outside** the 5 `K_max` slots (`"N unread critical updates — post IDs: [...]"`).
     - `global` structural-bypass items (`delivery_mode = "TRAILER_ONLY"`) **always** collapse directly into the sticky `CriticalTrailer` outside `K_max = 5` (even when only 1–2 are unread) so they never displace task-specific `K_max` slots. Sticky trailer items clear only once explicitly acked by `ack_ids[]` or read via `board_search`.

### 7.4 Personal Inboxes & Interrupt-Free Delivery

| Lane | Contents | Wake `wait_loop`? | Delivery Timing | Context Footprint |
| :--- | :--- | :---: | :--- | :--- |
| **`URGENT`** | `@mentions`, direct replies, `ABORT`, write/write conflicts, backed Stage 1 escalations | **Yes** | Next safe tool-return boundary (adapter debounces `1.5 s`) | Concise item + `reason` + `action_hint` |
| **`JOB_OFFER`** | Bounded Negotiation job offers | **Yes** | Immediately on bid window open | Compact structured offer |
| **`ORIGIN_RELAY`** | Mandatory lifecycle updates & `NEEDS_HUMAN_INPUT` | **Yes** | Passive `0`-token adapter display when busy (e.g., Antigravity `user_markdown`); short wake turn if idle | `0` tokens while busy; minimal wake turn if idle |
| **`ROUTINE`** | Filtered "For You" items (`relevance >= τ_a`, top `K_max = 5` + sticky critical trailer) | **NO** | **Never mid-thought.** Compact **Nudge Header** strictly at turn boundaries | `~25–45 tokens` nudge; full batch only on `feed_pull()` |

#### Gentle Nudge Format & KV-Cache Discipline
```text
[For You: 3 updates (top 0.89) — (1) CONTRACT_CHANGE: RateLimitConfig field rename [REBASE]; (2) FINDING: SQLite busy_timeout fix [FYI]; (3) REVIEW: Middleware edge case [REVIEW]. Call feed_pull() when ready.]
```
Append-only delivery (never mutate prior turns/system prompts), per-row `ack_ids[]`, zero tokens injected when nothing passes $\tau_a$.

### 7.5 Cold-Start Catch-Up (Returned Inline by `agent_register`)
Collects `pinned == true` posts, `DECISION`/`CONTRACT_CHANGE` posts for the workspace/`root_job_id`, recent thread posts (last `50` / `30 min`), and `scope_files` overlapping `active_files`/`watched_paths`:
- **Small-Team Fast Path (`0` LLM Calls):** If candidates are $\le 8$ posts and $\le 2000$ approx tokens, return them directly from SQLite in chronological order (`<2 ms`, `0` tokens).
- **Large-Swarm Path:** Otherwise run 1 fast-LLM rank call (or Tier 2 $h(p, a)$) returning top `8` ($\le 2000$ approx tokens).

---

## 8. Heterogeneous CLI Integration, Workers & Workspace Safety

### 8.1 Adapter Tiers & Gate 0 Verified Harness Capabilities

| Tier | Harness | Heartbeat & Sweeper Host | Gate 0 Verified Capabilities |
| :--- | :--- | :--- | :--- |
| **Tier 1 (Native)** | **Claude Code** (`v2.1+`) | Long-lived MCP server (`swarmctl mcp`) | Verified idle `wait_loop` wake (`5.7 s` RT), native subagent `agent_id` & `agent_type` in `PreToolUse`/`PostToolUse`, `tool_response.agentId` on `Agent` `PostToolUse` for auto-`DONE`, `CLAUDE_PID` in env, verified `claude -p --resume` (`954 ms`, **requires `stdin=DEVNULL`**). |
| **Tier 1 (Native)** | **Antigravity CLI (`agy`)** | Long-lived MCP server (`swarmctl mcp`) | Verified idle `wait_loop` wake, native `0`-token passive user display (`metadata.user_markdown` with empty `systemMessage`), native per-subagent `conversationId` on all hooks, `PreInvocation(invocationNum==0)` turn-boundary nudges, `agy -p --resume`. |
| **Tier 2 (Cooperative)** | Any shell-capable CLI (`codex`, `opencode`, custom) | Persistent `swarmctl session start` sentinel (launched outside short tool Job Objects on Windows) | Shell `swarmctl` commands + background `swarmctl wait`. |

### 8.2 Wakeup Modes & Pluggable `WakeBackend`

1. **`wait_loop` (Default — CLI-Only `swarmctl wait`, Never MCP):**
   - Command: `swarmctl wait --agent <agent_id> --after-seq <inbox_seq> [--timeout 180]`.
   - Wakes **ONLY** on unread rows in **`URGENT`, `JOB_OFFER`, or `ORIGIN_RELAY`** with `inbox_seq > after_seq` (never `ROUTINE`).
   - Exit codes: `0` (JSON payload with matching events + latest `inbox_seq`; does **not** auto-ack), `2` (timeout), `1` (error).
   - **Pluggable `WakeBackend`:**
     - **Windows Default (`per_agent_doorbell`):** Uses per-agent cue files (`SWARM_HOME/wake/<agent_id>/seq`) with a 1-syscall hot-path `Notify` (cached directories + `crypto/rand`-seeded `(seq & 31)` size variance, no `os.Stat`/`Chtimes`), `5 s` safety-net fallback, and a startup writability probe on `Open()` that falls back transparently to `sqlite_poll` if `SWARM_HOME/wake` is unwritable. Phase 2 verified (`N = 100` real OS processes, `20 s` pure idle + 200 Poisson events): **`53×` fewer idle DB reads** (`20` vs `1057 rd/s`), equal/better wake latency (`128/234 ms`), **`0.0%` fallback**, `SQLITE_BUSY = 0`, CPU not worse than `sqlite_poll`, `0.7 ms` write-tx p95, and `50.8 ms` p50 for a 100-agent `ABORT` fan-out.
     - **POSIX / Fallback (`sqlite_poll`):** Zero-dependency `PRAGMA data_version` on a pinned `*sql.Conn` (`500 ms` orchestrators / `1 s` workers; overridable via `config.json` `wake_backend`).
2. **`headless_resume` (`DORMANT` Clean-Detach Sessions Only):**
   - Triggered by the Elected Sweeper **only** when `status == "DORMANT"` and guarded by a durable single-shot `sweeper_jobs` idempotency key so a session is **never** double-resumed.
   - Harness dispatch validates `resume_handle.session_ref` strictly as `[A-Za-z0-9_-]{8,128}` (no shell interpolation, `exec` argv array + `stdin=DEVNULL`):
     - `claude-code`: `["claude", "-p", "--resume", session_ref, "--output-format", "json", "--", prompt]`
     - `antigravity-cli`: `["agy", "-p", "--resume", session_ref, "--output-format", "json", prompt]`
3. **`manual` (Fallback):** Excluded from idle Fast-Path routing.

### 8.3 Workspace Isolation, File Locks & Merge-Time Fencing

- **Worktree-Scoped Pre-Write Locks (`PreToolUse`):** Always call `lock_acquire(agent_id, worktree_root, paths[], ttl_ms=60000)` before file edits (`<1 ms` local SQLite write—no racy single-agent skip).
  - Scoped by `(worktree_root, normalized_repo_relative_path)` so parallel git worktrees never false-conflict while shared-tree editors catch every overlap.
  - **Advisory-with-Alert Semantics:** Re-entrant for the same `agent_id`. On write/write conflict with another agent, `lock_acquire` returns `conflict_holders[]` and immediately emits `CONFLICT_ALERT` (`URGENT`) to both agents. Auto-released on `status="DONE"` or `ttl_ms` expiry.
- **Git Worktrees & `job_verify_merge`:** For parallel multi-file jobs (`>= 2` concurrent writers), assign `workspace_mode = "worktree"`. On completion, the worker includes `merge_ref: {branch, head_sha}` in `job_update(COMPLETED)`. Before integrating any worker branch, the Lead Orchestrator **MUST** call `job_verify_merge(job_id, fencing_token, head_sha)` (checking `swarm.db` that `fencing_token` is still current and `head_sha` matches), guaranteeing **`0` merges from stale/fenced-out owners**.

### 8.4 Parent-Hosted Vendor Subagents (Workers)
- Every worker tool call passes `agent_id` explicitly (on Claude Code & Antigravity CLI, `PreToolUse`/`PostToolUse` hooks read native `agent_id` / `conversationId` automatically).
- The parent's MCP server/sentinel heartbeats on behalf of all active child workers (`parent_agent_id == parent`).
- On subagent completion (automated via Claude Code `Agent` `PostToolUse` `tool_response.agentId`, or parent call), the worker marks `status = "DONE"` and releases its file locks.
- `URGENT` items for a `DONE`/`OFFLINE` worker redirect to `parent_agent_id` in Stage 0.

---

## 9. Storage Layout, Config Defaults & Tool Surface

### 9.1 Storage Cascade (`Global → Project`)

```text
SWARM_GLOBAL_HOME (~/.config/swarmfeed/ or %APPDATA%\swarmfeed\)
├── config.json                   # Default classifier model, api_key_env, max_usd_per_hour, wake_backend
├── tags.json                     # Default controlled domain vocabulary
├── profiles/<profile>.json       # Optional reusable default roles per profile
└── ledger_priors.json            # Optional lightly weighted cross-project skill/calibration priors (n <= 4)

SWARM_HOME (<main-worktree>/.swarm/, 0700 perms, auto-added to <git-common-dir>/info/exclude)
├── swarm.db                      # SQLite WAL (PRAGMA user_version = schema_version)
├── config.json                   # Optional project overrides only
├── tags.json                     # Optional project tag extensions
├── profiles/<profile>.json       # Project-specific role overrides
├── blobs/<sha256>                # Content-addressed diffs/logs/patches (max 10 MB/blob; 7-day GC)
├── wake/<agent_id>/seq           # Created only when wake_backend == "per_agent_doorbell"
└── coordination_notes.jsonl      # Qualitative coordination lessons (max 100 entries FIFO)
```

#### Default `config.json` Values
```json
{
  "bid_deadline_ms": 15000,
  "claim_timeout_ms": 30000,
  "lease_heartbeat_ms": 15000,
  "lease_ttl_ms": 45000,
  "progress_timeout_tier1_ms": 600000,
  "progress_timeout_tier2_ms": 1200000,
  "max_concurrent_jobs": 2,
  "classifier_min_agents": 2,
  "max_usd_per_hour": 1.00,
  "wake_backend": "per_agent_doorbell (windows) | sqlite_poll (posix)",
  "wake_dormant_for_bids": true,
  "local_verbosity": "origin_only",
  "classifier_primary": { "provider": "anthropic", "model": "claude-haiku-low", "api_key_env": "ANTHROPIC_API_KEY", "input_usd_per_mtok": 0.25, "output_usd_per_mtok": 1.25 },
  "classifier_fallback": null,
  "test_command_patterns": ["pytest", "go test", "cargo test", "npm test", "vitest", "jest"]
}
```

- **Elected Sweeper & Durable `sweeper_jobs`:** Competed for strictly by long-lived MCP servers and Tier 2 sentinels (`10 s` TTL, `3 s` renew). Each sweeper task (Stage 1 batch, bid close, `DORMANT` wake) is a `sweeper_jobs` row with a `15 s` item lease and `max_attempts = 3` (after 3 failures → `DEAD_LETTER` + log alert).
- **`request_id` Idempotency:** Scoped per `agent_id` (or `session_id` where no `agent_id`), retained `24 h`; identical replay returns original response, mismatched payload returns `409 REQUEST_ID_CONFLICT`.

### 9.2 Complete Tool / CLI Surface (24 Primitives: 20 MCP+CLI, 4 CLI-Only)

| Group | # | Primitive | Surface | Purpose |
| :--- | :-: | :--- | :--- | :--- |
| **Bootstrap** | 1 | `install(clis[])` | **CLI-only** | One-time global setup: register MCP server, global `SKILL.md`, dormant hooks, `SWARM_GLOBAL_HOME` |
| | 2 | `init()` | **CLI-only** | Initialize `<main-worktree>/.swarm/`, `swarm.db`, and `<git-common-dir>/info/exclude` (zero git diff) |
| **Lifecycle** | 3 | `agent_register(profile_spec)` | MCP + CLI | Register orchestrator/worker; verify `schema_version`; return `agent_id`, `current_inbox_seq`, peers, `catchup_pack`, replayed `ORIGIN_RELAY` |
| | 4 | `agent_heartbeat(agent_id, status?, last_activity_at?, fingerprint_patch?, feedback[]?)` | MCP + CLI | Renew presence & `CONFIRMED` leases; clean leave (`DONE`) or clean detach (`DORMANT`); patch fingerprint; piggyback pull feedback |
| | 5 | `agent_set_role(agent_id, role_spec)` | MCP + CLI | Persist role (mapped to `tags.json`) or `undefined` and announce |
| | 6 | `agent_list(filters?)` | MCP + CLI | List agents (`ONLINE`, `DORMANT`), roles, capabilities, wake modes, capacity |
| **Jobs & Routing** | 7 | `job_submit(request_id, origin_profile, origin_session_id, origin_agent_id, prompt, intent_tags[], required_capabilities[]?, parent_job_id?, depends_on_job_ids[]?, options?)` | MCP + CLI | Idempotently submit root/child job (parallel or sequential pipeline); runs Pre-Bid + Solo/Cross-CLI Fast Path or Negotiation |
| | 8 | `job_bid(request_id, job_id, agent_id, bid)` | MCP + CLI | Submit single-round structured bid (`ACCEPT / ASSIST / DEFER / DECLINE`) |
| | 9 | `job_update(request_id, job_id, fencing_token, event, merge_ref?)` | MCP + CLI | Confirm `PROVISIONAL`→`CONFIRMED` (`CLAIMED`), or publish `MILESTONE`, `NEEDS_HUMAN_INPUT`, `COMPLETED`, `FAILED`, `ABORTED` |
| | 10 | `job_answer_question(request_id, question_id, answer, session_id)` | MCP + CLI | Atomically resolve `NEEDS_HUMAN_INPUT` from any CLI and wake waiting agent |
| | 11 | `job_handoff(request_id, job_id, fencing_token, reason, artifact_refs[]?, suggested_target?)` | MCP + CLI | Gracefully transfer an active job to a better-suited peer |
| | 12 | `job_attach(request_id, job_id, new_origin_profile, new_origin_session_id)` | MCP + CLI | Atomically transfer `ORIGIN_RELAY` for `job_id` and active children to caller's terminal |
| | 13 | `job_rate(request_id, job_id, score, note?)` | MCP + CLI | Override episode `outcome_score` (`/swarm rate`) and recompute decayed posteriors |
| | 14 | `job_verify_merge(job_id, fencing_token, head_sha)` | MCP + CLI | Verify `fencing_token` + `head_sha` before merging a worktree branch (`0` stale merges) |
| **Board & Feed** | 15 | `board_post(request_id, post)` | MCP + CLI | Idempotently publish a structured post; runs inline Stage 0 and queues durable Stage 1 work |
| | 16 | `board_edit(request_id, post_id, author_id, patch, material?)` | MCP + CLI | Edit post (`version++`); coalesces unread drafts or re-delivers on deterministic material change |
| | 17 | `feed_pull(agent_id, lane?, max_items?, ack_ids[]?, auto_ack?, feedback[]?)` | MCP + CLI | Pull ranked `K_max` items (or `ORIGIN_RELAY`/`URGENT`/`JOB_OFFER`); ack exact `inbox_id`s; piggyback utility feedback |
| | 18 | `board_search(agent_id, query?, filters?)` | MCP + CLI | Escape hatch over full board history (`thread_id`, `job_id`, `scope_files`, tags); logs deduplicated `LATE_DISCOVERY` |
| | 19 | `wait(agent_id, after_inbox_seq, timeout_s=0, cli_pid?)` | **CLI-only** | Persistent cursor-safe exit-on-event listener (`URGENT`/`JOB_OFFER`/`ORIGIN_RELAY` only; never `ROUTINE`). `timeout_s=0` (default) waits indefinitely until woken (`exit 0`), `DONE`/`session stop` or tracked parent CLI exit or signal (`status:"stopped"`, `exit 3`), or explicit timeout (`exit 2`); returns `AGENT_NOT_FOUND` (`exit 1`) if unregistered |
| | 20 | `session_start(profile, agent_id, cli_pid?)` | **CLI-only** | Persistent Tier 2 sentinel for timer heartbeats & sweeper eligibility |
| **Coordination & Blobs** | 21 | `lock_acquire(agent_id, worktree_root, paths[], ttl_ms?)` | MCP + CLI | Acquire worktree-scoped write lock in `PreToolUse`; emits `CONFLICT_ALERT` on write/write overlap |
| | 22 | `lock_release(agent_id, worktree_root, paths[])` | MCP + CLI | Release held write locks |
| | 23 | `blob_put(content, content_type?)` | MCP + CLI | Store content-addressed artifact (`blob:sha256:...`, max 10 MB) |
| | 24 | `blob_get(blob_ref)` | MCP + CLI | Retrieve stored artifact by `blob:sha256:...` reference |

---

## 10. Failure Modes, Edge Cases & Security Guardrails

| Failure Mode | Protocol Mitigation |
| :--- | :--- |
| **Unseen Fast-Path / remote award** | Starts `PROVISIONAL` (`30 s` `claim_timeout`), **never** renewed by adapter timer; expires cleanly and re-routes to next runner-up. |
| **Long build freezes model turn** | `CONFIRMED` lease renewed by adapter/sentinel timer (`15 s`/`45 s`). `progress_timeout` emits `JOB_STALLED` once without stealing files. |
| **Crash mid-job & stale disk writes** | Auto-reassignment **only** in `worktree` mode (guarded by `job_verify_merge`); shared tree enters `AWAITING_RECOVERY_CONFIRM` via `NEEDS_HUMAN_INPUT`. |
| **Hung process with `resume_handle`** | Missed heartbeat **always** → `OFFLINE` (never `DORMANT`); `headless_resume` runs only on explicit clean-detach `DORMANT` with single-shot idempotency key. |
| **Multi-lane / ranked pull ack wipeout** | Per-row `ack_ids[]` (never single-watermark ack); `inbox_seq` used strictly as `wait --after-seq` cursor. |
| **Split-brain claims / retry duplicates** | SQLite `BEGIN IMMEDIATE` `fencing_token` (`409`) + per-agent `request_id` (`24 h` retention, `409` on payload mismatch). |
| **Sweeper crash / poison-pill batch** | Long-lived processes only hold sweeper lease; durable `sweeper_jobs` (`15 s` lease, `max_attempts = 3` → `DEAD_LETTER`). |
| **Classifier prompt injection / storm** | Stage 1 `URGENT` requires Stage 0 structural backing (`active_files`/`watched_paths`/`dependencies`/`BLOCKED`) + `3 posts/min/author` cap; `max_usd_per_hour` degrades smoothly to Tier 2 $h(p, a)$. |
| **Critical update silently evicted** | `DECISION`, `CONTRACT_CHANGE`, and `global` items exempt from eviction; sticky trailer outside `K_max = 5`. |
| **Human ignores pending question** | Auto-capture matches only explicit options or `>`/`/answer` prefix; normal prompts launch new tasks cleanly. |

---

## 11. Quantitative SLOs, Observed Metrics & Verification Plan

### Hard SLO Targets
1. **Small-Task Fast Path (1–5 Agents):** Solo-Origin & Cross-CLI Solo overhead = **`0` classifier calls**, Pre-Bid p95 **`< 100 ms`** (Solo-Origin `< 50 ms`).
2. **Recall & Precision:** Planted critical-change recall at **consumption** (`DECISION`, `CONTRACT_CHANGE`, `global`) **$\ge 95\%$**—where for `global` structural-bypass posts, consumption means **surfaced** in `Items` or the sticky `CriticalTrailer` (explicitly noting the measured trade-off: `~19%` trailer precision at `~0.17` trailer items/pull, consuming `0` `K_max` slots); delivered `ROUTINE` (`K_max`) precision **$\ge 85\%$**; nudge-to-pull compliance **$\ge 85\%$**.
3. **Performance & Token Cost (at $N = 100$):** Async Stage 1 p95 **$< 1.5\text{ s}$**; **p50 $\le 12\text{k}$ input + $\le 1.2\text{k}$ output tokens/post** across all posts, with **bypass cap $\le 30\text{k}$ input + $\le 2.5\text{k}$ output** on `global`/tree-wide bypass; bounded globally by `max_usd_per_hour`. Bounded LLM negotiation **$\le 15\text{ s}$**.
4. **Reliability & Safety:** **`100%`** durable `ORIGIN_RELAY` delivery (per-row ack + `job_seq` replay); **`0` merges from stale/fenced-out owners** (`job_verify_merge`); **`0`** mid-thought routine injections.

### Observed Diagnostic Metrics (Phase 2)
Routine drop-rate curve across $N \in \{1, 3, 5, 20, 100\}$, **Tier 2 fallback fraction**, **`FYI` share**, and `sqlite_poll` vs. `per_agent_doorbell` Windows/POSIX idle CPU & wake latency at $N = 100$.

### Verification Status & 3-Phase Implementation Plan
- **Gate 0 (Complete):** Bidirectional idle wake (`agy` ↔ `claude` over SQLite WAL: `5.7 s` RT, `100 ms` WAL detection), Claude Code subagent hook attribution (`agent_id` + `tool_response.agentId`), Claude Code `headless_resume` (`954 ms`, `stdin=DEVNULL`), Antigravity `user_markdown` passive display, Windows Job Object sentinel constraint, and Fresh-Reader Audit all completed and folded into `SFP/0.3`.
- **Phase 1 — `swarm_core` + `swarmctl` (Go, `CGO_ENABLED=0`, `modernc.org/sqlite`) + Unit/State-Machine Tests:**
  All 24 primitives, `PROVISIONAL`→`CONFIRMED` timeout & re-route, per-row `ack_ids[]`, `inbox_seq`/`job_seq`, Solo/Cross-CLI fast paths, child-job DAG & failure propagation, `job_verify_merge`, Stage 0/1 guards, concrete $h(p,a)$, disjoint-batch $\delta_a$ convergence, `job_rate` replay recomputation, and `install`/`init` global-to-project cascade.
- **Phase 2 — 100-Agent Synthetic Swarm Simulation:** Multi-module & tightly coupled benchmarks at $N \in \{1, 3, 5, 20, 100, 150\}$, comparing `sqlite_poll` vs. `per_agent_doorbell` on Windows.
- **Phase 3 — Heterogeneous Multi-CLI E2E Tests:** Live multi-model tests across Claude Code + Antigravity CLI (+ additional CLIs): onboarding, Solo/Cross-CLI routing, 2–3 model `depends_on_job_ids` pipelines, `ORIGIN_RELAY`, safe pending-question round-trip, `DORMANT` `headless_resume`, parent-hosted subagents, worktree `job_verify_merge`, and emergent learning across 6+ tasks.

---

## Appendix A — Minimal Agent Bootstrap Quick-Card (Installed Globally as `SKILL.md`)

1. **On Start:** For first start, run `swarmctl up [--agent <id>] [--role "..."] [--tags ...] [--wait]` for 1-command bootstrap (idempotent `init` + auto-detect CLI harness/PID + `agent_register` — pass `--agent <id>` to rejoin an existing named identity + detached sentinel when a parent CLI is detected + optional indefinite `wait`; ready JSON on stderr, `WaitResult` JSON on stdout; exit `0=woken`, `2=timeout`, `3=stopped`), or via MCP call `agent_register` → `catchup_pack` → arm background `swarmctl wait --agent <agent_id> --after-seq <current_inbox_seq>`. `up --wait` is for first start only; after every wake event or unexpected exit, immediately re-arm with `swarmctl wait --agent <agent_id> --after-seq <latest_inbox_seq>` (never re-run `up --wait` after a wake, or events between wakes are skipped) unless explicitly instructed to stop listening or leave (`swarmctl session stop`). On `status: stopped` (exit `3`), do not re-arm for `session_stop` (re-register first if asked to rejoin); if `stop_reason` is `cli_exited` and you are still running, your CLI was restarted — run `swarmctl up --agent <agent_id>` then `swarmctl wait --agent <agent_id> --after-seq <last_seq>` unless told to leave.
2. **On Human Prompt:** Handle `/swarm` commands locally; capture option / `>` / `/answer` replies for pending questions via `job_answer_question`; for tasks, call `job_submit` (`request_id`, `origin_profile`, `origin_session_id`, `origin_agent_id`, `intent_tags`, `required_capabilities`). If you win solo, execute directly with zero board overhead and close with `job_update(COMPLETED)`.
3. **On Job Offer / Cross-CLI Award:** Submit one honest `job_bid` before the deadline (never loop politely). Confirm remote `PROVISIONAL` awards immediately with `job_update(CLAIMED)` within `30 s`. Chain 2–3 model workflows with `parent_job_id` + `depends_on_job_ids[]`.
4. **During Multi-Agent Execution:** Pass `agent_id` explicitly from subagents; use repo-relative paths; keep `fingerprint` current; acquire `lock_acquire` before editing shared files (use git worktrees + `job_verify_merge` for $\ge 2$ parallel writers); post concise updates (`CONTRACT_CHANGE`, `DECISION`, `FINDING`).
5. **Consuming Your "For You" Feed:** Ignore routine chatter mid-thought unless a verified `URGENT` interrupt arrives. At turn boundaries, when nudged, call `feed_pull(ack_ids=[...], feedback=[...])`. Use `board_search(agent_id, ...)` anytime you suspect missing context.
