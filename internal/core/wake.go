package core

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	WokenByEvent       = "event"
	WokenByDataVersion = "data_version"
	WokenByDoorbell    = "doorbell"
	WokenByFallback    = "fallback"
)

// WakeBackend abstracts wake notifications between sqlite_poll (Phase 1) and per_agent_doorbell (Phase 2).
// Per W1 & W2: Baseline is captured BEFORE fetchWakeableEvents on a pinned *sql.Conn so no wake is ever lost.
type WakeBackend interface {
	Name() string
	Notify(agentID string) error
	Baseline(ctx context.Context, conn *sql.Conn, agentID string, dbReads *int64) (int64, error)
	WaitChange(ctx context.Context, conn *sql.Conn, agentID string, baseline int64, pollInterval time.Duration, dbReads *int64) (wokenBy string, err error)
}

// SQLitePollWakeBackend polls PRAGMA data_version on a pinned *sql.Conn (W2).
type SQLitePollWakeBackend struct{}

func NewSQLitePollWakeBackend() *SQLitePollWakeBackend { return &SQLitePollWakeBackend{} }

func (w *SQLitePollWakeBackend) Name() string        { return "sqlite_poll" }
func (w *SQLitePollWakeBackend) Notify(string) error { return nil }

func (w *SQLitePollWakeBackend) Baseline(ctx context.Context, conn *sql.Conn, _ string, dbReads *int64) (int64, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	var dv int64
	if err := conn.QueryRowContext(context.Background(), "PRAGMA data_version;").Scan(&dv); err != nil {
		return 0, err
	}
	if dbReads != nil {
		*dbReads++
	}
	return dv, nil
}

func (w *SQLitePollWakeBackend) WaitChange(ctx context.Context, conn *sql.Conn, _ string, baseline int64, pollInterval time.Duration, dbReads *int64) (string, error) {
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			var dv int64
			if err := conn.QueryRowContext(context.Background(), "PRAGMA data_version;").Scan(&dv); err != nil {
				return "", err
			}
			if dbReads != nil {
				*dbReads++
			}
			if dv != baseline {
				return WokenByDataVersion, nil
			}
		}
	}
}

// DoorbellWakeBackend uses per-agent cue files SWARM_HOME/wake/<agent_id>/seq with W1 race-free Baseline() + 5s fallback.
type DoorbellWakeBackend struct {
	SwarmHome string
	Fallback  time.Duration // default 5s
	seq       atomic.Int64
	dirsReady sync.Map // agentID -> full cuePath once parent dir is created
}

func NewDoorbellWakeBackend(swarmHome string) *DoorbellWakeBackend {
	w := &DoorbellWakeBackend{SwarmHome: swarmHome, Fallback: 5 * time.Second}
	// Seed seq with a cryptographic 64-bit random value per process so concurrent writers don't align on seq & 31.
	var seedBuf [8]byte
	if _, err := rand.Read(seedBuf[:]); err == nil {
		w.seq.Store(int64(binary.LittleEndian.Uint64(seedBuf[:])))
	} else {
		w.seq.Store(int64(os.Getpid()) ^ time.Now().UnixNano())
	}
	return w
}

// NewDoorbellWakeBackendOrFallback probes SWARM_HOME/wake writability on first setup and falls back
// transparently to SQLitePollWakeBackend if the wake directory cannot be created or written.
// Once SWARM_HOME/wake already exists, skips creating/deleting a temp probe file on every CLI open
// (if permissions become read-only later, WaitChange's 5s fallback tick still delivers events within the claim window).
func NewDoorbellWakeBackendOrFallback(swarmHome string) WakeBackend {
	wakeDir := filepath.Join(swarmHome, "wake")
	if info, err := os.Stat(wakeDir); err == nil && info.IsDir() {
		return NewDoorbellWakeBackend(swarmHome)
	}
	if err := os.MkdirAll(wakeDir, 0o700); err != nil {
		return NewSQLitePollWakeBackend()
	}
	probe := filepath.Join(wakeDir, fmt.Sprintf(".probe-%d-%d", os.Getpid(), time.Now().UnixNano()))
	if err := os.WriteFile(probe, []byte("1"), 0o600); err != nil {
		return NewSQLitePollWakeBackend()
	}
	_ = os.Remove(probe)
	return NewDoorbellWakeBackend(swarmHome)
}

func (w *DoorbellWakeBackend) Name() string { return "per_agent_doorbell" }

func (w *DoorbellWakeBackend) cuePath(agentID string) string {
	return filepath.Join(w.SwarmHome, "wake", sanitizeFilename(agentID), "seq")
}

// Notify writes the per-agent cue file with 1 hot-path syscall (no MkdirAll or pre/post Stat after first notify).
// A fixed 16-hex header + (seq & 31) trailing spaces guarantees distinct file Size on any 32 consecutive writes
// within the same coarse NTFS mtime tick, so statStamp() always advances without os.Stat/os.Chtimes.
func (w *DoorbellWakeBackend) Notify(agentID string) error {
	if agentID == "" {
		return nil
	}
	var p string
	if cached, ok := w.dirsReady.Load(agentID); ok {
		p = cached.(string)
	} else {
		p = w.cuePath(agentID)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			return err
		}
		w.dirsReady.Store(agentID, p)
	}
	n := w.seq.Add(1)
	pad := int(n & 31)
	payload := fmt.Sprintf("%016x%s", uint64(n), strings.Repeat(" ", pad))
	if err := os.WriteFile(p, []byte(payload), 0o600); err != nil {
		if os.IsNotExist(err) {
			// Directory may have been removed externally; recreate once and retry.
			w.dirsReady.Delete(agentID)
			if mkErr := os.MkdirAll(filepath.Dir(p), 0o700); mkErr != nil {
				return mkErr
			}
			w.dirsReady.Store(agentID, p)
			return os.WriteFile(p, []byte(payload), 0o600)
		}
		return err
	}
	return nil
}

func (w *DoorbellWakeBackend) statStamp(agentID string) int64 {
	info, err := os.Stat(w.cuePath(agentID))
	if err != nil {
		return 0
	}
	return info.ModTime().UnixNano() ^ (info.Size() << 48)
}

func (w *DoorbellWakeBackend) Baseline(_ context.Context, _ *sql.Conn, agentID string, _ *int64) (int64, error) {
	return w.statStamp(agentID), nil
}

func (w *DoorbellWakeBackend) WaitChange(ctx context.Context, conn *sql.Conn, agentID string, baseline int64, pollInterval time.Duration, dbReads *int64) (string, error) {
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	fbDur := w.Fallback
	if fbDur <= 0 {
		fbDur = 5 * time.Second
	}
	// Immediate post-baseline check in case Notify arrived during fetchWakeableEvents.
	if w.statStamp(agentID) != baseline {
		return WokenByDoorbell, nil
	}
	ticker := time.NewTicker(pollInterval)
	fallback := time.NewTicker(fbDur)
	defer ticker.Stop()
	defer fallback.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
			if w.statStamp(agentID) != baseline {
				return WokenByDoorbell, nil
			}
		case <-fallback.C:
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			// B4: Re-check doorbell statStamp first so aligned 250ms/5s tickers never misattribute a real doorbell wake to fallback!
			if w.statStamp(agentID) != baseline {
				return WokenByDoorbell, nil
			}
			// Return directly so Store.Wait performs a single fetchWakeableEventsConn read (no redundant PRAGMA).
			return WokenByFallback, nil
		}
	}
}

type WaitResult struct {
	Status      string      `json:"status"` // woken | timeout | stopped
	StopReason  string      `json:"stop_reason,omitempty"`
	AgentID     string      `json:"agent_id"`
	LatestSeq   int64       `json:"latest_inbox_seq"`
	Events      []InboxItem `json:"events,omitempty"`
	WakeBackend string      `json:"wake_backend"`
	WokenBy     string      `json:"woken_by,omitempty"` // event | data_version | doorbell | fallback
	DBReads     int64       `json:"db_reads"`
}

// WaitOptions configures Store.WaitWithOptions.
type WaitOptions struct {
	AgentID          string
	AfterSeq         int64
	Timeout          time.Duration // <= 0 waits indefinitely until event, session stop, CLI exit, or signal
	PollInterval     time.Duration
	CLIPID           int                                   // optional explicit parent CLI PID to watch (overrides DB cli_pid if > 0)
	CLIStartedAtNS   int64                                 // optional creation timestamp for CLIPID; resolved via OS when 0
	CLICheckInterval time.Duration                         // optional liveness check interval while waiting (default 2s)
	ProcAliveFn      func(pid int, startedAtNS int64) bool // optional liveness check override for tests (defaults to ProcessAlive)
}

const defaultWaitCLICheckInterval = 2 * time.Second

// Wait implements SFP/0.3 §8.2 & §9.2 #19 (CLI-only wait_loop) with W1 (Baseline before fetch),
// W2 (pinned *sql.Conn), W3 (WokenBy + DBReads accounting), and W4 (waitCtx propagation).
// When timeout <= 0, Wait listens indefinitely until a wakeable event arrives, the agent is marked
// DONE (via session stop / agent_heartbeat), the agent's tracked parent CLI exits, or ctx is canceled.
// Wakes ONLY on URGENT, JOB_OFFER, or ORIGIN_RELAY (NEVER ROUTINE!). Does NOT auto-ack.
func (s *Store) Wait(ctx context.Context, agentID string, afterSeq int64, timeout time.Duration, pollInterval time.Duration) (*WaitResult, error) {
	return s.WaitWithOptions(ctx, WaitOptions{
		AgentID:      agentID,
		AfterSeq:     afterSeq,
		Timeout:      timeout,
		PollInterval: pollInterval,
	})
}

// WaitWithOptions implements Store.Wait with optional explicit parent CLI PID tracking.
func (s *Store) WaitWithOptions(ctx context.Context, opts WaitOptions) (*WaitResult, error) {
	agentID := opts.AgentID
	afterSeq := opts.AfterSeq
	timeout := opts.Timeout
	pollInterval := opts.PollInterval

	if agentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	procAlive := opts.ProcAliveFn
	if procAlive == nil {
		procAlive = ProcessAlive
	}
	cliCheckInterval := opts.CLICheckInterval
	if cliCheckInterval <= 0 {
		cliCheckInterval = defaultWaitCLICheckInterval
	}

	var (
		explicitCLIPID     = opts.CLIPID
		explicitCLIStartNS = opts.CLIStartedAtNS
		explicitCLIDead    bool
	)
	if explicitCLIPID > 0 && explicitCLIStartNS <= 0 {
		if st, err := ProcessStartTimeNS(explicitCLIPID); err == nil && st > 0 {
			explicitCLIStartNS = st
		} else {
			explicitCLIDead = true
		}
	}

	var (
		waitCtx context.Context
		cancel  context.CancelFunc
	)
	if timeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
	} else {
		waitCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	var dbReads int64
	canceledResult := func() *WaitResult {
		if ctx.Err() != nil {
			return &WaitResult{
				Status:      "stopped",
				StopReason:  "signal",
				AgentID:     agentID,
				LatestSeq:   afterSeq,
				WakeBackend: s.Wake.Name(),
				DBReads:     dbReads,
			}
		}
		return &WaitResult{
			Status:      "timeout",
			AgentID:     agentID,
			LatestSeq:   afterSeq,
			WakeBackend: s.Wake.Name(),
			DBReads:     dbReads,
		}
	}

	// W2: Pin one dedicated *sql.Conn for the life of Wait so PRAGMA data_version is reliable.
	conn, err := s.DB.Conn(waitCtx)
	if err != nil {
		if waitCtx.Err() != nil {
			return canceledResult(), nil
		}
		return nil, err
	}
	defer conn.Close()

	lastWokenBy := WokenByEvent

	for {
		// W1: Capture backend baseline BEFORE fetchWakeableEvents on every iteration!
		baseline, err := s.Wake.Baseline(waitCtx, conn, agentID, &dbReads)
		if err != nil {
			if waitCtx.Err() != nil {
				return canceledResult(), nil
			}
			return nil, err
		}

		events, maxSeq, err := fetchWakeableEventsConn(waitCtx, conn, agentID, afterSeq, &dbReads)
		if err != nil {
			if waitCtx.Err() != nil {
				return canceledResult(), nil
			}
			return nil, err
		}
		if len(events) > 0 {
			return &WaitResult{
				Status:      "woken",
				AgentID:     agentID,
				LatestSeq:   maxSeq,
				Events:      events,
				WakeBackend: s.Wake.Name(),
				WokenBy:     lastWokenBy,
				DBReads:     dbReads,
			}, nil
		}

		state, err := checkAgentWaitStateConn(waitCtx, conn, agentID, &dbReads)
		if err != nil {
			if waitCtx.Err() != nil {
				return canceledResult(), nil
			}
			return nil, err
		}
		if state.Status == StatusDone {
			return &WaitResult{
				Status:      "stopped",
				StopReason:  "session_stop",
				AgentID:     agentID,
				LatestSeq:   afterSeq,
				WakeBackend: s.Wake.Name(),
				WokenBy:     lastWokenBy,
				DBReads:     dbReads,
			}, nil
		}

		var (
			trackPID     int
			trackStartNS int64
			cliDead      bool
		)
		if explicitCLIPID > 0 {
			trackPID = explicitCLIPID
			trackStartNS = explicitCLIStartNS
			cliDead = explicitCLIDead || !procAlive(trackPID, trackStartNS)
		} else if state.CLIPID > 0 && state.CLIStartedAtNS > 0 {
			// Only act on DB cli_pid when both PID and creation timestamp are recorded (protects PID reuse and untracked CLIs).
			trackPID = state.CLIPID
			trackStartNS = state.CLIStartedAtNS
			cliDead = !procAlive(trackPID, trackStartNS)
		}
		if cliDead {
			return &WaitResult{
				Status:      "stopped",
				StopReason:  "cli_exited",
				AgentID:     agentID,
				LatestSeq:   afterSeq,
				WakeBackend: s.Wake.Name(),
				WokenBy:     lastWokenBy,
				DBReads:     dbReads,
			}, nil
		}

		iterCtx := waitCtx
		var (
			iterCancel  context.CancelFunc
			watcherStop chan struct{}
			watcherDone chan struct{}
		)
		if trackPID > 0 && trackStartNS > 0 {
			iterCtx, iterCancel = context.WithCancel(waitCtx)
			watcherStop = make(chan struct{})
			watcherDone = make(chan struct{})
			go func(pid int, startNS int64) {
				defer close(watcherDone)
				t := time.NewTicker(cliCheckInterval)
				defer t.Stop()
				for {
					select {
					case <-watcherStop:
						return
					case <-iterCtx.Done():
						return
					case <-t.C:
						if !procAlive(pid, startNS) {
							iterCancel()
							return
						}
					}
				}
			}(trackPID, trackStartNS)
		}

		wokenBy, err := s.Wake.WaitChange(iterCtx, conn, agentID, baseline, pollInterval, &dbReads)
		if watcherStop != nil {
			close(watcherStop)
			iterCancel()
			<-watcherDone
		}
		if err != nil {
			if waitCtx.Err() != nil {
				return canceledResult(), nil
			}
			// iterCtx was canceled by the tracked-CLI watcher; re-loop to check unread events and confirm DB/CLI state.
			if iterCtx.Err() != nil {
				continue
			}
			return nil, fmt.Errorf("wait error: %w", err)
		}
		lastWokenBy = wokenBy
	}
}

type agentWaitState struct {
	Status         string
	CLIPID         int
	CLIStartedAtNS int64
}

func checkAgentWaitStateConn(ctx context.Context, conn *sql.Conn, agentID string, dbReads *int64) (agentWaitState, error) {
	if ctx.Err() != nil {
		return agentWaitState{}, ctx.Err()
	}
	var st agentWaitState
	err := conn.QueryRowContext(context.Background(),
		`SELECT status, cli_pid, cli_started_at_ns FROM agents WHERE agent_id = ?`, agentID).
		Scan(&st.Status, &st.CLIPID, &st.CLIStartedAtNS)
	if dbReads != nil {
		*dbReads++
	}
	if err == sql.ErrNoRows {
		return agentWaitState{}, NewProtoErr(404, "AGENT_NOT_FOUND", fmt.Sprintf("agent %q not found", agentID))
	}
	if err != nil {
		return agentWaitState{}, err
	}
	return st, nil
}

func fetchWakeableEventsConn(ctx context.Context, conn *sql.Conn, agentID string, afterSeq int64, dbReads *int64) ([]InboxItem, int64, error) {
	if ctx.Err() != nil {
		return nil, afterSeq, ctx.Err()
	}
	rows, err := conn.QueryContext(context.Background(),
		`SELECT inbox_id, inbox_seq, recipient_id, lane, post_id, post_version,
		        job_id, job_seq, question_id, event_type, relevance, action_hint,
		        reason, summary, body, options_json, critical, delivery_mode, delivered_at, acked_at, created_at, expires_at
		 FROM inbox_items
		 WHERE recipient_id = ? AND inbox_seq > ? AND acked_at = '' AND lane IN (?, ?, ?)
		 ORDER BY inbox_seq ASC`,
		agentID, afterSeq, LaneUrgent, LaneJobOffer, LaneOriginRelay)
	if err != nil {
		return nil, afterSeq, err
	}
	defer rows.Close()
	if dbReads != nil {
		*dbReads++
	}

	var items []InboxItem
	maxSeq := afterSeq
	for rows.Next() {
		it, err := scanInboxItem(rows)
		if err != nil {
			return nil, maxSeq, err
		}
		if it.InboxSeq > maxSeq {
			maxSeq = it.InboxSeq
		}
		items = append(items, it)
	}
	return items, maxSeq, rows.Err()
}
