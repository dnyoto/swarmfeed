package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type LockConflict struct {
	Path          string `json:"path"`
	HolderAgentID string `json:"holder_agent_id"`
	ExpiresAt     string `json:"expires_at"`
}

type LockAcquireResult struct {
	Acquired        []string       `json:"acquired"`
	ConflictHolders []LockConflict `json:"conflict_holders,omitempty"`
	ExpiresAt       string         `json:"expires_at"`
}

func normalizeWorktreeRoot(wt string) string {
	wt = strings.TrimSpace(wt)
	if wt == "" {
		return "default"
	}
	wt = filepath.ToSlash(filepath.Clean(wt))
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.ToLower(wt)
	}
	return wt
}

// LockAcquire implements SFP/0.3 §8.3: worktree-scoped, re-entrant, advisory-with-alert write locks.
func (s *Store) LockAcquire(ctx context.Context, agentID, worktreeRoot string, paths []string, ttlMs int) (*LockAcquireResult, error) {
	if agentID == "" {
		return nil, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	if ttlMs <= 0 {
		ttlMs = DefaultLockTTLMs
	}
	wt := normalizeWorktreeRoot(worktreeRoot)
	now := s.Now()
	nowStr := FormatTime(now)
	expStr := FormatTime(now.Add(time.Duration(ttlMs) * time.Millisecond))

	res := &LockAcquireResult{ExpiresAt: expStr}
	var wakeAgents []string

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		// Prune expired locks lazily.
		_, _ = conn.ExecContext(ctx, "DELETE FROM file_locks WHERE expires_at <= ?", nowStr)

		for _, raw := range paths {
			norm := NormalizeRepoPath(raw)
			if norm == "" {
				continue
			}
			key := NormalizeConflictKey(norm)

			var holder, exp string
			err := conn.QueryRowContext(ctx,
				"SELECT holder_agent_id, expires_at FROM file_locks WHERE worktree_root = ? AND conflict_key = ?",
				wt, key).Scan(&holder, &exp)

			if errors.Is(err, sql.ErrNoRows) || holder == agentID {
				// Acquire or re-entrantly renew.
				_, err = conn.ExecContext(ctx,
					`INSERT INTO file_locks (worktree_root, conflict_key, repo_path, holder_agent_id, expires_at, created_at)
					 VALUES (?, ?, ?, ?, ?, ?)
					 ON CONFLICT(worktree_root, conflict_key) DO UPDATE SET expires_at = excluded.expires_at, repo_path = excluded.repo_path`,
					wt, key, norm, agentID, expStr, nowStr)
				if err != nil {
					return err
				}
				res.Acquired = append(res.Acquired, norm)
				continue
			}
			if err != nil {
				return err
			}

			// Write/write conflict with another agent! Emit URGENT CONFLICT_ALERT to both.
			res.ConflictHolders = append(res.ConflictHolders, LockConflict{
				Path:          norm,
				HolderAgentID: holder,
				ExpiresAt:     exp,
			})
			summary := fmt.Sprintf("Write conflict on %s between %s and %s", norm, agentID, holder)
			body := fmt.Sprintf("Both %s and %s declared write intent on %s in worktree %s (lock held by %s until %s).",
				agentID, holder, norm, wt, holder, exp)
			for _, recipient := range []string{agentID, holder} {
				if err := s.enqueueInboxTx(ctx, conn, InboxItem{
					RecipientID: recipient,
					Lane:        LaneUrgent,
					EventType:   KindConflictAlert,
					Relevance:   1.0,
					ActionHint:  ActionStopDuplicate,
					Reason:      fmt.Sprintf("Overlapping write lock on %s", norm),
					Summary:     summary,
					Body:        body,
					Critical:    true,
				}); err != nil {
					return err
				}
				wakeAgents = append(wakeAgents, recipient)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, a := range wakeAgents {
		_ = s.Wake.Notify(a)
	}
	return res, nil
}

// LockRelease releases held write locks for agentID in worktreeRoot (if paths empty, releases all held by agentID).
func (s *Store) LockRelease(ctx context.Context, agentID, worktreeRoot string, paths []string) (int, error) {
	if agentID == "" {
		return 0, NewProtoErr(400, "INVALID_ARGUMENT", "agent_id is required")
	}
	wt := normalizeWorktreeRoot(worktreeRoot)
	var released int
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if len(paths) == 0 {
			r, err := conn.ExecContext(ctx, "DELETE FROM file_locks WHERE holder_agent_id = ?", agentID)
			if err != nil {
				return err
			}
			n, _ := r.RowsAffected()
			released = int(n)
			return nil
		}
		for _, raw := range paths {
			key := NormalizeConflictKey(raw)
			if key == "" {
				continue
			}
			r, err := conn.ExecContext(ctx,
				"DELETE FROM file_locks WHERE holder_agent_id = ? AND worktree_root = ? AND conflict_key = ?",
				agentID, wt, key)
			if err != nil {
				return err
			}
			n, _ := r.RowsAffected()
			released += int(n)
		}
		return nil
	})
	return released, err
}

func releaseAllLocksTx(ctx context.Context, conn *sql.Conn, agentID string) error {
	_, err := conn.ExecContext(ctx, "DELETE FROM file_locks WHERE holder_agent_id = ?", agentID)
	return err
}
