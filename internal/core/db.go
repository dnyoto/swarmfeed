package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// Store is the primary swarm_core handle backed by SQLite WAL.
type Store struct {
	SwarmHome       string
	DBPath          string
	DB              *sql.DB
	Cfg             Config
	Tags            TagVocabulary
	Classifier      FastClassifier
	Wake            WakeBackend
	Now             func() time.Time // injectable clock for deterministic Phase 1 tests
	ReadOnly        bool
	DBSchemaVersion int
	MigrationNeeded bool

	rngMu sync.Mutex
	rng   *rand.Rand
}

type OpenOptions struct {
	SwarmHome  string
	StartDir   string
	AutoInit   bool
	ReadOnly   bool
	Classifier FastClassifier
	Now        func() time.Time
	Seed       uint64
}

func Open(opts OpenOptions) (*Store, error) {
	swarmHome := opts.SwarmHome
	var commonDir string
	var err error
	if swarmHome == "" {
		swarmHome, commonDir, err = ResolveSwarmHome(opts.StartDir)
		if err != nil {
			return nil, err
		}
	}
	if opts.AutoInit {
		if _, err := os.Stat(swarmHome); os.IsNotExist(err) {
			if err := os.MkdirAll(swarmHome, 0o700); err != nil {
				return nil, err
			}
		}
		for _, sub := range []string{"profiles", "blobs"} {
			_ = os.MkdirAll(filepath.Join(swarmHome, sub), 0o700)
		}
		if commonDir != "" {
			_ = EnsureGitExclude(commonDir)
		}
	}

	dbPath := filepath.Join(swarmHome, "swarm.db")
	var dsn string
	escapedDB := escapeSQLiteURIPath(filepath.ToSlash(dbPath))
	if opts.ReadOnly {
		if _, err := os.Stat(dbPath); err != nil {
			return nil, fmt.Errorf("open sqlite read-only: %w", err)
		}
		dsn = fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(ON)", escapedDB)
	} else {
		dsn = fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)", escapedDB)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// SQLite WAL works best with 1 writer connection per process; concurrent readers share cleanly.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)

	var dbSchemaVer int
	var migNeeded bool
	if opts.ReadOnly {
		if err := db.QueryRow("PRAGMA user_version;").Scan(&dbSchemaVer); err != nil {
			_ = db.Close()
			return nil, err
		}
		if dbSchemaVer > SchemaVersion {
			_ = db.Close()
			return nil, NewProtoErr(409, "SCHEMA_VERSION_TOO_NEW",
				fmt.Sprintf("database schema_version=%d is newer than binary schema_version=%d; please upgrade swarmctl", dbSchemaVer, SchemaVersion))
		}
		migNeeded = dbSchemaVer < SchemaVersion
	} else {
		if err := applyPragmas(db); err != nil {
			_ = db.Close()
			return nil, err
		}
		if err := ensureSchema(db, dbPath); err != nil {
			_ = db.Close()
			return nil, err
		}
		dbSchemaVer = SchemaVersion
		_ = RegisterSwarmHome(dbPath)
	}

	cfg, err := LoadConfig(swarmHome)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	tags, err := LoadTags(swarmHome)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	nowFn := opts.Now
	if nowFn == nil {
		nowFn = NowUTC
	}
	seed := opts.Seed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	s := &Store{
		SwarmHome:       swarmHome,
		DBPath:          dbPath,
		DB:              db,
		Cfg:             cfg,
		Tags:            tags,
		Classifier:      opts.Classifier,
		Now:             nowFn,
		ReadOnly:        opts.ReadOnly,
		DBSchemaVersion: dbSchemaVer,
		MigrationNeeded: migNeeded,
		rng:             rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
	}
	if s.Classifier == nil {
		s.Classifier = NewHTTPClassifier(cfg)
	}
	if opts.ReadOnly {
		s.Wake = NewSQLitePollWakeBackend()
	} else if cfg.WakeBackend == "per_agent_doorbell" {
		wb := NewDoorbellWakeBackendOrFallback(swarmHome)
		if db, ok := wb.(*DoorbellWakeBackend); ok && cfg.DoorbellFallbackMs > 0 {
			db.Fallback = time.Duration(cfg.DoorbellFallbackMs) * time.Millisecond
		}
		s.Wake = wb
	} else {
		s.Wake = NewSQLitePollWakeBackend()
	}
	return s, nil
}

func (s *Store) Close() error {
	if s.DB != nil {
		return s.DB.Close()
	}
	return nil
}

func applyPragmas(db *sql.DB) error {
	for _, q := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA foreign_keys=ON;",
	} {
		if _, err := db.Exec(q); err != nil {
			return fmt.Errorf("pragma %s: %w", q, err)
		}
	}
	return nil
}

func ensureSchema(db *sql.DB, dbPath string) error {
	var curVersion int
	if err := db.QueryRow("PRAGMA user_version;").Scan(&curVersion); err != nil {
		return err
	}
	if curVersion > SchemaVersion {
		return NewProtoErr(409, "SCHEMA_VERSION_TOO_NEW",
			fmt.Sprintf("database schema_version=%d is newer than binary schema_version=%d; please upgrade swarmctl", curVersion, SchemaVersion))
	}
	if curVersion == SchemaVersion {
		return nil
	}
	// P4: Create a transactionally consistent WAL-safe backup via VACUUM INTO before forward migration;
	// abort migration immediately if the backup fails (never silently discard errors!).
	if curVersion > 0 {
		bakPath := fmt.Sprintf("%s.bak.v%d", dbPath, curVersion)
		tmpBak := bakPath + ".tmp"
		_ = os.Remove(tmpBak)
		if _, err := db.Exec("VACUUM INTO ?;", filepath.ToSlash(tmpBak)); err != nil {
			_ = os.Remove(tmpBak)
			return fmt.Errorf("backup before migration v%d->v%d failed: %w", curVersion, SchemaVersion, err)
		}
		_ = os.Remove(bakPath)
		if err := os.Rename(tmpBak, bakPath); err != nil {
			_ = os.Remove(tmpBak)
			return fmt.Errorf("finalize backup %s failed: %w", bakPath, err)
		}
	}

	conn, err := db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE;"); err != nil {
		return err
	}
	rollback := true
	defer func() {
		if rollback {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK;")
		}
	}()

	// Re-check inside exclusive transaction.
	if err := conn.QueryRowContext(context.Background(), "PRAGMA user_version;").Scan(&curVersion); err != nil {
		return err
	}
	if curVersion > SchemaVersion {
		return NewProtoErr(409, "SCHEMA_VERSION_TOO_NEW",
			fmt.Sprintf("database schema_version=%d is newer than binary schema_version=%d", curVersion, SchemaVersion))
	}
	if curVersion == 0 {
		if _, err := conn.ExecContext(context.Background(), schemaV1SQL); err != nil {
			return fmt.Errorf("apply schema v%d: %w", SchemaVersion, err)
		}
		if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("PRAGMA user_version = %d;", SchemaVersion)); err != nil {
			return err
		}
	} else {
		if curVersion < 2 {
			// B3 & F2: Forward migration v1 -> v2 (posts.material_version, classifier_usage.post_version, inbox_items.delivery_mode).
			if err := addColumnIfMissingTx(context.Background(), conn, "posts", "material_version", "INTEGER NOT NULL DEFAULT 1"); err != nil {
				return fmt.Errorf("migrate v1->v2 posts.material_version: %w", err)
			}
			if err := addColumnIfMissingTx(context.Background(), conn, "classifier_usage", "post_version", "INTEGER NOT NULL DEFAULT 1"); err != nil {
				return fmt.Errorf("migrate v1->v2 classifier_usage.post_version: %w", err)
			}
			if err := addColumnIfMissingTx(context.Background(), conn, "inbox_items", "delivery_mode", "TEXT NOT NULL DEFAULT ''"); err != nil {
				return fmt.Errorf("migrate v1->v2 inbox_items.delivery_mode: %w", err)
			}
		}
		if curVersion < 3 {
			// Crash recovery & process liveness migration v2 -> v3.
			for _, col := range []struct{ table, name, def string }{
				{"agents", "cli_pid", "INTEGER NOT NULL DEFAULT 0"},
				{"agents", "cli_started_at_ns", "INTEGER NOT NULL DEFAULT 0"},
				{"agents", "sentinel_pid", "INTEGER NOT NULL DEFAULT 0"},
				{"agents", "sentinel_started_at_ns", "INTEGER NOT NULL DEFAULT 0"},
				{"agents", "logon_session_id", "TEXT NOT NULL DEFAULT ''"},
				{"agents", "shutdown_reason", "TEXT NOT NULL DEFAULT ''"},
				{"agents", "session_ref_source", "TEXT NOT NULL DEFAULT ''"},
				{"sweeper_lease", "recovery_grace_until", "TEXT NOT NULL DEFAULT ''"},
			} {
				if err := addColumnIfMissingTx(context.Background(), conn, col.table, col.name, col.def); err != nil {
					return fmt.Errorf("migrate v2->v3 %s.%s: %w", col.table, col.name, err)
				}
			}
			if _, err := conn.ExecContext(context.Background(), recoveryLaunchesTableSQL); err != nil {
				return fmt.Errorf("migrate v2->v3 recovery_launches: %w", err)
			}
		}
		if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("PRAGMA user_version = %d;", SchemaVersion)); err != nil {
			return err
		}
	}
	if _, err := conn.ExecContext(context.Background(), "COMMIT;"); err != nil {
		return err
	}
	rollback = false
	return nil
}

func addColumnIfMissingTx(ctx context.Context, conn *sql.Conn, table, col, def string) error {
	rows, err := conn.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s);", table))
	if err != nil {
		return err
	}
	found := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk) == nil && name == col {
			found = true
		}
	}
	rows.Close()
	if found {
		return nil
	}
	_, err = conn.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s;", table, col, def))
	return err
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

// withReadConn acquires a read-only SQLite connection without taking a write lock (safe on mode=ro DBs).
func (s *Store) withReadConn(ctx context.Context, fn func(conn *sql.Conn) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(conn)
}

// withImmediateTx executes fn inside a SQLite BEGIN IMMEDIATE transaction with retry on SQLITE_BUSY.
func (s *Store) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	for attempt := 0; attempt < 8; attempt++ {
		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE;"); err != nil {
			if isSQLiteBusy(err) && attempt < 7 {
				time.Sleep(time.Duration(10*(attempt+1)) * time.Millisecond)
				continue
			}
			return err
		}
		err = fn(conn)
		if err != nil {
			_, _ = conn.ExecContext(ctx, "ROLLBACK;")
			if isSQLiteBusy(err) && attempt < 7 {
				time.Sleep(time.Duration(10*(attempt+1)) * time.Millisecond)
				continue
			}
			return err
		}
		if _, err := conn.ExecContext(ctx, "COMMIT;"); err != nil {
			_, _ = conn.ExecContext(ctx, "ROLLBACK;")
			if isSQLiteBusy(err) && attempt < 7 {
				time.Sleep(time.Duration(10*(attempt+1)) * time.Millisecond)
				continue
			}
			return err
		}
		return nil
	}
	return errors.New("sqlite busy retries exhausted")
}

func isSQLiteBusy(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_BUSY") || strings.Contains(msg, "database is locked")
}

// Idempotency helper inside a BEGIN IMMEDIATE transaction.
func payloadHash(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (s *Store) checkIdempotencyTx(ctx context.Context, conn *sql.Conn, scopeKey, requestID, hash string) (cachedJSON string, found bool, err error) {
	if requestID == "" {
		return "", false, nil
	}
	// Prune stale >24h rows lazily for this scope.
	cutoff := FormatTime(s.Now().Add(-24 * time.Hour))
	_, _ = conn.ExecContext(ctx, "DELETE FROM idempotency WHERE created_at < ?", cutoff)

	var storedHash, resp string
	err = conn.QueryRowContext(ctx,
		"SELECT payload_hash, response_json FROM idempotency WHERE scope_key = ? AND request_id = ?",
		scopeKey, requestID).Scan(&storedHash, &resp)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if storedHash != hash {
		return "", false, NewProtoErr(409, "REQUEST_ID_CONFLICT",
			fmt.Sprintf("request_id %q already used with different payload", requestID))
	}
	return resp, true, nil
}

func (s *Store) saveIdempotencyTx(ctx context.Context, conn *sql.Conn, scopeKey, requestID, hash string, resp any) error {
	if requestID == "" {
		return nil
	}
	b, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx,
		`INSERT OR REPLACE INTO idempotency (scope_key, request_id, payload_hash, response_json, created_at)
		 VALUES (?, ?, ?, ?, ?)`,
		scopeKey, requestID, hash, string(b), FormatTime(s.Now()))
	return err
}

// nextInboxSeqTx atomically increments and returns the recipient's monotonic inbox_seq.
func nextInboxSeqTx(ctx context.Context, conn *sql.Conn, recipientID string) (int64, error) {
	_, err := conn.ExecContext(ctx,
		`INSERT INTO agent_seq_counters (agent_id, next_inbox_seq) VALUES (?, 1)
		 ON CONFLICT(agent_id) DO UPDATE SET next_inbox_seq = next_inbox_seq + 1`,
		recipientID)
	if err != nil {
		return 0, err
	}
	var seq int64
	err = conn.QueryRowContext(ctx, "SELECT next_inbox_seq FROM agent_seq_counters WHERE agent_id = ?", recipientID).Scan(&seq)
	return seq, err
}

func currentInboxSeqTx(ctx context.Context, conn *sql.Conn, recipientID string) (int64, error) {
	var seq int64
	err := conn.QueryRowContext(ctx, "SELECT next_inbox_seq FROM agent_seq_counters WHERE agent_id = ?", recipientID).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

// nextJobSeqTx atomically increments and returns a job's monotonic job_seq.
func nextJobSeqTx(ctx context.Context, conn *sql.Conn, jobID string) (int64, error) {
	_, err := conn.ExecContext(ctx, "UPDATE jobs SET next_job_seq = next_job_seq + 1 WHERE job_id = ?", jobID)
	if err != nil {
		return 0, err
	}
	var seq int64
	err = conn.QueryRowContext(ctx, "SELECT next_job_seq FROM jobs WHERE job_id = ?", jobID).Scan(&seq)
	return seq, err
}

const schemaV1SQL = `
CREATE TABLE IF NOT EXISTS agents (
	agent_id TEXT PRIMARY KEY,
	profile TEXT NOT NULL,
	session_id TEXT NOT NULL,
	agent_tier TEXT NOT NULL,
	parent_agent_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL,
	trust_tier TEXT NOT NULL DEFAULT 'standard',
	workspace_root TEXT NOT NULL DEFAULT '',
	model_json TEXT NOT NULL,
	cli_harness TEXT NOT NULL,
	wake_mode TEXT NOT NULL,
	resume_handle_json TEXT NOT NULL DEFAULT '',
	session_ref_source TEXT NOT NULL DEFAULT '',
	cli_pid INTEGER NOT NULL DEFAULT 0,
	cli_started_at_ns INTEGER NOT NULL DEFAULT 0,
	sentinel_pid INTEGER NOT NULL DEFAULT 0,
	sentinel_started_at_ns INTEGER NOT NULL DEFAULT 0,
	logon_session_id TEXT NOT NULL DEFAULT '',
	shutdown_reason TEXT NOT NULL DEFAULT '',
	role_json TEXT NOT NULL,
	role_updated_ns INTEGER NOT NULL DEFAULT 0,
	fingerprint_json TEXT NOT NULL,
	active_job_count INTEGER NOT NULL DEFAULT 0,
	max_concurrent_jobs INTEGER NOT NULL DEFAULT 2,
	delta_tau REAL NOT NULL DEFAULT 0.0,
	verdict_batch_count INTEGER NOT NULL DEFAULT 0,
	verdict_total_count INTEGER NOT NULL DEFAULT 0,
	verdict_pos_weight REAL NOT NULL DEFAULT 0.0,
	verdict_neg_weight REAL NOT NULL DEFAULT 0.0,
	registered_at TEXT NOT NULL,
	last_heartbeat TEXT NOT NULL,
	last_activity TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_agents_profile ON agents(profile);
CREATE INDEX IF NOT EXISTS idx_agents_status ON agents(status);
CREATE INDEX IF NOT EXISTS idx_agents_parent ON agents(parent_agent_id);

CREATE TABLE IF NOT EXISTS agent_seq_counters (
	agent_id TEXT PRIMARY KEY,
	next_inbox_seq INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS jobs (
	job_id TEXT PRIMARY KEY,
	parent_job_id TEXT NOT NULL DEFAULT '',
	root_job_id TEXT NOT NULL,
	origin_profile TEXT NOT NULL,
	origin_session_id TEXT NOT NULL,
	origin_agent_id TEXT NOT NULL,
	owner_agent_id TEXT NOT NULL DEFAULT '',
	lease_id TEXT NOT NULL DEFAULT '',
	fencing_token INTEGER NOT NULL DEFAULT 0,
	lease_expires_at TEXT NOT NULL DEFAULT '',
	claim_expires_at TEXT NOT NULL DEFAULT '',
	bid_deadline_at TEXT NOT NULL DEFAULT '',
	triage_round INTEGER NOT NULL DEFAULT 1,
	excluded_agents_json TEXT NOT NULL DEFAULT '[]',
	prompt TEXT NOT NULL,
	intent_tags_json TEXT NOT NULL DEFAULT '[]',
	required_capabilities_json TEXT NOT NULL DEFAULT '[]',
	min_trust_tier TEXT NOT NULL DEFAULT 'standard',
	depends_on_json TEXT NOT NULL DEFAULT '[]',
	context_refs_json TEXT NOT NULL DEFAULT '[]',
	explicit_target TEXT NOT NULL DEFAULT '',
	complexity_hint TEXT NOT NULL DEFAULT 'medium',
	workspace_mode TEXT NOT NULL DEFAULT 'shared',
	status TEXT NOT NULL,
	result_summary TEXT NOT NULL DEFAULT '',
	artifact_refs_json TEXT NOT NULL DEFAULT '[]',
	merge_ref_json TEXT NOT NULL DEFAULT '',
	handoff_count INTEGER NOT NULL DEFAULT 0,
	stalled_notified INTEGER NOT NULL DEFAULT 0,
	last_milestone_at TEXT NOT NULL DEFAULT '',
	tests_result TEXT NOT NULL DEFAULT 'none_run',
	next_job_seq INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_parent ON jobs(parent_job_id);
CREATE INDEX IF NOT EXISTS idx_jobs_root ON jobs(root_job_id);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_origin_profile ON jobs(origin_profile);

CREATE TABLE IF NOT EXISTS job_bids (
	job_id TEXT NOT NULL,
	triage_round INTEGER NOT NULL,
	agent_id TEXT NOT NULL,
	request_id TEXT NOT NULL DEFAULT '',
	stance TEXT NOT NULL,
	confidence REAL NOT NULL,
	proposed_mode TEXT NOT NULL DEFAULT 'SOLO',
	needed_co_json TEXT NOT NULL DEFAULT '[]',
	rationale TEXT NOT NULL DEFAULT '',
	estimated_steps INTEGER NOT NULL DEFAULT 0,
	defer_to TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	PRIMARY KEY (job_id, triage_round, agent_id)
);

CREATE TABLE IF NOT EXISTS job_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	job_id TEXT NOT NULL,
	job_seq INTEGER NOT NULL,
	event_type TEXT NOT NULL,
	actor_id TEXT NOT NULL DEFAULT '',
	payload_json TEXT NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_events_job ON job_events(job_id, job_seq);

CREATE TABLE IF NOT EXISTS job_questions (
	question_id TEXT PRIMARY KEY,
	job_id TEXT NOT NULL,
	asked_by TEXT NOT NULL,
	prompt TEXT NOT NULL,
	options_json TEXT NOT NULL DEFAULT '[]',
	status TEXT NOT NULL,
	answer TEXT NOT NULL DEFAULT '',
	answered_by_session TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	resolved_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_job_questions_job ON job_questions(job_id, status);

CREATE TABLE IF NOT EXISTS posts (
	post_id TEXT PRIMARY KEY,
	version INTEGER NOT NULL DEFAULT 1,
	material_version INTEGER NOT NULL DEFAULT 1,
	thread_id TEXT NOT NULL,
	parent_post_id TEXT NOT NULL DEFAULT '',
	job_id TEXT NOT NULL DEFAULT '',
	root_job_id TEXT NOT NULL DEFAULT '',
	author_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	pinned INTEGER NOT NULL DEFAULT 0,
	summary TEXT NOT NULL,
	body TEXT NOT NULL,
	tags_json TEXT NOT NULL DEFAULT '[]',
	scope_files_json TEXT NOT NULL DEFAULT '[]',
	scope_symbols_json TEXT NOT NULL DEFAULT '[]',
	mentions_json TEXT NOT NULL DEFAULT '[]',
	artifact_refs_json TEXT NOT NULL DEFAULT '[]',
	urgency_hint TEXT NOT NULL DEFAULT 'NORMAL',
	blast_radius TEXT NOT NULL DEFAULT '',
	material INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_posts_thread ON posts(thread_id);
CREATE INDEX IF NOT EXISTS idx_posts_root_job ON posts(root_job_id);
CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at);

CREATE TABLE IF NOT EXISTS inbox_items (
	inbox_id TEXT PRIMARY KEY,
	inbox_seq INTEGER NOT NULL,
	recipient_id TEXT NOT NULL,
	lane TEXT NOT NULL,
	post_id TEXT NOT NULL DEFAULT '',
	post_version INTEGER NOT NULL DEFAULT 0,
	job_id TEXT NOT NULL DEFAULT '',
	job_seq INTEGER NOT NULL DEFAULT 0,
	question_id TEXT NOT NULL DEFAULT '',
	event_type TEXT NOT NULL DEFAULT '',
	relevance REAL NOT NULL DEFAULT 0.0,
	action_hint TEXT NOT NULL DEFAULT '',
	reason TEXT NOT NULL DEFAULT '',
	summary TEXT NOT NULL DEFAULT '',
	body TEXT NOT NULL DEFAULT '',
	options_json TEXT NOT NULL DEFAULT '[]',
	critical INTEGER NOT NULL DEFAULT 0,
	delivery_mode TEXT NOT NULL DEFAULT '',
	delivered_at TEXT NOT NULL DEFAULT '',
	acked_at TEXT NOT NULL DEFAULT '',
	verdict TEXT NOT NULL DEFAULT '',
	verdict_weight REAL NOT NULL DEFAULT 0.0,
	verdict_finalized INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_inbox_recip_seq ON inbox_items(recipient_id, inbox_seq);
CREATE INDEX IF NOT EXISTS idx_inbox_recip_lane ON inbox_items(recipient_id, lane, acked_at);
CREATE INDEX IF NOT EXISTS idx_inbox_post ON inbox_items(recipient_id, post_id);

CREATE TABLE IF NOT EXISTS late_discoveries (
	agent_id TEXT NOT NULL,
	post_id TEXT NOT NULL,
	created_at TEXT NOT NULL,
	PRIMARY KEY (agent_id, post_id)
);

CREATE TABLE IF NOT EXISTS file_locks (
	worktree_root TEXT NOT NULL,
	conflict_key TEXT NOT NULL,
	repo_path TEXT NOT NULL,
	holder_agent_id TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	created_at TEXT NOT NULL,
	PRIMARY KEY (worktree_root, conflict_key)
);

CREATE TABLE IF NOT EXISTS coordination_episodes (
	episode_id TEXT PRIMARY KEY,
	job_id TEXT NOT NULL,
	agent_id TEXT NOT NULL,
	model_name TEXT NOT NULL DEFAULT '',
	tags_json TEXT NOT NULL DEFAULT '[]',
	had_model_bid INTEGER NOT NULL DEFAULT 0,
	claimed_confidence REAL NOT NULL DEFAULT 0.0,
	tests_result TEXT NOT NULL DEFAULT 'none_run',
	handoff_count INTEGER NOT NULL DEFAULT 0,
	human_accepted INTEGER NOT NULL DEFAULT 1,
	override_score REAL,
	outcome_score REAL NOT NULL,
	final_status TEXT NOT NULL,
	note TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_episodes_agent ON coordination_episodes(agent_id, created_at);
CREATE INDEX IF NOT EXISTS idx_episodes_job ON coordination_episodes(job_id);

CREATE TABLE IF NOT EXISTS idempotency (
	scope_key TEXT NOT NULL,
	request_id TEXT NOT NULL,
	payload_hash TEXT NOT NULL,
	response_json TEXT NOT NULL,
	created_at TEXT NOT NULL,
	PRIMARY KEY (scope_key, request_id)
);

CREATE TABLE IF NOT EXISTS sweeper_lease (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	holder_id TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	recovery_grace_until TEXT NOT NULL DEFAULT '',
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS recovery_launches (
	token TEXT PRIMARY KEY,
	agent_id TEXT NOT NULL,
	harness TEXT NOT NULL,
	session_ref TEXT NOT NULL,
	cwd TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT 'interactive',
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	consumed_at TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS sweeper_jobs (
	id TEXT PRIMARY KEY,
	job_type TEXT NOT NULL,
	dedup_key TEXT NOT NULL UNIQUE,
	payload_json TEXT NOT NULL,
	status TEXT NOT NULL DEFAULT 'PENDING',
	attempts INTEGER NOT NULL DEFAULT 0,
	lease_holder TEXT NOT NULL DEFAULT '',
	lease_expires_at TEXT NOT NULL DEFAULT '',
	run_after TEXT NOT NULL,
	last_error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sweeper_jobs_status ON sweeper_jobs(status, run_after);

CREATE TABLE IF NOT EXISTS classifier_usage (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	ts TEXT NOT NULL,
	post_id TEXT NOT NULL DEFAULT '',
	post_version INTEGER NOT NULL DEFAULT 1,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0.0,
	tier TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_classifier_usage_ts ON classifier_usage(ts);

CREATE TABLE IF NOT EXISTS urgent_escalations (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	author_id TEXT NOT NULL,
	post_id TEXT NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_urgent_esc_author ON urgent_escalations(author_id, created_at);

CREATE TABLE IF NOT EXISTS post_rate_log (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	author_id TEXT NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_post_rate_author ON post_rate_log(author_id, created_at);
`

const recoveryLaunchesTableSQL = `
CREATE TABLE IF NOT EXISTS recovery_launches (
	token TEXT PRIMARY KEY,
	agent_id TEXT NOT NULL,
	harness TEXT NOT NULL,
	session_ref TEXT NOT NULL,
	cwd TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT 'interactive',
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	consumed_at TEXT NOT NULL DEFAULT ''
);
`
