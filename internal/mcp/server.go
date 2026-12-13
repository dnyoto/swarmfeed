package mcp

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/dnyoto/swarmfeed/internal/core"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Server exposes all 20 MCP tools over stdio JSON-RPC 2.0 and hosts background timer heartbeats + sweeper election.
// When created via NewLazyServer, it remains strictly dormant (0 disk writes, 0 background loops) until .swarm/swarm.db exists.
type Server struct {
	Store    *core.Store
	StartDir string
	HolderID string

	storeMu     sync.Mutex
	ownsStore   bool
	bgStarted   bool
	bgCtx       context.Context
	mu          sync.Mutex
	ownedAgents map[string]bool
	outMu       sync.Mutex
	out         io.Writer
}

func NewServer(store *core.Store) *Server {
	return &Server{
		Store:       store,
		HolderID:    core.NewID("mcp"),
		ownedAgents: make(map[string]bool),
		out:         os.Stdout,
	}
}

// NewLazyServer creates a strictly dormant MCP server that never creates .swarm/ or opens SQLite
// until .swarm/swarm.db has been explicitly created (e.g. via `swarmctl init`), hot-attaching with zero restart.
func NewLazyServer(startDir string) *Server {
	return &Server{
		StartDir:    startDir,
		HolderID:    core.NewID("mcp"),
		ownedAgents: make(map[string]bool),
		out:         os.Stdout,
	}
}

func (s *Server) ensureStore() (*core.Store, error) {
	s.storeMu.Lock()
	defer s.storeMu.Unlock()
	if s.Store != nil {
		if !s.bgStarted && s.bgCtx != nil {
			s.bgStarted = true
			go s.backgroundLoop(s.bgCtx, s.Store)
		}
		return s.Store, nil
	}
	swarmHome, _, err := core.ResolveSwarmHome(s.StartDir)
	if err != nil {
		return nil, err
	}
	dbPath := filepath.Join(swarmHome, "swarm.db")
	if _, err := os.Stat(dbPath); err != nil {
		if os.IsNotExist(err) {
			return nil, core.NewProtoErr(412, "SWARM_NOT_INITIALIZED",
				"SwarmFeed is dormant in this workspace (.swarm/swarm.db not found); run 'swarmctl init' first to opt in")
		}
		return nil, err
	}
	st, err := core.Open(core.OpenOptions{SwarmHome: swarmHome, AutoInit: false})
	if err != nil {
		return nil, err
	}
	s.Store = st
	s.ownsStore = true
	if !s.bgStarted && s.bgCtx != nil {
		s.bgStarted = true
		go s.backgroundLoop(s.bgCtx, st)
	}
	return st, nil
}

func (s *Server) trackAgent(agentID string) {
	if agentID == "" {
		return
	}
	s.mu.Lock()
	s.ownedAgents[agentID] = true
	s.mu.Unlock()
}

func (s *Server) trackedAgents() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.ownedAgents))
	for id := range s.ownedAgents {
		out = append(out, id)
	}
	return out
}

// Serve runs the stdio JSON-RPC loop plus lazy background heartbeat timer & sweeper loop until stdin closes or ctx cancels.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	if in == nil {
		in = os.Stdin
	}
	if out != nil {
		s.out = out
	}
	loopCtx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		s.storeMu.Lock()
		if s.ownsStore && s.Store != nil {
			_ = s.Store.Close()
			s.Store = nil
			s.ownsStore = false
		}
		s.storeMu.Unlock()
	}()

	s.storeMu.Lock()
	s.bgCtx = loopCtx
	// Start background loop immediately ONLY if a Store was pre-attached; lazy servers stay strictly dormant until initialized!
	if s.Store != nil && !s.bgStarted {
		s.bgStarted = true
		go s.backgroundLoop(loopCtx, s.Store)
	}
	s.storeMu.Unlock()

	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			s.writeResp(rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "parse error"}})
			continue
		}
		s.handleRequest(loopCtx, req)
	}
	return scanner.Err()
}

func (s *Server) backgroundLoop(ctx context.Context, st *core.Store) {
	hbInterval := time.Duration(st.Cfg.LeaseHeartbeatMs) * time.Millisecond
	if hbInterval <= 0 {
		hbInterval = 15 * time.Second
	}
	// B2: Heartbeat any tracked agents before the first sweep tick fires.
	for _, id := range s.trackedAgents() {
		_, _ = st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: id})
	}
	hbTicker := time.NewTicker(hbInterval)
	sweepTicker := time.NewTicker(3 * time.Second)
	defer hbTicker.Stop()
	defer sweepTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-hbTicker.C:
			for _, id := range s.trackedAgents() {
				_, _ = st.AgentHeartbeat(ctx, core.AgentHeartbeatRequest{AgentID: id})
			}
		case <-sweepTicker.C:
			_, _ = st.SweepOnce(ctx, s.HolderID, nil)
		}
	}
}

func (s *Server) handleRequest(ctx context.Context, req rpcRequest) {
	switch req.Method {
	case "initialize":
		s.writeResp(rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "swarmfeed", "version": "0.3.0"},
			},
		})
	case "notifications/initialized", "initialized":
		// Notification: no response.
	case "ping":
		s.writeResp(rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}})
	case "tools/list":
		s.writeResp(rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"tools": toolDefinitions()}})
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.writeResp(rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: -32602, Message: "invalid params"}})
			return
		}
		res, err := s.dispatchTool(ctx, params.Name, params.Arguments)
		if err != nil {
			s.writeResp(rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"isError": true,
					"content": []map[string]string{{"type": "text", "text": err.Error()}},
				},
			})
			return
		}
		b, _ := json.Marshal(res)
		s.writeResp(rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"content": []map[string]string{{"type": "text", "text": string(b)}},
			},
		})
	default:
		if len(req.ID) > 0 {
			s.writeResp(rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: -32601, Message: "method not found: " + req.Method}})
		}
	}
}

func (s *Server) dispatchTool(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	if len(rawArgs) == 0 {
		rawArgs = []byte("{}")
	}
	if _, err := s.ensureStore(); err != nil {
		return nil, err
	}
	switch name {
	case "agent_register":
		var req core.AgentRegisterRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		if os.Getenv("SWARM_DISABLE_ENV_CAPTURE") == "" {
			core.EnrichRegisterRequestFromEnv(&req)
		}
		res, err := s.Store.AgentRegister(ctx, req)
		if err == nil && res != nil {
			s.trackAgent(res.Agent.AgentID)
		}
		return res, err
	case "agent_heartbeat":
		var req core.AgentHeartbeatRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.AgentHeartbeat(ctx, req)
	case "agent_set_role":
		var req struct {
			AgentID string        `json:"agent_id"`
			Role    core.RoleSpec `json:"role"`
		}
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.AgentSetRole(ctx, req.AgentID, req.Role)
	case "agent_list":
		var req core.AgentListFilter
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.AgentList(ctx, req)
	case "job_submit":
		var req core.JobSubmitRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobSubmit(ctx, req)
	case "job_bid":
		var req core.JobBid
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobBid(ctx, req)
	case "job_update":
		var req core.JobUpdateRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobUpdate(ctx, req)
	case "job_answer_question":
		var req core.JobAnswerQuestionRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobAnswerQuestion(ctx, req)
	case "job_handoff":
		var req core.JobHandoffRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobHandoff(ctx, req)
	case "job_attach":
		var req core.JobAttachRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobAttach(ctx, req)
	case "job_rate":
		var req core.JobRateRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, s.Store.JobRate(ctx, req)
	case "job_verify_merge":
		var req struct {
			JobID        string `json:"job_id"`
			FencingToken int64  `json:"fencing_token"`
			HeadSHA      string `json:"head_sha"`
		}
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.JobVerifyMerge(ctx, req.JobID, req.FencingToken, req.HeadSHA)
	case "board_post":
		var req core.BoardPostRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.BoardPost(ctx, req)
	case "board_edit":
		var req core.BoardEditRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.BoardEdit(ctx, req)
	case "feed_pull":
		var req core.FeedPullRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.FeedPull(ctx, req)
	case "board_search":
		var req core.BoardSearchRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.BoardSearch(ctx, req)
	case "lock_acquire":
		var req struct {
			AgentID      string   `json:"agent_id"`
			WorktreeRoot string   `json:"worktree_root"`
			Paths        []string `json:"paths"`
			TTLMs        int      `json:"ttl_ms"`
		}
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.Store.LockAcquire(ctx, req.AgentID, req.WorktreeRoot, req.Paths, req.TTLMs)
	case "lock_release":
		var req struct {
			AgentID      string   `json:"agent_id"`
			WorktreeRoot string   `json:"worktree_root"`
			Paths        []string `json:"paths"`
		}
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		n, err := s.Store.LockRelease(ctx, req.AgentID, req.WorktreeRoot, req.Paths)
		return map[string]any{"released": n}, err
	case "blob_put":
		var req struct {
			Content       string `json:"content"`
			ContentBase64 string `json:"content_base64"`
			ContentType   string `json:"content_type"`
		}
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		data := []byte(req.Content)
		if req.ContentBase64 != "" {
			var err error
			data, err = base64.StdEncoding.DecodeString(req.ContentBase64)
			if err != nil {
				return nil, err
			}
		}
		return s.Store.BlobPut(data, req.ContentType)
	case "blob_get":
		var req struct {
			BlobRef string `json:"blob_ref"`
		}
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		res, err := s.Store.BlobGet(req.BlobRef)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"blob_ref":   res.BlobRef,
			"size_bytes": res.SizeBytes,
			"content":    string(res.Content),
		}, nil
	default:
		return nil, fmt.Errorf("unknown tool %q", name)
	}
}

func (s *Server) writeResp(resp rpcResponse) {
	s.outMu.Lock()
	defer s.outMu.Unlock()
	b, _ := json.Marshal(resp)
	_, _ = fmt.Fprintln(s.out, string(b))
}

func toolDefinitions() []map[string]any {
	obj := func(name, desc string, props map[string]any, required []string) map[string]any {
		return map[string]any{
			"name":        name,
			"description": desc,
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": props,
				"required":   required,
			},
		}
	}
	return []map[string]any{
		obj("agent_register", "Register orchestrator or worker; returns agent_id, current_inbox_seq, peers, catchup_pack, and replayed ORIGIN_RELAY rows.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "profile": map[string]any{"type": "string"},
			"session_id": map[string]any{"type": "string"}, "agent_tier": map[string]any{"type": "string"},
			"parent_agent_id": map[string]any{"type": "string"}, "cli_harness": map[string]any{"type": "string"},
			"wake_mode": map[string]any{"type": "string"}, "model": map[string]any{"type": "object"},
			"role": map[string]any{"type": "object"}, "fingerprint": map[string]any{"type": "object"},
		}, []string{"cli_harness"}),
		obj("agent_heartbeat", "Renew presence & CONFIRMED leases, mark clean DONE/DORMANT, patch fingerprint, and piggyback pull feedback.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "status": map[string]any{"type": "string"},
			"last_activity_at": map[string]any{"type": "string"}, "fingerprint_patch": map[string]any{"type": "object"},
			"feedback": map[string]any{"type": "array"},
		}, []string{"agent_id"}),
		obj("agent_set_role", "Persist human-defined or undefined role mapped to tags.json and announce PRESENCE_ANNOUNCE.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "role": map[string]any{"type": "object"},
		}, []string{"agent_id", "role"}),
		obj("agent_list", "List registered orchestrators and workers with roles, status, capabilities, and capacity.", map[string]any{
			"status": map[string]any{"type": "string"}, "agent_tier": map[string]any{"type": "string"},
			"parent_agent_id": map[string]any{"type": "string"},
		}, nil),
		obj("job_submit", "Idempotently submit a root or child job (parallel or sequential depends_on_job_ids pipeline).", map[string]any{
			"request_id": map[string]any{"type": "string"}, "origin_profile": map[string]any{"type": "string"},
			"origin_session_id": map[string]any{"type": "string"}, "origin_agent_id": map[string]any{"type": "string"},
			"prompt": map[string]any{"type": "string"}, "intent_tags": map[string]any{"type": "array"},
			"required_capabilities": map[string]any{"type": "array"}, "parent_job_id": map[string]any{"type": "string"},
			"depends_on_job_ids": map[string]any{"type": "array"}, "explicit_target": map[string]any{"type": "string"},
			"complexity_hint": map[string]any{"type": "string"}, "workspace_mode": map[string]any{"type": "string"},
		}, []string{"request_id", "origin_agent_id", "prompt"}),
		obj("job_bid", "Submit single-round structured bid (ACCEPT, ASSIST, DEFER, DECLINE) during Negotiation.", map[string]any{
			"request_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"agent_id": map[string]any{"type": "string"}, "stance": map[string]any{"type": "string"},
			"confidence": map[string]any{"type": "number"}, "proposed_mode": map[string]any{"type": "string"},
			"rationale": map[string]any{"type": "string"}, "defer_to": map[string]any{"type": "string"},
		}, []string{"request_id", "job_id", "agent_id", "stance"}),
		obj("job_update", "Confirm PROVISIONAL lease (CLAIMED) or emit MILESTONE, NEEDS_HUMAN_INPUT, COMPLETED, FAILED, or ABORTED.", map[string]any{
			"request_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"agent_id": map[string]any{"type": "string"}, "fencing_token": map[string]any{"type": "integer"},
			"event_type": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"},
			"body": map[string]any{"type": "string"}, "options": map[string]any{"type": "array"},
			"artifact_refs": map[string]any{"type": "array"}, "merge_ref": map[string]any{"type": "object"},
			"tests_result": map[string]any{"type": "string"},
		}, []string{"request_id", "job_id", "fencing_token", "event_type"}),
		obj("job_answer_question", "Atomically resolve an open NEEDS_HUMAN_INPUT question and wake the waiting agent.", map[string]any{
			"request_id": map[string]any{"type": "string"}, "question_id": map[string]any{"type": "string"},
			"answer": map[string]any{"type": "string"}, "session_id": map[string]any{"type": "string"},
		}, []string{"request_id", "question_id", "answer"}),
		obj("job_handoff", "Gracefully hand off an active job to a better-suited peer.", map[string]any{
			"request_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"agent_id": map[string]any{"type": "string"}, "fencing_token": map[string]any{"type": "integer"},
			"reason": map[string]any{"type": "string"}, "suggested_target": map[string]any{"type": "string"},
		}, []string{"request_id", "job_id", "fencing_token", "reason"}),
		obj("job_attach", "Transfer ORIGIN_RELAY delivery for job_id and active children to caller's terminal.", map[string]any{
			"request_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"new_origin_profile": map[string]any{"type": "string"}, "new_origin_session_id": map[string]any{"type": "string"},
			"new_origin_agent_id": map[string]any{"type": "string"},
		}, []string{"request_id", "job_id", "new_origin_profile"}),
		obj("job_rate", "Record explicit human outcome rating (0.0-1.0) overriding heuristic score and recomputing posteriors.", map[string]any{
			"request_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"score": map[string]any{"type": "number"}, "note": map[string]any{"type": "string"},
		}, []string{"request_id", "job_id", "score"}),
		obj("job_verify_merge", "Verify job fencing_token and head_sha before integrating a worker git worktree branch.", map[string]any{
			"job_id": map[string]any{"type": "string"}, "fencing_token": map[string]any{"type": "integer"},
			"head_sha": map[string]any{"type": "string"},
		}, []string{"job_id", "fencing_token", "head_sha"}),
		obj("board_post", "Publish a versioned structured post to the shared board (runs Stage 0 inline and queues Stage 1).", map[string]any{
			"request_id": map[string]any{"type": "string"}, "author_id": map[string]any{"type": "string"},
			"kind": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"},
			"body": map[string]any{"type": "string"}, "thread_id": map[string]any{"type": "string"},
			"parent_post_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"tags": map[string]any{"type": "array"}, "scope_files": map[string]any{"type": "array"},
			"scope_symbols": map[string]any{"type": "array"}, "mentions": map[string]any{"type": "array"},
			"pinned": map[string]any{"type": "boolean"}, "blast_radius": map[string]any{"type": "string"},
		}, []string{"request_id", "author_id", "kind", "summary"}),
		obj("board_edit", "Edit an existing board post (author or current job lead only).", map[string]any{
			"request_id": map[string]any{"type": "string"}, "post_id": map[string]any{"type": "string"},
			"author_id": map[string]any{"type": "string"}, "summary": map[string]any{"type": "string"},
			"body": map[string]any{"type": "string"}, "kind": map[string]any{"type": "string"},
			"scope_files": map[string]any{"type": "array"}, "mentions": map[string]any{"type": "array"},
			"material": map[string]any{"type": "boolean"},
		}, []string{"request_id", "post_id", "author_id"}),
		obj("feed_pull", "Pull ranked K_max routine items or FIFO wake lanes; ack exact inbox_ids[]; piggyback utility feedback.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "lane": map[string]any{"type": "string"},
			"max_items": map[string]any{"type": "integer"}, "ack_ids": map[string]any{"type": "array"},
			"auto_ack": map[string]any{"type": "boolean"}, "feedback": map[string]any{"type": "array"},
		}, []string{"agent_id"}),
		obj("board_search", "Escape hatch over full board history (thread_id, job_id, scope_files, tags, query); tracks LATE_DISCOVERY.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "query": map[string]any{"type": "string"},
			"thread_id": map[string]any{"type": "string"}, "job_id": map[string]any{"type": "string"},
			"kind": map[string]any{"type": "string"}, "tags": map[string]any{"type": "array"},
			"scope_files": map[string]any{"type": "array"}, "limit": map[string]any{"type": "integer"},
		}, []string{"agent_id"}),
		obj("lock_acquire", "Acquire worktree-scoped write locks in PreToolUse; alerts both agents on write/write conflict.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "worktree_root": map[string]any{"type": "string"},
			"paths": map[string]any{"type": "array"}, "ttl_ms": map[string]any{"type": "integer"},
		}, []string{"agent_id", "paths"}),
		obj("lock_release", "Release held write locks.", map[string]any{
			"agent_id": map[string]any{"type": "string"}, "worktree_root": map[string]any{"type": "string"},
			"paths": map[string]any{"type": "array"},
		}, []string{"agent_id"}),
		obj("blob_put", "Store a content-addressed artifact (max 10 MB) returning blob:sha256:<hex>.", map[string]any{
			"content": map[string]any{"type": "string"}, "content_base64": map[string]any{"type": "string"},
			"content_type": map[string]any{"type": "string"},
		}, nil),
		obj("blob_get", "Retrieve a stored artifact by blob:sha256:<hex> reference.", map[string]any{
			"blob_ref": map[string]any{"type": "string"},
		}, []string{"blob_ref"}),
	}
}
