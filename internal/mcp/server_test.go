package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dnyoto/swarmfeed/internal/core"
)

func TestMCPServerInitializeToolsListAndCall(t *testing.T) {
	t.Setenv("SWARM_GLOBAL_HOME", filepath.Join(t.TempDir(), "global"))
	store, err := core.Open(core.OpenOptions{
		SwarmHome: filepath.Join(t.TempDir(), ".swarm"),
		AutoInit:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	srv := NewServer(store)
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_register","arguments":{"profile":"mcp-be","session_id":"s1","cli_harness":"claude-code","model":{"provider":"anthropic","name":"claude-opus","capabilities":["code_edit","shell"]},"role":{"source":"human_defined","title":"Backend","tags":["backend"]}}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"job_submit","arguments":{"request_id":"mcp-r1","origin_profile":"mcp-be","origin_session_id":"s1","origin_agent_id":"orch-mcp-be","prompt":"Build API","intent_tags":["backend"]}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 JSON-RPC responses, got %d:\n%s", len(lines), out.String())
	}

	// Verify tools/list returns all 20 MCP primitives.
	var listResp struct {
		Result struct {
			Tools []map[string]any `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatal(err)
	}
	if len(listResp.Result.Tools) != 20 {
		t.Fatalf("expected 20 MCP tools per SFP/0.3 §9.2, got %d", len(listResp.Result.Tools))
	}

	// Verify job_submit returned SOLO_ORIGIN CONFIRMED without error.
	if strings.Contains(lines[3], `"isError":true`) || !strings.Contains(lines[3], "SOLO_ORIGIN") {
		t.Fatalf("unexpected job_submit MCP response: %s", lines[3])
	}
}

func TestMCPServerStrictlyDormantUntilSwarmInitThenHotAttaches(t *testing.T) {
	workDir := t.TempDir()
	t.Setenv("SWARM_HOME", "")
	t.Setenv("SWARM_GLOBAL_HOME", filepath.Join(t.TempDir(), "global"))

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := NewLazyServer(workDir)

	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(context.Background(), inR, outW)
		_ = outW.Close()
	}()

	dec := json.NewDecoder(outR)
	send := func(line string) map[string]any {
		t.Helper()
		if _, err := io.WriteString(inW, line+"\n"); err != nil {
			t.Fatal(err)
		}
		var resp map[string]any
		if err := dec.Decode(&resp); err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. initialize + tools/list MUST succeed while strictly dormant (ZERO .swarm/ created!).
	_ = send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	listResp := send(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
	tools := listResp["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 20 {
		t.Fatalf("expected 20 tools while dormant, got %d", len(tools))
	}
	if _, err := os.Stat(filepath.Join(workDir, ".swarm")); !os.IsNotExist(err) {
		t.Fatalf("dormant MCP server illegally created .swarm/ on startup!")
	}

	// 2. tools/call BEFORE swarmctl init MUST fail cleanly with SWARM_NOT_INITIALIZED and still NOT create .swarm/!
	uninitResp := send(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_register","arguments":{"profile":"p1","session_id":"s1","cli_harness":"claude-code","model":{"provider":"a","name":"m"}}}}`)
	resMap := uninitResp["result"].(map[string]any)
	b, _ := json.Marshal(resMap)
	if resMap["isError"] != true || !strings.Contains(string(b), "SWARM_NOT_INITIALIZED") {
		t.Fatalf("expected SWARM_NOT_INITIALIZED error before init, got %s", string(b))
	}
	if _, err := os.Stat(filepath.Join(workDir, ".swarm")); !os.IsNotExist(err) {
		t.Fatalf("dormant MCP server illegally created .swarm/ on uninitialized tool call!")
	}

	// 3. Now explicitly initialize the workspace (equivalent to `swarmctl init`) -> SAME live MCP server hot-attaches with zero restart!
	home, err := core.InitSwarmHome(workDir)
	if err != nil {
		t.Fatal(err)
	}
	stInit, err := core.Open(core.OpenOptions{SwarmHome: home, AutoInit: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = stInit.Close()

	regResp := send(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"agent_register","arguments":{"profile":"p1","session_id":"s1","cli_harness":"claude-code","model":{"provider":"a","name":"m"}}}}`)
	regMap := regResp["result"].(map[string]any)
	if regMap["isError"] == true {
		rb, _ := json.Marshal(regMap)
		t.Fatalf("expected live MCP server to hot-attach after init, got error: %s", string(rb))
	}

	_ = inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
