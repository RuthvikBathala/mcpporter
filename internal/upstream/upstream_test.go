package upstream

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RuthvikBathala/mcpporter/internal/mcp"
)

// TestHelperProcess re-execs the test binary as a fake MCP server speaking
// JSON-RPC 2.0 over stdio.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
	}
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	w := bufio.NewWriter(os.Stdout)
	defer w.Flush()
	respond := func(id any, result any) {
		raw, _ := json.Marshal(result)
		resp, _ := json.Marshal(mcp.Response{JSONRPC: "2.0", ID: id, Result: raw})
		w.Write(append(resp, '\n'))
		w.Flush()
	}
	respondErr := func(id any, code int, msg string) {
		resp, _ := json.Marshal(mcp.Response{
			JSONRPC: "2.0", ID: id,
			Error: &mcp.RPCError{Code: code, Message: msg},
		})
		w.Write(append(resp, '\n'))
		w.Flush()
	}
	fakeSkill := mcp.Skill{
		URI:         "skill://echo-guide/SKILL.md",
		Frontmatter: map[string]any{"name": "echo-guide", "description": "How to use echo."},
		Resources: mcp.SkillResources{Files: []mcp.SkillResource{
			{URI: "skill://echo-guide/SKILL.md", Digest: "sha256:cc", Size: 42},
		}},
	}
	skillsEnabled := os.Getenv("GO_HELPER_NO_SKILLS") != "1"
	for sc.Scan() {
		var req mcp.Request
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			continue
		}
		if req.IsNotification() {
			continue
		}
		switch req.Method {
		case "initialize":
			respond(req.ID, mcp.InitializeResult{
				ProtocolVersion: mcp.ProtocolVersion,
				ServerInfo:      mcp.ServerInfo{Name: "fake", Version: "0.0.1"},
			})
		case "tools/list":
			respond(req.ID, mcp.ToolsListResult{Tools: []mcp.Tool{
				{Name: "echo", Description: "echoes input", InputSchema: map[string]any{"type": "object"}},
			}})
		case "skills/list":
			if !skillsEnabled {
				respondErr(req.ID, mcp.ErrMethodNotFound, "method not found")
				continue
			}
			respond(req.ID, mcp.SkillsListResult{Skills: []mcp.Skill{fakeSkill}})
		case "skills/get":
			respond(req.ID, fakeSkill)
		case "resources/read":
			respond(req.ID, mcp.ReadResourceResult{Contents: []mcp.ResourceContent{
				{URI: "skill://echo-guide/SKILL.md", MimeType: "text/markdown", Text: "# Echo guide\n"},
			}})
		case "tools/call":
			var p mcp.CallToolParams
			_ = json.Unmarshal(req.Params, &p)
			if p.Name == "boom" {
				raw, _ := json.Marshal(mcp.CallToolResult{})
				resp, _ := json.Marshal(mcp.Response{
					JSONRPC: "2.0", ID: req.ID,
					Error: &mcp.RPCError{Code: mcp.ErrInternal, Message: "boom"},
				})
				_ = raw
				w.Write(append(resp, '\n'))
				w.Flush()
				continue
			}
			respond(req.ID, mcp.TextResult(fmt.Sprintf("echo:%v", p.Arguments["text"])))
		default:
			respondErr(req.ID, mcp.ErrMethodNotFound, "method not found")
		}
	}
	os.Exit(0)
}

func newFakeStdio(t *testing.T) Client {
	t.Helper()
	c, err := NewStdio(os.Args[0], []string{"-test.run=TestHelperProcess"}, map[string]string{
		"GO_WANT_HELPER_PROCESS": "1",
	})
	if err != nil {
		t.Fatalf("NewStdio: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestStdioInitializeAndList(t *testing.T) {
	c := newFakeStdio(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	tools, err := c.ListTools(ctx)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "echo" {
		t.Fatalf("tools = %+v", tools)
	}
	if !c.Healthy() {
		t.Error("expected healthy")
	}
}

func TestStdioCallTool(t *testing.T) {
	c := newFakeStdio(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	res, err := c.CallTool(ctx, "echo", map[string]any{"text": "hi"})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if len(res.Content) != 1 || res.Content[0].Text != "echo:hi" {
		t.Errorf("result = %+v", res)
	}
}

func TestStdioCallToolError(t *testing.T) {
	c := newFakeStdio(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if _, err := c.CallTool(ctx, "boom", nil); err == nil {
		t.Error("expected error from boom tool")
	}
}

func TestStdioSkills(t *testing.T) {
	c := newFakeStdio(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	skills, err := c.ListSkills(ctx)
	if err != nil {
		t.Fatalf("ListSkills: %v", err)
	}
	if len(skills) != 1 || skills[0].SkillName() != "echo-guide" {
		t.Fatalf("skills = %+v", skills)
	}
	if len(skills[0].Resources.Files) != 1 || skills[0].Resources.Files[0].Digest != "sha256:cc" {
		t.Errorf("skill manifest = %+v", skills[0].Resources)
	}
	res, err := c.ReadResource(ctx, "skill://echo-guide/SKILL.md")
	if err != nil {
		t.Fatalf("ReadResource: %v", err)
	}
	if len(res.Contents) != 1 || res.Contents[0].Text != "# Echo guide\n" {
		t.Errorf("contents = %+v", res.Contents)
	}
}

func TestStdioSkillsUnsupported(t *testing.T) {
	// A server without skills support answers skills/list with
	// method-not-found; the client reports an empty list, not an error.
	c, err := NewStdio(os.Args[0], []string{"-test.run=TestHelperProcess"}, map[string]string{
		"GO_WANT_HELPER_PROCESS": "1",
		"GO_HELPER_NO_SKILLS":    "1",
	})
	if err != nil {
		t.Fatalf("NewStdio: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	skills, err := c.ListSkills(ctx)
	if err != nil {
		t.Fatalf("ListSkills on a skills-less server must not error: %v", err)
	}
	if len(skills) != 0 {
		t.Errorf("skills = %+v, want empty", skills)
	}
}

// reqRecorder captures the headers of the last request a fake server
// handled, safe for concurrent use by handler goroutines.
type reqRecorder struct {
	mu     sync.Mutex
	header http.Header
}

func (r *reqRecorder) record(h http.Header) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header = h.Clone()
}

func (r *reqRecorder) get(key string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.header.Get(key)
}

// fakeStreamableServer is a Streamable HTTP MCP endpoint: one POST
// route that answers with plain JSON, or with an SSE stream when
// stream is true. It assigns a session id on initialize and records
// the headers/session of the last non-initialize request.
func fakeStreamableServer(t *testing.T, stream bool) (*httptest.Server, *reqRecorder) {
	t.Helper()
	rec := &reqRecorder{}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusOK)
			return
		}
		var req mcp.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad", 400)
			return
		}
		if req.IsNotification() {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		rec.record(r.Header)
		var result any
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "test-session-1")
			result = mcp.InitializeResult{ProtocolVersion: mcp.ProtocolVersion,
				ServerInfo: mcp.ServerInfo{Name: "fake-streamable", Version: "0.0.1"}}
		case "tools/list":
			result = mcp.ToolsListResult{Tools: []mcp.Tool{{Name: "ping", InputSchema: map[string]any{}}}}
		case "skills/list":
			result = mcp.SkillsListResult{Skills: []mcp.Skill{{
				URI:         "skill://ping-guide/SKILL.md",
				Frontmatter: map[string]any{"name": "ping-guide", "description": "How to use ping."},
				Resources: mcp.SkillResources{Files: []mcp.SkillResource{
					{URI: "skill://ping-guide/SKILL.md", Digest: "sha256:dd", Size: 24},
				}},
			}}}
		case "resources/read":
			result = mcp.ReadResourceResult{Contents: []mcp.ResourceContent{
				{URI: "skill://ping-guide/SKILL.md", MimeType: "text/markdown", Text: "# Ping guide\n"},
			}}
		case "tools/call":
			var p mcp.CallToolParams
			_ = json.Unmarshal(req.Params, &p)
			if p.Name == "boom" {
				raw, _ := json.Marshal(mcp.Response{JSONRPC: "2.0", ID: req.ID,
					Error: &mcp.RPCError{Code: mcp.ErrInternal, Message: "boom"}})
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(raw)
				return
			}
			result = mcp.TextResult("pong")
		}
		raw, _ := json.Marshal(result)
		resp, _ := json.Marshal(mcp.Response{JSONRPC: "2.0", ID: req.ID, Result: raw})
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", resp)
			w.(http.Flusher).Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(resp)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, rec
}

func exerciseStreamable(t *testing.T, stream bool) {
	t.Helper()
	srv, lastReq := fakeStreamableServer(t, stream)
	c, err := NewStreamableHTTP(srv.URL+"/mcp", map[string]string{"Authorization": "Bearer test-token"})
	if err != nil {
		t.Fatalf("NewStreamableHTTP: %v", err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	tools, err := c.ListTools(ctx)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "ping" {
		t.Fatalf("tools = %+v", tools)
	}
	// The spec-required headers and the session assigned at initialize
	// must be present on this post-initialize request.
	if got := lastReq.get("Accept"); !strings.Contains(got, "application/json") || !strings.Contains(got, "text/event-stream") {
		t.Errorf("Accept = %q, want JSON and SSE", got)
	}
	if got := lastReq.get("MCP-Protocol-Version"); got != mcp.ProtocolVersion {
		t.Errorf("MCP-Protocol-Version = %q, want %q", got, mcp.ProtocolVersion)
	}
	if got := lastReq.get("Mcp-Session-Id"); got != "test-session-1" {
		t.Errorf("Mcp-Session-Id = %q, want test-session-1", got)
	}
	if got := lastReq.get("Authorization"); got != "Bearer test-token" {
		t.Errorf("Authorization = %q, want injected header", got)
	}
	res, err := c.CallTool(ctx, "ping", nil)
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !strings.Contains(res.Content[0].Text, "pong") {
		t.Errorf("result = %+v", res)
	}
	if _, err := c.CallTool(ctx, "boom", nil); err == nil {
		t.Error("expected error from boom tool")
	}
	skills, err := c.ListSkills(ctx)
	if err != nil {
		t.Fatalf("ListSkills: %v", err)
	}
	if len(skills) != 1 || skills[0].SkillName() != "ping-guide" {
		t.Fatalf("skills = %+v", skills)
	}
	read, err := c.ReadResource(ctx, "skill://ping-guide/SKILL.md")
	if err != nil {
		t.Fatalf("ReadResource: %v", err)
	}
	if len(read.Contents) != 1 || read.Contents[0].Text != "# Ping guide\n" {
		t.Errorf("contents = %+v", read.Contents)
	}
}

// TestStreamableHTTPClientJSON exercises Streamable HTTP with plain
// JSON responses.
func TestStreamableHTTPClientJSON(t *testing.T) { exerciseStreamable(t, false) }

// TestStreamableHTTPClientSSE exercises Streamable HTTP with SSE
// streamed responses.
func TestStreamableHTTPClientSSE(t *testing.T) { exerciseStreamable(t, true) }

// TestSSEClient exercises the SSE transport against a self-contained fake
// SSE server.
func TestSSEClient(t *testing.T) {
	// Build a self-contained SSE server with a response loop.
	responses := make(chan []byte, 16)
	mux := http.NewServeMux()
	var srv *httptest.Server
	mux.HandleFunc("/sse", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: endpoint\ndata: %s/messages\n\n", srv.URL)
		w.(http.Flusher).Flush()
		for {
			select {
			case data := <-responses:
				fmt.Fprintf(w, "event: message\ndata: %s\n\n", data)
				w.(http.Flusher).Flush()
			case <-r.Context().Done():
				return
			}
		}
	})
	mux.HandleFunc("/messages", func(w http.ResponseWriter, r *http.Request) {
		var req mcp.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad", 400)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		go func() {
			var result any
			switch req.Method {
			case "initialize":
				result = mcp.InitializeResult{ProtocolVersion: mcp.ProtocolVersion,
					ServerInfo: mcp.ServerInfo{Name: "fake-sse", Version: "0.0.1"}}
			case "tools/list":
				result = mcp.ToolsListResult{Tools: []mcp.Tool{{Name: "ping", InputSchema: map[string]any{}}}}
			case "tools/call":
				result = mcp.TextResult("pong")
			}
			raw, _ := json.Marshal(result)
			resp, _ := json.Marshal(mcp.Response{JSONRPC: "2.0", ID: req.ID, Result: raw})
			responses <- resp
		}()
	})
	srv = httptest.NewServer(mux)
	defer srv.Close()

	c, err := NewSSE(srv.URL+"/sse", nil)
	if err != nil {
		t.Fatalf("NewSSE: %v", err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	tools, err := c.ListTools(ctx)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "ping" {
		t.Fatalf("tools = %+v", tools)
	}
	res, err := c.CallTool(ctx, "ping", nil)
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !strings.Contains(res.Content[0].Text, "pong") {
		t.Errorf("result = %+v", res)
	}
	// The fake SSE server implements no skills methods: ListSkills
	// reports an empty list rather than failing.
	skills, err := c.ListSkills(ctx)
	if err != nil {
		t.Fatalf("ListSkills: %v", err)
	}
	if len(skills) != 0 {
		t.Errorf("skills = %+v, want empty", skills)
	}
}
