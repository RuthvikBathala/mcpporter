package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/RuthvikBathala/mcpporter/internal/audit"
	"github.com/RuthvikBathala/mcpporter/internal/config"
	"github.com/RuthvikBathala/mcpporter/internal/mcp"
)

// mockClient is an in-memory upstream.Client for tests.
type mockClient struct {
	tools     []mcp.Tool
	skills    []mcp.Skill
	resources map[string]*mcp.ReadResourceResult // keyed by upstream URI
	tasks     map[string]*mcp.TaskResult         // keyed by task id
	calls     int
	healthy   bool
}

func (m *mockClient) Initialize(ctx context.Context) (*mcp.InitializeResult, error) {
	return &mcp.InitializeResult{ProtocolVersion: mcp.ProtocolVersion}, nil
}
func (m *mockClient) ListTools(ctx context.Context) ([]mcp.Tool, error) { return m.tools, nil }
func (m *mockClient) CallTool(ctx context.Context, name string, args map[string]any) (*mcp.CallToolResult, error) {
	m.calls++
	if name == "fail" {
		return nil, errors.New("upstream failure")
	}
	if name == "slow" {
		// A long-running tool: answer with a task handle (SEP-2663).
		if m.tasks == nil {
			m.tasks = map[string]*mcp.TaskResult{}
		}
		m.tasks["task-1"] = &mcp.TaskResult{TaskID: "task-1", Status: "working", PollIntervalMs: 100}
		return &mcp.CallToolResult{
			ResultType: "task", TaskID: "task-1", Status: "working", PollIntervalMs: 100,
		}, nil
	}
	raw, _ := json.Marshal(args)
	return mcp.TextResult("called:" + name + ":" + string(raw)), nil
}
func (m *mockClient) ListSkills(ctx context.Context) ([]mcp.Skill, error) { return m.skills, nil }
func (m *mockClient) GetTask(ctx context.Context, taskID string) (*mcp.TaskResult, error) {
	res, ok := m.tasks[taskID]
	if !ok {
		return nil, errors.New("unknown task: " + taskID)
	}
	return res, nil
}
func (m *mockClient) CancelTask(ctx context.Context, taskID string) (*mcp.TaskResult, error) {
	res, ok := m.tasks[taskID]
	if !ok {
		return nil, errors.New("unknown task: " + taskID)
	}
	res.Status = "cancelled"
	return res, nil
}
func (m *mockClient) UpdateTask(ctx context.Context, taskID string, input map[string]any) (*mcp.TaskResult, error) {
	res, ok := m.tasks[taskID]
	if !ok {
		return nil, errors.New("unknown task: " + taskID)
	}
	raw, _ := json.Marshal(mcp.TextResult("updated"))
	res.Status = "completed"
	res.Result = raw
	return res, nil
}
func (m *mockClient) ReadResource(ctx context.Context, uri string) (*mcp.ReadResourceResult, error) {
	if m.resources == nil {
		return nil, errors.New("no resources")
	}
	res, ok := m.resources[uri]
	if !ok {
		return nil, errors.New("resource not found: " + uri)
	}
	return res, nil
}
func (m *mockClient) Close() error  { return nil }
func (m *mockClient) Healthy() bool { return m.healthy }

func testSkill(name, description string, files ...mcp.SkillResource) mcp.Skill {
	return mcp.Skill{
		URI: "skill://" + name + "/SKILL.md",
		Frontmatter: map[string]any{
			"name":        name,
			"description": description,
		},
		Resources: mcp.SkillResources{Files: append(
			[]mcp.SkillResource{
				{URI: "skill://" + name + "/SKILL.md", Digest: "sha256:aaaa", Size: 100},
			},
			files...,
		)},
	}
}

func testConfig() *config.Config {
	return &config.Config{
		Gate: config.GateConfig{Name: "test"},
		Upstreams: []config.UpstreamConfig{
			{Name: "demo", Transport: "stdio", Command: "x"},
			{Name: "other", Transport: "stdio", Command: "y"},
		},
		Routes: []config.RouteConfig{
			{Pattern: "demo__echo", Upstream: "demo", Cache: true, CacheTTL: "1m"},
			{Pattern: "demo__limited", Upstream: "demo", RateLimit: &config.RateLimitConfig{PerSecond: 1000, Burst: 1}},
			{Pattern: "*", Upstream: "other"},
		},
	}
}

func newTestGateway(t *testing.T, cfg *config.Config, clients map[string]*mockClient) *Gateway {
	t.Helper()
	auditLog, err := audit.New("")
	if err != nil {
		t.Fatal(err)
	}
	gw := New(cfg, auditLog, "test")
	for name, c := range clients {
		gw.clients[name] = c
	}
	if err := gw.RefreshTools(context.Background()); err != nil {
		t.Fatalf("RefreshTools: %v", err)
	}
	if err := gw.RefreshSkills(context.Background()); err != nil {
		t.Fatalf("RefreshSkills: %v", err)
	}
	return gw
}

func defaultClients() map[string]*mockClient {
	return map[string]*mockClient{
		"demo": {tools: []mcp.Tool{
			{Name: "echo", InputSchema: map[string]any{}},
			{Name: "limited", InputSchema: map[string]any{}},
			{Name: "fail", InputSchema: map[string]any{}},
		}, skills: []mcp.Skill{
			testSkill("invoice-export", "Export posted invoices to CSV.",
				mcp.SkillResource{URI: "skill://invoice-export/references/FIELDS.md", Digest: "sha256:bbbb", Size: 200},
			),
		}, resources: map[string]*mcp.ReadResourceResult{
			"skill://invoice-export/SKILL.md": {Contents: []mcp.ResourceContent{
				{URI: "skill://invoice-export/SKILL.md", MimeType: "text/markdown", Text: "# Invoice export\n"},
			}},
			"skill://invoice-export/references/FIELDS.md": {Contents: []mcp.ResourceContent{
				{URI: "skill://invoice-export/references/FIELDS.md", MimeType: "text/markdown", Text: "fields\n"},
			}},
		}, healthy: true},
		"other": {tools: []mcp.Tool{
			{Name: "ping", InputSchema: map[string]any{}},
		}, skills: []mcp.Skill{
			testSkill("pdf", "Work with PDF files."),
		}, resources: map[string]*mcp.ReadResourceResult{
			"skill://pdf/SKILL.md": {Contents: []mcp.ResourceContent{
				{URI: "skill://pdf/SKILL.md", MimeType: "text/markdown", Text: "# PDF\n"},
			}},
		}, healthy: true},
	}
}

func callRequest(id any, tool string, args map[string]any) *mcp.Request {
	params, _ := json.Marshal(mcp.CallToolParams{Name: tool, Arguments: args})
	return &mcp.Request{JSONRPC: "2.0", ID: id, Method: "tools/call", Params: params}
}

func TestToolsListAggregationAndPrefixing(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "tools/list"}, "test")
	if resp.Error != nil {
		t.Fatalf("tools/list: %v", resp.Error)
	}
	var out mcp.ToolsListResult
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, tl := range out.Tools {
		names[tl.Name] = true
	}
	for _, want := range []string{"demo__echo", "demo__limited", "demo__fail", "other__ping"} {
		if !names[want] {
			t.Errorf("missing tool %q in %v", want, names)
		}
	}
}

func TestRoutingAndCache(t *testing.T) {
	clients := defaultClients()
	gw := newTestGateway(t, testConfig(), clients)
	ctx := context.Background()

	// First call: miss, hits upstream.
	resp := gw.handleRequest(ctx, callRequest(1, "demo__echo", map[string]any{"x": 1}), "test")
	if resp.Error != nil {
		t.Fatalf("call 1: %v", resp.Error)
	}
	if clients["demo"].calls != 1 {
		t.Fatalf("upstream calls = %d", clients["demo"].calls)
	}

	// Second identical call: cache hit, no new upstream call.
	resp = gw.handleRequest(ctx, callRequest(2, "demo__echo", map[string]any{"x": 1}), "test")
	if resp.Error != nil {
		t.Fatalf("call 2: %v", resp.Error)
	}
	if clients["demo"].calls != 1 {
		t.Errorf("cache miss: upstream calls = %d", clients["demo"].calls)
	}

	// Different args: miss again.
	resp = gw.handleRequest(ctx, callRequest(3, "demo__echo", map[string]any{"x": 2}), "test")
	if resp.Error != nil {
		t.Fatalf("call 3: %v", resp.Error)
	}
	if clients["demo"].calls != 2 {
		t.Errorf("expected 2 upstream calls, got %d", clients["demo"].calls)
	}

	// Uncached route always hits upstream.
	before := clients["other"].calls
	gw.handleRequest(ctx, callRequest(4, "other__ping", nil), "test")
	gw.handleRequest(ctx, callRequest(5, "other__ping", nil), "test")
	if clients["other"].calls != before+2 {
		t.Errorf("uncached route should hit upstream twice, got %d", clients["other"].calls-before)
	}
}

func TestUnknownTool(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	resp := gw.handleRequest(context.Background(), callRequest(1, "nope__x", nil), "test")
	if resp.Error == nil || resp.Error.Code != mcp.ErrInvalidParams {
		t.Errorf("expected invalid params, got %+v", resp.Error)
	}
}

func TestUpstreamError(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	resp := gw.handleRequest(context.Background(), callRequest(1, "demo__fail", nil), "test")
	if resp.Error == nil {
		t.Fatal("expected error")
	}
}

func TestRateLimit(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	ctx := context.Background()
	resp := gw.handleRequest(ctx, callRequest(1, "demo__limited", nil), "test")
	if resp.Error != nil {
		t.Fatalf("first call: %v", resp.Error)
	}
	resp = gw.handleRequest(ctx, callRequest(2, "demo__limited", nil), "test")
	if resp.Error == nil || resp.Error.Code != mcp.ErrRateLimited {
		t.Errorf("expected rate limited, got %+v", resp.Error)
	}
}

func TestInitializeAndPing(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	ctx := context.Background()
	resp := gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "initialize"}, "test")
	if resp.Error != nil {
		t.Fatalf("initialize: %v", resp.Error)
	}
	var init mcp.InitializeResult
	if err := json.Unmarshal(resp.Result, &init); err != nil {
		t.Fatal(err)
	}
	if init.ServerInfo.Name != "mcpporter" {
		t.Errorf("server name = %q", init.ServerInfo.Name)
	}
	resp = gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 2, Method: "ping"}, "test")
	if resp.Error != nil {
		t.Fatalf("ping: %v", resp.Error)
	}
	resp = gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 3, Method: "nope"}, "test")
	if resp.Error == nil || resp.Error.Code != mcp.ErrMethodNotFound {
		t.Errorf("expected method not found, got %+v", resp.Error)
	}
}

func TestRedactSecrets(t *testing.T) {
	in := `{"headers":{"Authorization":"Bearer abc123","X-Custom":"ok"},"args":{"api_key":"k"}}`
	out := redactSecrets(in)
	if strings.Contains(out, "abc123") || strings.Contains(out, `"api_key":"k"`) {
		t.Errorf("secrets not redacted: %s", out)
	}
	if !strings.Contains(out, "REDACTED") {
		t.Errorf("no redaction marker: %s", out)
	}
	if !strings.Contains(out, `"X-Custom":"ok"`) {
		t.Errorf("non-secret clobbered: %s", out)
	}
}

func TestNoPrefixMode(t *testing.T) {
	cfg := testConfig()
	f := false
	cfg.Gate.ToolPrefix = &f
	gw := newTestGateway(t, cfg, defaultClients())
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "tools/list"}, "test")
	var out mcp.ToolsListResult
	_ = json.Unmarshal(resp.Result, &out)
	for _, tl := range out.Tools {
		if strings.Contains(tl.Name, "__") {
			t.Errorf("unexpected prefix in %q", tl.Name)
		}
	}
	// In no-prefix mode the "*" route sends everything to "other".
	resp = gw.handleRequest(context.Background(), callRequest(1, "echo", nil), "test")
	if resp.Error != nil {
		t.Fatalf("call: %v", resp.Error)
	}
}

func TestAuditLogWritten(t *testing.T) {
	// Use a real audit file to verify entries land on disk.
	path := t.TempDir() + "/audit.jsonl"
	auditLog, err := audit.New(path)
	if err != nil {
		t.Fatal(err)
	}
	gw := New(testConfig(), auditLog, "test")
	clients := defaultClients()
	for name, c := range clients {
		gw.clients[name] = c
	}
	if err := gw.RefreshTools(context.Background()); err != nil {
		t.Fatal(err)
	}
	gw.handleRequest(context.Background(), callRequest(1, "demo__echo", map[string]any{"secret": "s3cr3t"}), "test")
	_ = auditLog.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "s3cr3t") {
		t.Error("raw secret in audit log")
	}
	if !strings.Contains(string(data), "demo__echo") {
		t.Error("tool name missing from audit log")
	}
}

func TestSkillsListAggregationAndRenaming(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "skills/list"}, "test")
	if resp.Error != nil {
		t.Fatalf("skills/list: %v", resp.Error)
	}
	var out mcp.SkillsListResult
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Skills) != 2 {
		t.Fatalf("skills = %+v", out.Skills)
	}
	byName := map[string]mcp.Skill{}
	for _, s := range out.Skills {
		byName[s.SkillName()] = s
	}
	inv, ok := byName["demo-invoice-export"]
	if !ok {
		t.Fatalf("missing demo-invoice-export in %v", byName)
	}
	// Namespaced URI: the last path segment still equals the frontmatter name.
	if inv.URI != "skill://demo-invoice-export/SKILL.md" {
		t.Errorf("uri = %q", inv.URI)
	}
	if len(inv.Resources.Files) != 2 {
		t.Fatalf("resources = %+v", inv.Resources.Files)
	}
	if inv.Resources.Files[1].URI != "skill://demo-invoice-export/references/FIELDS.md" {
		t.Errorf("resource uri = %q", inv.Resources.Files[1].URI)
	}
	if inv.Resources.Files[1].Digest != "sha256:bbbb" || inv.Resources.Files[1].Size != 200 {
		t.Errorf("resource manifest not preserved: %+v", inv.Resources.Files[1])
	}
	if _, ok := byName["other-pdf"]; !ok {
		t.Errorf("missing other-pdf in %v", byName)
	}
	if gw.SkillCount() != 2 {
		t.Errorf("SkillCount = %d", gw.SkillCount())
	}
}

func TestSkillsGet(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	ctx := context.Background()
	params, _ := json.Marshal(mcp.GetSkillParams{URI: "skill://demo-invoice-export/SKILL.md"})
	resp := gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "skills/get", Params: params}, "test")
	if resp.Error != nil {
		t.Fatalf("skills/get: %v", resp.Error)
	}
	var skill mcp.Skill
	if err := json.Unmarshal(resp.Result, &skill); err != nil {
		t.Fatal(err)
	}
	if skill.SkillName() != "demo-invoice-export" {
		t.Errorf("name = %q", skill.SkillName())
	}
	// Unknown URI.
	params, _ = json.Marshal(mcp.GetSkillParams{URI: "skill://nope/SKILL.md"})
	resp = gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 2, Method: "skills/get", Params: params}, "test")
	if resp.Error == nil || resp.Error.Code != mcp.ErrInvalidParams {
		t.Errorf("expected invalid params, got %+v", resp.Error)
	}
}

func TestResourcesListAndRead(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	ctx := context.Background()
	resp := gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "resources/list"}, "test")
	if resp.Error != nil {
		t.Fatalf("resources/list: %v", resp.Error)
	}
	var list mcp.ResourcesListResult
	if err := json.Unmarshal(resp.Result, &list); err != nil {
		t.Fatal(err)
	}
	uris := map[string]bool{}
	for _, r := range list.Resources {
		uris[r.URI] = true
	}
	for _, want := range []string{
		"skill://demo-invoice-export/SKILL.md",
		"skill://demo-invoice-export/references/FIELDS.md",
		"skill://other-pdf/SKILL.md",
	} {
		if !uris[want] {
			t.Errorf("missing resource %q in %v", want, uris)
		}
	}
	// Read routes to the owning upstream with the original URI.
	params, _ := json.Marshal(mcp.ReadResourceParams{URI: "skill://demo-invoice-export/SKILL.md"})
	resp = gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 2, Method: "resources/read", Params: params}, "test")
	if resp.Error != nil {
		t.Fatalf("resources/read: %v", resp.Error)
	}
	var read mcp.ReadResourceResult
	if err := json.Unmarshal(resp.Result, &read); err != nil {
		t.Fatal(err)
	}
	if len(read.Contents) != 1 || read.Contents[0].Text != "# Invoice export\n" {
		t.Errorf("contents = %+v", read.Contents)
	}
	// Unknown URI.
	params, _ = json.Marshal(mcp.ReadResourceParams{URI: "skill://nope/SKILL.md"})
	resp = gw.handleRequest(ctx, &mcp.Request{JSONRPC: "2.0", ID: 3, Method: "resources/read", Params: params}, "test")
	if resp.Error == nil || resp.Error.Code != mcp.ErrInvalidParams {
		t.Errorf("expected invalid params, got %+v", resp.Error)
	}
}

func TestSkillsRouteFiltering(t *testing.T) {
	cfg := testConfig()
	cfg.Routes = []config.RouteConfig{{Pattern: "demo__echo", Upstream: "demo"}}
	gw := newTestGateway(t, cfg, defaultClients())
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "skills/list"}, "test")
	var out mcp.SkillsListResult
	_ = json.Unmarshal(resp.Result, &out)
	if len(out.Skills) != 0 {
		t.Errorf("skills should be hidden by routes, got %+v", out.Skills)
	}
}

func TestMalformedSkillSkipped(t *testing.T) {
	clients := defaultClients()
	clients["demo"].skills = append(clients["demo"].skills, mcp.Skill{
		URI:         "https://example.com/not-a-skill",
		Frontmatter: map[string]any{"name": "bad", "description": "bad"},
	})
	gw := newTestGateway(t, testConfig(), clients)
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "skills/list"}, "test")
	var out mcp.SkillsListResult
	_ = json.Unmarshal(resp.Result, &out)
	if len(out.Skills) != 2 {
		t.Errorf("malformed skill should be skipped, got %+v", out.Skills)
	}
}

func TestInitializeAdvertisesSkills(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "initialize"}, "test")
	var init mcp.InitializeResult
	if err := json.Unmarshal(resp.Result, &init); err != nil {
		t.Fatal(err)
	}
	if init.Capabilities.Resources == nil {
		t.Error("resources capability missing")
	}
	if _, ok := init.Capabilities.Extensions[mcp.SkillsExtensionID]; !ok {
		t.Errorf("skills extension missing from %+v", init.Capabilities.Extensions)
	}
}

func TestSkillNameSanitization(t *testing.T) {
	for in, want := range map[string]string{
		"demo":        "demo",
		"Demo_Server": "demo-server",
		"ACME Corp":   "acme-corp",
		"":            "",
	} {
		if got := sanitizeSkillName(in); got != want {
			t.Errorf("sanitizeSkillName(%q) = %q, want %q", in, got, want)
		}
	}
	if got := gatewaySkillName("Demo_Server", "pdf"); got != "demo-server-pdf" {
		t.Errorf("gatewaySkillName = %q", got)
	}
	if got := gatewaySkillName("!!!", "pdf"); got != "upstream-pdf" {
		t.Errorf("gatewaySkillName = %q", got)
	}
}

func taskTestClients() map[string]*mockClient {
	return map[string]*mockClient{
		"demo": {tools: []mcp.Tool{
			{Name: "slow", InputSchema: map[string]any{}},
		}, healthy: true},
	}
}

// taskTestConfig routes demo__slow through a caching route: task
// handles must never be served from (or stored in) that cache.
func taskTestConfig() *config.Config {
	return &config.Config{
		Gate:      config.GateConfig{Name: "test"},
		Upstreams: []config.UpstreamConfig{{Name: "demo", Transport: "stdio", Command: "x"}},
		Routes: []config.RouteConfig{
			{Pattern: "demo__slow", Upstream: "demo", Cache: true, CacheTTL: "1m"},
		},
	}
}

func taskRequest(id any, method, taskID string, input map[string]any) *mcp.Request {
	var params any
	switch method {
	case "tasks/update":
		params = mcp.UpdateTaskParams{TaskID: taskID, Input: input}
	case "tasks/cancel":
		params = mcp.CancelTaskParams{TaskID: taskID}
	default:
		params = mcp.GetTaskParams{TaskID: taskID}
	}
	raw, _ := json.Marshal(params)
	return &mcp.Request{JSONRPC: "2.0", ID: id, Method: method, Params: raw}
}

func TestToolsCallReturnsTaskHandle(t *testing.T) {
	clients := taskTestClients()
	gw := newTestGateway(t, taskTestConfig(), clients)
	ctx := context.Background()

	resp := gw.handleRequest(ctx, callRequest(1, "demo__slow", nil), "test")
	if resp.Error != nil {
		t.Fatalf("tools/call: %v", resp.Error)
	}
	var out mcp.CallToolResult
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		t.Fatal(err)
	}
	if !out.IsTask() || out.TaskID != "task-1" || out.Status != "working" {
		t.Errorf("task handle = %+v, want task-1/working", out)
	}
	if got := gw.TaskCount(); got != 1 {
		t.Errorf("TaskCount = %d, want 1", got)
	}

	// A second identical call must reach the upstream again: task
	// handles are never cached.
	resp = gw.handleRequest(ctx, callRequest(2, "demo__slow", nil), "test")
	if resp.Error != nil {
		t.Fatalf("tools/call 2: %v", resp.Error)
	}
	if clients["demo"].calls != 2 {
		t.Errorf("upstream calls = %d, want 2 (task handles must not be cached)", clients["demo"].calls)
	}
}

func TestTasksGetPollsOwningUpstream(t *testing.T) {
	clients := taskTestClients()
	gw := newTestGateway(t, taskTestConfig(), clients)
	ctx := context.Background()
	gw.handleRequest(ctx, callRequest(1, "demo__slow", nil), "test")

	resp := gw.handleRequest(ctx, taskRequest(2, "tasks/get", "task-1", nil), "test")
	if resp.Error != nil {
		t.Fatalf("tasks/get: %v", resp.Error)
	}
	var out mcp.TaskResult
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		t.Fatal(err)
	}
	if out.TaskID != "task-1" || out.Status != "working" {
		t.Errorf("tasks/get = %+v, want task-1/working", out)
	}

	// Once the upstream completes the task, polling returns the result.
	clients["demo"].tasks["task-1"].Status = "completed"
	raw, _ := json.Marshal(mcp.TextResult("done"))
	clients["demo"].tasks["task-1"].Result = raw
	resp = gw.handleRequest(ctx, taskRequest(3, "tasks/get", "task-1", nil), "test")
	if resp.Error != nil {
		t.Fatalf("tasks/get completed: %v", resp.Error)
	}
	_ = json.Unmarshal(resp.Result, &out)
	if out.Status != "completed" || out.Result == nil {
		t.Errorf("completed task = %+v, want completed with result", out)
	}
}

func TestTasksUnknownIDRejected(t *testing.T) {
	gw := newTestGateway(t, taskTestConfig(), taskTestClients())
	for _, method := range []string{"tasks/get", "tasks/cancel", "tasks/update"} {
		resp := gw.handleRequest(context.Background(), taskRequest(1, method, "nope", nil), "test")
		if resp.Error == nil {
			t.Errorf("%s with unknown task id: want error, got %+v", method, resp.Result)
		}
	}
}

func TestTasksCancelAndUpdate(t *testing.T) {
	clients := taskTestClients()
	gw := newTestGateway(t, taskTestConfig(), clients)
	ctx := context.Background()
	gw.handleRequest(ctx, callRequest(1, "demo__slow", nil), "test")

	resp := gw.handleRequest(ctx, taskRequest(2, "tasks/cancel", "task-1", nil), "test")
	if resp.Error != nil {
		t.Fatalf("tasks/cancel: %v", resp.Error)
	}
	var out mcp.TaskResult
	_ = json.Unmarshal(resp.Result, &out)
	if out.Status != "cancelled" {
		t.Errorf("cancelled task status = %q, want cancelled", out.Status)
	}

	// A fresh task can take new input while waiting.
	gw.handleRequest(ctx, callRequest(3, "demo__slow", nil), "test")
	resp = gw.handleRequest(ctx, taskRequest(4, "tasks/update", "task-1", map[string]any{"answer": "yes"}), "test")
	if resp.Error != nil {
		t.Fatalf("tasks/update: %v", resp.Error)
	}
	_ = json.Unmarshal(resp.Result, &out)
	if out.Status != "completed" || out.Result == nil {
		t.Errorf("updated task = %+v, want completed with result", out)
	}
}

func TestInitializeAdvertisesTasks(t *testing.T) {
	gw := newTestGateway(t, testConfig(), defaultClients())
	resp := gw.handleRequest(context.Background(), &mcp.Request{JSONRPC: "2.0", ID: 1, Method: "initialize"}, "test")
	var init mcp.InitializeResult
	if err := json.Unmarshal(resp.Result, &init); err != nil {
		t.Fatal(err)
	}
	if _, ok := init.Capabilities.Extensions[mcp.TasksExtensionID]; !ok {
		t.Errorf("tasks extension missing from %+v", init.Capabilities.Extensions)
	}
}
