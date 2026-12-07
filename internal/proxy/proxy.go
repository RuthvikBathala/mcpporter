// Package proxy is the mcpporter gateway core: it presents itself as a
// single MCP server to clients while routing tool calls to upstream MCP
// servers according to the configured routes.
package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/RuthvikBathala/mcpporter/internal/audit"
	"github.com/RuthvikBathala/mcpporter/internal/cache"
	"github.com/RuthvikBathala/mcpporter/internal/config"
	"github.com/RuthvikBathala/mcpporter/internal/mcp"
	"github.com/RuthvikBathala/mcpporter/internal/ratelimit"
	"github.com/RuthvikBathala/mcpporter/internal/upstream"
)

// toolRef maps a gateway-visible tool name to its upstream and original name.
type toolRef struct {
	upstream string
	original string
	route    config.RouteConfig
}

// skillRef maps a gateway-visible skill name to its upstream and the
// skill's original skill:// URI.
type skillRef struct {
	upstream    string
	originalURI string
}

// skillFileRef maps a gateway-visible skill file URI to its upstream
// and the file's original skill:// URI.
type skillFileRef struct {
	upstream string
	original string
}

// Gateway is an MCP server that proxies to upstream MCP servers.
type Gateway struct {
	cfg        *config.Config
	clients    map[string]upstream.Client
	mu         sync.RWMutex // guards tools, toolDefs, skills, skillDefs, skillFiles, tasks
	tools      map[string]toolRef
	toolDefs   map[string]mcp.Tool
	skills     map[string]skillRef
	skillDefs  map[string]mcp.Skill
	skillFiles map[string]skillFileRef
	// tasks maps a task id to the upstream that created it (SEP-2663).
	// Only tasks returned by the gateway's own tools/call are known;
	// a restart clears the registry, so pre-restart tasks must be
	// re-created by calling the tool again.
	tasks    map[string]string
	cache    *cache.Cache
	audit    *audit.Logger
	limiters map[string]*ratelimit.Limiter // keyed by route pattern
	started  time.Time
	version  string
	debug    bool
}

// New builds a gateway from cfg. Upstream clients are dialed lazily by
// Connect; construct with New, then Connect, then Serve*.
func New(cfg *config.Config, auditLog *audit.Logger, version string) *Gateway {
	g := &Gateway{
		cfg:        cfg,
		clients:    map[string]upstream.Client{},
		tools:      map[string]toolRef{},
		skillDefs:  map[string]mcp.Skill{},
		skills:     map[string]skillRef{},
		skillFiles: map[string]skillFileRef{},
		tasks:      map[string]string{},
		cache:      cache.New(),
		audit:      auditLog,
		limiters:   map[string]*ratelimit.Limiter{},
		started:    time.Now(),
		version:    version,
		debug:      cfg.Gate.Debug,
	}
	for _, r := range cfg.Routes {
		if r.RateLimit != nil {
			g.limiters[r.Pattern] = ratelimit.New(r.RateLimit.PerSecond, r.RateLimit.Burst)
		}
	}
	return g
}

// Connect dials every upstream and performs the MCP handshake.
func (g *Gateway) Connect(ctx context.Context) error {
	for _, u := range g.cfg.Upstreams {
		var (
			c   upstream.Client
			err error
		)
		switch u.Transport {
		case "stdio":
			c, err = upstream.NewStdio(u.Command, u.Args, u.Env)
		case "sse":
			c, err = upstream.NewSSE(u.URL, u.Headers)
		case "streamable-http":
			c, err = upstream.NewStreamableHTTP(u.URL, u.Headers)
		}
		if err != nil {
			return fmt.Errorf("dial upstream %q: %w", u.Name, err)
		}
		if _, err := c.Initialize(ctx); err != nil {
			_ = c.Close()
			return fmt.Errorf("upstream %q initialize: %w", u.Name, err)
		}
		g.clients[u.Name] = c
	}
	if err := g.RefreshTools(ctx); err != nil {
		return err
	}
	return g.RefreshSkills(ctx)
}

// RefreshTools rebuilds the aggregated tool catalog from all upstreams.
// Tools are prefixed with the upstream name (unless disabled) and only
// tools matching at least one route are exposed.
func (g *Gateway) RefreshTools(ctx context.Context) error {
	index := map[string]toolRef{}
	defs := map[string]mcp.Tool{}
	for _, u := range g.cfg.Upstreams {
		c := g.clients[u.Name]
		tools, err := c.ListTools(ctx)
		if err != nil {
			return fmt.Errorf("upstream %q tools/list: %w", u.Name, err)
		}
		for _, t := range tools {
			name := t.Name
			if g.cfg.Gate.PrefixEnabled() {
				name = u.Name + g.cfg.Gate.Separator() + t.Name
			}
			route := g.matchRoute(name)
			if route == nil {
				// No route matches: the tool stays hidden from clients.
				continue
			}
			index[name] = toolRef{upstream: u.Name, original: t.Name, route: *route}
			t.Name = name
			defs[name] = t
		}
	}
	g.mu.Lock()
	g.tools = index
	g.toolDefs = defs
	g.mu.Unlock()
	return nil
}

// RefreshSkills rebuilds the aggregated skill catalog from all
// upstreams (SEP-2640, Skills over MCP). Skills are renamed
// <upstream>-<name> and their skill:// URIs rewritten to match, and
// only skills matching at least one route are exposed. Upstreams
// without skills support contribute nothing; a skill whose URIs are
// not under its own skill:// prefix is skipped — it cannot be
// namespaced safely.
func (g *Gateway) RefreshSkills(ctx context.Context) error {
	index := map[string]skillRef{}
	defs := map[string]mcp.Skill{}
	files := map[string]skillFileRef{}
	for _, u := range g.cfg.Upstreams {
		c := g.clients[u.Name]
		skills, err := c.ListSkills(ctx)
		if err != nil {
			return fmt.Errorf("upstream %q skills/list: %w", u.Name, err)
		}
		for _, s := range skills {
			name := s.SkillName()
			if name == "" {
				continue
			}
			gwName := gatewaySkillName(u.Name, name)
			if g.matchRoute(gwName) == nil {
				// No route matches: the skill stays hidden from clients.
				continue
			}
			renamed, uriMap, ok := renameSkill(s, gwName)
			if !ok {
				continue
			}
			index[gwName] = skillRef{upstream: u.Name, originalURI: s.URI}
			defs[gwName] = renamed
			for newURI, origURI := range uriMap {
				files[newURI] = skillFileRef{upstream: u.Name, original: origURI}
			}
		}
	}
	g.mu.Lock()
	g.skills = index
	g.skillDefs = defs
	g.skillFiles = files
	g.mu.Unlock()
	return nil
}

// gatewaySkillName namespaces a skill as <upstream>-<name>. SEP-2640
// (via the Agent Skills spec) allows only lowercase letters, digits,
// and hyphens in skill names, so the tool separator ("__") is unusable
// here and the upstream name is sanitized to that alphabet.
func gatewaySkillName(upstream, name string) string {
	if sanitized := sanitizeSkillName(upstream); sanitized != "" {
		return sanitized + "-" + name
	}
	return "upstream-" + name
}

// sanitizeSkillName lowercases s and rewrites every run of characters
// outside [a-z0-9-] as a single hyphen, trimming leading/trailing
// hyphens.
func sanitizeSkillName(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	lastDash := true // avoid a leading hyphen
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
			lastDash = r == '-'
		} else if !lastDash {
			b.WriteRune('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// renameSkill rewrites a skill's gateway-visible name and skill://
// URIs. The skill path becomes the gateway name, so the last path
// segment still equals the frontmatter name (SEP-2640). It returns the
// renamed skill plus a renamed-URI -> original-URI map for
// resources/read routing, or ok=false when a URI is not under the
// skill's own skill:// prefix.
func renameSkill(s mcp.Skill, gwName string) (mcp.Skill, map[string]string, bool) {
	prefix := strings.TrimSuffix(s.URI, "/SKILL.md")
	if prefix == s.URI || !strings.HasPrefix(prefix, "skill://") {
		return mcp.Skill{}, nil, false
	}
	rewrite := func(uri string) (string, bool) {
		rel, ok := strings.CutPrefix(uri, prefix+"/")
		if !ok {
			return "", false
		}
		return "skill://" + gwName + "/" + rel, true
	}
	renamed := s
	newURI, ok := rewrite(s.URI)
	if !ok {
		return mcp.Skill{}, nil, false
	}
	uriMap := map[string]string{newURI: s.URI}
	renamed.URI = newURI
	frontmatter := make(map[string]any, len(s.Frontmatter))
	for k, v := range s.Frontmatter {
		frontmatter[k] = v
	}
	frontmatter["name"] = gwName
	renamed.Frontmatter = frontmatter
	if !s.Resources.Dynamic {
		files := make([]mcp.SkillResource, 0, len(s.Resources.Files))
		for _, f := range s.Resources.Files {
			newFileURI, ok := rewrite(f.URI)
			if !ok {
				return mcp.Skill{}, nil, false
			}
			uriMap[newFileURI] = f.URI
			f.URI = newFileURI
			files = append(files, f)
		}
		renamed.Resources.Files = files
	}
	return renamed, uriMap, true
}

// matchRoute returns the first route whose glob matches name.
func (g *Gateway) matchRoute(name string) *config.RouteConfig {
	for i := range g.cfg.Routes {
		r := &g.cfg.Routes[i]
		if ok, _ := filepath.Match(r.Pattern, name); ok {
			return r
		}
	}
	return nil
}

// ServeStdio serves the MCP protocol on stdin/stdout. Logs go to stderr.
func (g *Gateway) ServeStdio(ctx context.Context) error {
	return g.serveStream(ctx, os.Stdin, os.Stdout)
}

func (g *Gateway) serveStream(ctx context.Context, r io.Reader, w io.Writer) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	bw := bufio.NewWriter(w)
	for sc.Scan() {
		line := sc.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}
		g.debugDump("client -> gateway", line)
		var req mcp.Request
		if err := json.Unmarshal(line, &req); err != nil {
			resp := mcp.NewErrorResponse(nil, mcp.ErrParse, "parse error")
			g.writeResponse(bw, resp)
			continue
		}
		if req.IsNotification() {
			g.handleNotification(&req)
			continue
		}
		resp := g.handleRequest(ctx, &req, "stdio")
		g.writeResponse(bw, resp)
	}
	return sc.Err()
}

func (g *Gateway) writeResponse(w *bufio.Writer, resp *mcp.Response) {
	raw, err := json.Marshal(resp)
	if err != nil {
		return
	}
	g.debugDump("gateway -> client", raw)
	raw = append(raw, '\n')
	_, _ = w.Write(raw)
	_ = w.Flush()
}

// ServeHTTP serves JSON-RPC over HTTP POST /mcp (one request per POST).
func (g *Gateway) ServeHTTP() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		var req mcp.Request
		if err := json.Unmarshal(body, &req); err != nil {
			writeJSON(w, mcp.NewErrorResponse(nil, mcp.ErrParse, "parse error"))
			return
		}
		if req.IsNotification() {
			g.handleNotification(&req)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		resp := g.handleRequest(r.Context(), &req, "http")
		writeJSON(w, resp)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, resp *mcp.Response) {
	w.Header().Set("Content-Type", "application/json")
	raw, _ := json.Marshal(resp)
	_, _ = w.Write(raw)
}

func (g *Gateway) handleNotification(req *mcp.Request) {
	// Currently no client notifications require action.
	_ = req
}

// handleRequest dispatches one JSON-RPC request.
func (g *Gateway) handleRequest(ctx context.Context, req *mcp.Request, client string) *mcp.Response {
	switch req.Method {
	case "initialize":
		return mcp.NewResultResponse(req.ID, mcp.InitializeResult{
			ProtocolVersion: mcp.ProtocolVersion,
			ServerInfo:      mcp.ServerInfo{Name: gatewayName(), Version: g.version},
			Capabilities: mcp.Capabilities{
				Tools:     map[string]any{},
				Resources: map[string]any{},
				Extensions: map[string]any{
					// Skills over MCP (SEP-2640). An empty object means
					// skills support without directory reading; the
					// gateway serves skill files through resources/read
					// but does not implement resources/directory/read.
					mcp.SkillsExtensionID: map[string]any{},
					// Tasks (SEP-2663): the gateway passes task
					// handles from upstreams through and implements
					// tasks/get, tasks/cancel, and tasks/update.
					mcp.TasksExtensionID: map[string]any{},
				},
			},
		})
	case "ping":
		return mcp.NewResultResponse(req.ID, map[string]any{})
	case "tools/list":
		return g.handleToolsList(req)
	case "tools/call":
		return g.handleToolsCall(ctx, req, client)
	case "tasks/get":
		return g.handleTasksGet(ctx, req)
	case "tasks/cancel":
		return g.handleTasksCancel(ctx, req)
	case "tasks/update":
		return g.handleTasksUpdate(ctx, req)
	case "skills/list":
		return g.handleSkillsList(req)
	case "skills/get":
		return g.handleSkillsGet(req)
	case "resources/list":
		return g.handleResourcesList(req)
	case "resources/read":
		return g.handleResourcesRead(ctx, req)
	default:
		return mcp.NewErrorResponse(req.ID, mcp.ErrMethodNotFound, "method not found: "+req.Method)
	}
}

func gatewayName() string { return "mcpporter" }

func (g *Gateway) handleToolsList(req *mcp.Request) *mcp.Response {
	g.mu.RLock()
	defer g.mu.RUnlock()
	tools := make([]mcp.Tool, 0, len(g.toolDefs))
	for _, t := range g.toolDefs {
		tools = append(tools, t)
	}
	return mcp.NewResultResponse(req.ID, mcp.ToolsListResult{Tools: tools})
}

// handleSkillsList returns the aggregated skill catalog. Skills are
// served from the catalog built by RefreshSkills, so this is a local
// read with no upstream round trip.
func (g *Gateway) handleSkillsList(req *mcp.Request) *mcp.Response {
	g.mu.RLock()
	defer g.mu.RUnlock()
	names := make([]string, 0, len(g.skillDefs))
	for name := range g.skillDefs {
		names = append(names, name)
	}
	sort.Strings(names)
	skills := make([]mcp.Skill, 0, len(names))
	for _, name := range names {
		skills = append(skills, g.skillDefs[name])
	}
	return mcp.NewResultResponse(req.ID, mcp.SkillsListResult{Skills: skills})
}

// handleSkillsGet returns one skill entry by its gateway skill:// URI.
func (g *Gateway) handleSkillsGet(req *mcp.Request) *mcp.Response {
	var params mcp.GetSkillParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "invalid params: "+err.Error())
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, s := range g.skillDefs {
		if s.URI == params.URI {
			return mcp.NewResultResponse(req.ID, s)
		}
	}
	return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "unknown skill: "+params.URI)
}

// handleResourcesList returns the skill files the gateway serves:
// one resource per file in every exposed skill's manifest.
func (g *Gateway) handleResourcesList(req *mcp.Request) *mcp.Response {
	g.mu.RLock()
	defer g.mu.RUnlock()
	uris := make([]string, 0, len(g.skillFiles))
	for uri := range g.skillFiles {
		uris = append(uris, uri)
	}
	sort.Strings(uris)
	resources := make([]mcp.Resource, 0, len(uris))
	for _, uri := range uris {
		resources = append(resources, mcp.Resource{
			URI:      uri,
			Name:     uri[strings.LastIndex(uri, "/")+1:],
			MimeType: mimeTypeForSkillFile(uri),
		})
	}
	return mcp.NewResultResponse(req.ID, mcp.ResourcesListResult{Resources: resources})
}

// handleResourcesRead reads one skill file from the upstream that
// owns it. Only URIs from an exposed skill's manifest are readable.
func (g *Gateway) handleResourcesRead(ctx context.Context, req *mcp.Request) *mcp.Response {
	var params mcp.ReadResourceParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "invalid params: "+err.Error())
	}
	g.mu.RLock()
	ref, ok := g.skillFiles[params.URI]
	g.mu.RUnlock()
	if !ok {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "unknown resource: "+params.URI)
	}
	result, err := g.clients[ref.upstream].ReadResource(ctx, ref.original)
	if err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "upstream error: "+err.Error())
	}
	return mcp.NewResultResponse(req.ID, result)
}

// taskUpstream returns the upstream client that created taskID, or
// false when the gateway never handed out that task id.
func (g *Gateway) taskUpstream(taskID string) (upstream.Client, bool) {
	g.mu.RLock()
	name, ok := g.tasks[taskID]
	g.mu.RUnlock()
	if !ok {
		return nil, false
	}
	c, ok := g.clients[name]
	return c, ok
}

// handleTasksGet polls a background task through the upstream that
// created it (SEP-2663).
func (g *Gateway) handleTasksGet(ctx context.Context, req *mcp.Request) *mcp.Response {
	var params mcp.GetTaskParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "invalid params: "+err.Error())
	}
	c, ok := g.taskUpstream(params.TaskID)
	if !ok {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "unknown task: "+params.TaskID)
	}
	result, err := c.GetTask(ctx, params.TaskID)
	if err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "upstream error: "+err.Error())
	}
	return mcp.NewResultResponse(req.ID, result)
}

// handleTasksCancel cancels a background task (SEP-2663).
func (g *Gateway) handleTasksCancel(ctx context.Context, req *mcp.Request) *mcp.Response {
	var params mcp.CancelTaskParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "invalid params: "+err.Error())
	}
	c, ok := g.taskUpstream(params.TaskID)
	if !ok {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "unknown task: "+params.TaskID)
	}
	result, err := c.CancelTask(ctx, params.TaskID)
	if err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "upstream error: "+err.Error())
	}
	return mcp.NewResultResponse(req.ID, result)
}

// handleTasksUpdate sends new input to a task waiting on input
// (SEP-2663).
func (g *Gateway) handleTasksUpdate(ctx context.Context, req *mcp.Request) *mcp.Response {
	var params mcp.UpdateTaskParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "invalid params: "+err.Error())
	}
	c, ok := g.taskUpstream(params.TaskID)
	if !ok {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "unknown task: "+params.TaskID)
	}
	result, err := c.UpdateTask(ctx, params.TaskID, params.Input)
	if err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "upstream error: "+err.Error())
	}
	return mcp.NewResultResponse(req.ID, result)
}

// mimeTypeForSkillFile guesses a resource's MIME type from its file
// extension; unknown extensions report no MIME type.
func mimeTypeForSkillFile(uri string) string {
	ext := ""
	if i := strings.LastIndex(uri, "."); i >= 0 {
		ext = strings.ToLower(uri[i:])
	}
	switch ext {
	case ".md":
		return "text/markdown"
	case ".txt":
		return "text/plain"
	case ".json":
		return "application/json"
	case ".py":
		return "text/x-python"
	default:
		return ""
	}
}

func (g *Gateway) handleToolsCall(ctx context.Context, req *mcp.Request, clientID string) *mcp.Response {
	var params mcp.CallToolParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "invalid params: "+err.Error())
	}
	g.mu.RLock()
	ref, ok := g.tools[params.Name]
	g.mu.RUnlock()
	if !ok {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInvalidParams, "unknown tool: "+params.Name)
	}

	start := time.Now()
	auditEntry := audit.Entry{
		Client:   clientID,
		Tool:     params.Name,
		ArgsHash: audit.ArgsHash(params.Arguments),
		Upstream: ref.upstream,
		Cache:    "bypass",
	}

	// Rate limiting.
	if lim, ok := g.limiters[ref.route.Pattern]; ok {
		if !lim.Allow(params.Name) {
			auditEntry.Status = "rate_limited"
			auditEntry.LatencyMs = time.Since(start).Milliseconds()
			g.audit.Log(auditEntry)
			return mcp.NewErrorResponse(req.ID, mcp.ErrRateLimited, "rate limit exceeded for tool "+params.Name)
		}
	}

	// Cache lookup.
	if ref.route.Cache {
		key := cache.Key(params.Name, params.Arguments)
		if raw, hit := g.cache.Get(key); hit {
			auditEntry.Status = "ok"
			auditEntry.Cache = "hit"
			auditEntry.LatencyMs = time.Since(start).Milliseconds()
			g.audit.Log(auditEntry)
			return &mcp.Response{JSONRPC: "2.0", ID: req.ID, Result: raw}
		}
		auditEntry.Cache = "miss"
	}

	c := g.clients[ref.upstream]
	result, err := c.CallTool(ctx, ref.original, params.Arguments)
	auditEntry.LatencyMs = time.Since(start).Milliseconds()
	if err != nil {
		auditEntry.Status = "error"
		g.audit.Log(auditEntry)
		return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "upstream error: "+err.Error())
	}

	// A task handle (SEP-2663) is not a result: register it so the
	// client can poll it with tasks/get, never cache it (the handle
	// is single-use state, not a reusable answer), and pass it
	// through untouched.
	if result.IsTask() {
		g.mu.Lock()
		g.tasks[result.TaskID] = ref.upstream
		g.mu.Unlock()
		auditEntry.Status = "task"
		g.audit.Log(auditEntry)
		raw, merr := json.Marshal(result)
		if merr != nil {
			return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "marshal error: "+merr.Error())
		}
		return &mcp.Response{JSONRPC: "2.0", ID: req.ID, Result: raw}
	}

	auditEntry.Status = "ok"
	g.audit.Log(auditEntry)

	raw, merr := json.Marshal(result)
	if merr != nil {
		return mcp.NewErrorResponse(req.ID, mcp.ErrInternal, "marshal error: "+merr.Error())
	}
	if ref.route.Cache {
		g.cache.Set(cache.Key(params.Name, params.Arguments), raw, ref.route.CacheTTLDuration())
	}
	return &mcp.Response{JSONRPC: "2.0", ID: req.ID, Result: raw}
}

// Close shuts down upstream connections and the audit log.
func (g *Gateway) Close() error {
	var first error
	for name, c := range g.clients {
		if err := c.Close(); err != nil && first == nil {
			first = fmt.Errorf("close upstream %q: %w", name, err)
		}
	}
	if err := g.audit.Close(); err != nil && first == nil {
		first = err
	}
	return first
}

// CacheStats exposes cache counters for the admin endpoint.
func (g *Gateway) CacheStats() cache.Stats { return g.cache.Stats() }

// UpstreamHealth reports per-upstream health.
func (g *Gateway) UpstreamHealth() map[string]bool {
	out := map[string]bool{}
	for name, c := range g.clients {
		out[name] = c.Healthy()
	}
	return out
}

// ToolCount returns the number of aggregated tools.
func (g *Gateway) ToolCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.tools)
}

// SkillCount returns the number of aggregated skills.
func (g *Gateway) SkillCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.skills)
}

// TaskCount returns the number of background tasks the gateway is
// currently tracking (SEP-2663).
func (g *Gateway) TaskCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.tasks)
}

// Uptime returns how long the gateway has been running.
func (g *Gateway) Uptime() time.Duration { return time.Since(g.started) }

// Version returns the gateway version.
func (g *Gateway) Version() string { return g.version }

// debugDump writes a JSON-RPC frame to stderr with secrets redacted.
func (g *Gateway) debugDump(dir string, raw json.RawMessage) {
	if !g.debug {
		return
	}
	fmt.Fprintf(os.Stderr, "[mcpporter] %s: %s\n", dir, redactSecrets(string(raw)))
}

// redactSecrets masks values of keys that look like secrets.
func redactSecrets(s string) string {
	lower := strings.ToLower(s)
	_ = lower
	// Simple approach: redact JSON string values for sensitive keys.
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return s
	}
	redactValue(v)
	raw, err := json.Marshal(v)
	if err != nil {
		return s
	}
	return string(raw)
}

func redactValue(v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			lk := strings.ToLower(k)
			if strings.Contains(lk, "token") || strings.Contains(lk, "secret") ||
				strings.Contains(lk, "password") || strings.Contains(lk, "authorization") ||
				strings.Contains(lk, "api_key") || strings.Contains(lk, "apikey") {
				t[k] = "***REDACTED***"
			} else {
				redactValue(val)
			}
		}
	case []any:
		for _, e := range t {
			redactValue(e)
		}
	}
}
