// Package mcp implements the JSON-RPC 2.0 framing and the subset of the
// Model Context Protocol (MCP) types that mcpporter needs to act as both a
// server (facing MCP clients) and a client (facing upstream MCP servers).
//
// MCP is JSON-RPC 2.0 under the hood: requests carry an id, notifications
// don't, and responses echo the request id.
package mcp

import (
	"encoding/json"
	"fmt"
)

// JSON-RPC 2.0 error codes.
const (
	ErrParse          = -32700
	ErrInvalidRequest = -32600
	ErrMethodNotFound = -32601
	ErrInvalidParams  = -32602
	ErrInternal       = -32603
	// ErrRateLimited is a server-defined error code mcpporter returns when a
	// tool call is rejected by the rate limiter.
	ErrRateLimited = -32000
	// ErrHeaderMismatch (2026-07-28, SEP-2243): the Streamable HTTP
	// routing headers disagree with the JSON-RPC body.
	ErrHeaderMismatch = -32020
	// ErrUnsupportedProtocolVersion (2026-07-28, SEP-2575): the server
	// does not implement the requested protocol version. The error data
	// carries {"supported": [...], "requested": "..."}.
	ErrUnsupportedProtocolVersion = -32022
)

// ProtocolVersion is the MCP protocol version mcpporter advertises to
// legacy (handshake-era) servers and clients. 2025-03-26 is the revision
// that introduced the Streamable HTTP transport (replacing the legacy
// HTTP+SSE transport).
const ProtocolVersion = "2025-03-26"

// StatelessProtocolVersion is the first stateless ("modern era") MCP
// revision, 2026-07-28. It removes the initialize handshake and
// protocol-level sessions (SEP-2575, SEP-2567): every request carries
// its protocol version and client capabilities in params._meta, and
// servers advertise themselves via the server/discover RPC instead.
const StatelessProtocolVersion = "2026-07-28"

// Reserved params._meta keys for stateless (2026-07-28+) requests and
// results.
const (
	MetaProtocolVersion    = "io.modelcontextprotocol/protocolVersion"
	MetaClientInfo         = "io.modelcontextprotocol/clientInfo"
	MetaClientCapabilities = "io.modelcontextprotocol/clientCapabilities"
	MetaServerInfo         = "io.modelcontextprotocol/serverInfo"
)

// IsStatelessVersion reports whether v is a stateless-era revision
// (2026-07-28 or later). MCP versions are YYYY-MM-DD strings, so a
// lexicographic comparison is a chronological one.
func IsStatelessVersion(v string) bool { return v >= StatelessProtocolVersion }

// ClientCapabilities are the capabilities a client declares. In the
// stateless era they travel in every request's _meta instead of once
// in the initialize handshake.
type ClientCapabilities struct {
	Extensions map[string]any `json:"extensions,omitempty"`
}

// ClientMeta builds the _meta object a stateless request must carry:
// the protocol version and client capabilities (required), plus the
// client identity (SHOULD identify, per SEP-2575). It declares
// support for the Tasks extension (SEP-2663): a server may only
// answer a tool call with a task handle when the client declared
// support, so without this the gateway would never receive tasks
// from stateless upstreams.
func ClientMeta(version string) map[string]any {
	return map[string]any{
		MetaProtocolVersion: version,
		MetaClientCapabilities: ClientCapabilities{Extensions: map[string]any{
			TasksExtensionID: map[string]any{},
		}},
		MetaClientInfo: ClientInfo{Name: "mcpporter", Version: "0.1.0"},
	}
}

// WithClientMeta returns params (a struct, map, or nil) re-marshaled
// with the stateless _meta object merged in under the "_meta" key.
func WithClientMeta(params any, version string) (json.RawMessage, error) {
	obj := map[string]any{}
	if params != nil {
		raw, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, fmt.Errorf("stateless params must be a JSON object: %w", err)
		}
	}
	obj["_meta"] = ClientMeta(version)
	return json.Marshal(obj)
}

// DiscoverResult is the result of the stateless-era server/discover
// RPC: the replacement for the initialize handshake's advertisement.
// The server identity lives in _meta, not a top-level field.
type DiscoverResult struct {
	ResultType        string       `json:"resultType,omitempty"`
	SupportedVersions []string     `json:"supportedVersions"`
	Capabilities      Capabilities `json:"capabilities"`
	Instructions      string       `json:"instructions,omitempty"`
	// CacheableResult fields (SEP-2549).
	TTLMs      int64  `json:"ttlMs,omitempty"`
	CacheScope string `json:"cacheScope,omitempty"`
	Meta       struct {
		ServerInfo *ServerInfo `json:"io.modelcontextprotocol/serverInfo,omitempty"`
	} `json:"_meta,omitempty"`
}

// ServerInfo returns the server identity from the discover result's
// _meta, or nil if the server did not include one.
func (d *DiscoverResult) ServerInfo() *ServerInfo { return d.Meta.ServerInfo }

// Supports reports whether the server advertises version v.
func (d *DiscoverResult) Supports(v string) bool {
	for _, s := range d.SupportedVersions {
		if s == v {
			return true
		}
	}
	return false
}

// UnsupportedVersionData is the data payload of an
// UnsupportedProtocolVersionError (-32022).
type UnsupportedVersionData struct {
	Supported []string `json:"supported"`
	Requested string   `json:"requested"`
}

// ParseUnsupportedVersion extracts the supported-version list from an
// RPC error, reporting whether it is an UnsupportedProtocolVersionError
// — the "recognized modern error" that identifies a stateless-era
// server during dual-era detection.
func ParseUnsupportedVersion(e *RPCError) ([]string, bool) {
	if e == nil || e.Code != ErrUnsupportedProtocolVersion {
		return nil, false
	}
	var data UnsupportedVersionData
	if err := json.Unmarshal(e.Data, &data); err != nil {
		return nil, true // recognized code, unparsable data
	}
	return data.Supported, true
}

// Request is a JSON-RPC 2.0 request. When ID is nil the message is a
// notification and no response is expected.
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// IsNotification reports whether the request carries no id.
func (r *Request) IsNotification() bool { return r.ID == nil }

// Response is a JSON-RPC 2.0 response.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// RPCError is a JSON-RPC 2.0 error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("json-rpc error %d: %s", e.Code, e.Message)
}

// NewErrorResponse builds an error response for req.
func NewErrorResponse(id any, code int, msg string) *Response {
	return &Response{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &RPCError{Code: code, Message: msg},
	}
}

// NewResultResponse builds a success response for req, marshaling result.
func NewResultResponse(id any, result any) *Response {
	raw, err := json.Marshal(result)
	if err != nil {
		return NewErrorResponse(id, ErrInternal, "failed to marshal result: "+err.Error())
	}
	return &Response{JSONRPC: "2.0", ID: id, Result: raw}
}

// ClientInfo identifies an MCP client during initialization.
type ClientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

// ServerInfo identifies an MCP server during initialization.
type ServerInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// InitializeParams are sent by the client as the first request.
type InitializeParams struct {
	ProtocolVersion string     `json:"protocolVersion"`
	ClientInfo      ClientInfo `json:"clientInfo"`
}

// InitializeResult is the server's answer to initialize.
type InitializeResult struct {
	ProtocolVersion string       `json:"protocolVersion"`
	ServerInfo      ServerInfo   `json:"serverInfo"`
	Capabilities    Capabilities `json:"capabilities"`
}

// Capabilities advertises what the server supports.
type Capabilities struct {
	Tools      map[string]any `json:"tools,omitempty"`
	Resources  map[string]any `json:"resources,omitempty"`
	Prompts    map[string]any `json:"prompts,omitempty"`
	Extensions map[string]any `json:"extensions,omitempty"`
}

// MarshalJSON emits a capability key when its map is non-nil — even
// when empty, since an empty object advertises support — and omits nil
// maps. (With plain `omitempty` an empty-but-set map would be dropped,
// so a server that set Tools to {} would silently advertise no tools.)
func (c Capabilities) MarshalJSON() ([]byte, error) {
	out := map[string]any{}
	if c.Tools != nil {
		out["tools"] = c.Tools
	}
	if c.Resources != nil {
		out["resources"] = c.Resources
	}
	if c.Prompts != nil {
		out["prompts"] = c.Prompts
	}
	if c.Extensions != nil {
		out["extensions"] = c.Extensions
	}
	return json.Marshal(out)
}

// SkillsExtensionID is the extension identifier for Skills over MCP
// (SEP-2640, final): io.modelcontextprotocol/skills. A server that
// declares it must also declare the resources capability and implement
// skills/list and skills/get; skill files are served through
// resources/read.
const SkillsExtensionID = "io.modelcontextprotocol/skills"

// TasksExtensionID is the extension identifier for the Tasks
// extension (SEP-2663, final): io.modelcontextprotocol/tasks. A
// server that declares it may answer a tool call with a task handle
// (resultType "task") instead of a result, and implements tasks/get,
// tasks/cancel, and tasks/update so clients can poll, cancel, or
// feed input to the running task.
const TasksExtensionID = "io.modelcontextprotocol/tasks"

// SkillResource is one file in a skill's manifest: its resource URI,
// sha256 digest, and byte size (SEP-2640).
type SkillResource struct {
	URI    string `json:"uri"`
	Digest string `json:"digest"`
	Size   int64  `json:"size"`
}

// SkillResources is a skill's file manifest: either the complete list
// of files, or the string "dynamic" when the server computes the list
// per request (SEP-2640).
type SkillResources struct {
	Dynamic bool
	Files   []SkillResource
}

// UnmarshalJSON accepts either a file list or the string "dynamic".
func (r *SkillResources) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		if s != "dynamic" {
			return fmt.Errorf("skill resources must be a file list or \"dynamic\"")
		}
		r.Dynamic = true
		r.Files = nil
		return nil
	}
	var files []SkillResource
	if err := json.Unmarshal(data, &files); err != nil {
		return err
	}
	r.Dynamic = false
	r.Files = files
	return nil
}

// MarshalJSON writes "dynamic" or the file list.
func (r SkillResources) MarshalJSON() ([]byte, error) {
	if r.Dynamic {
		return json.Marshal("dynamic")
	}
	if r.Files == nil {
		return json.Marshal([]SkillResource{})
	}
	return json.Marshal(r.Files)
}

// Skill is one entry returned by skills/list or skills/get (SEP-2640):
// the URI of its SKILL.md, the SKILL.md frontmatter (name and
// description required), and the manifest of its files.
type Skill struct {
	URI         string         `json:"uri"`
	Frontmatter map[string]any `json:"frontmatter"`
	Resources   SkillResources `json:"resources,omitempty"`
}

// SkillName returns the skill's name from its frontmatter.
func (s Skill) SkillName() string {
	if s.Frontmatter == nil {
		return ""
	}
	name, _ := s.Frontmatter["name"].(string)
	return name
}

// SkillsListResult is the result of skills/list. ResultType, TTLMs and
// CacheScope are stateless-era (2026-07-28) fields; legacy servers omit
// them, and a missing ResultType means "complete".
type SkillsListResult struct {
	Skills     []Skill `json:"skills"`
	ResultType string  `json:"resultType,omitempty"`
	TTLMs      int64   `json:"ttlMs,omitempty"`
	CacheScope string  `json:"cacheScope,omitempty"`
}

// GetSkillParams are the parameters of skills/get: the URI of the
// skill's SKILL.md.
type GetSkillParams struct {
	URI string `json:"uri"`
}

// Resource is an MCP resource definition.
type Resource struct {
	URI      string `json:"uri"`
	Name     string `json:"name,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
}

// ResourcesListResult is the result of resources/list.
type ResourcesListResult struct {
	Resources []Resource `json:"resources"`
}

// ReadResourceParams are the parameters of resources/read.
type ReadResourceParams struct {
	URI string `json:"uri"`
}

// ResourceContent is one item of a resources/read result.
type ResourceContent struct {
	URI      string `json:"uri"`
	MimeType string `json:"mimeType,omitempty"`
	Text     string `json:"text,omitempty"`
	Blob     string `json:"blob,omitempty"`
}

// ReadResourceResult is the result of resources/read.
type ReadResourceResult struct {
	Contents []ResourceContent `json:"contents"`
}

// Tool is an MCP tool definition.
type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	InputSchema map[string]any `json:"inputSchema"`
}

// ToolsListResult is the result of tools/list. ResultType, TTLMs and
// CacheScope are stateless-era (2026-07-28) fields; legacy servers omit
// them, and a missing ResultType means "complete".
type ToolsListResult struct {
	Tools      []Tool `json:"tools"`
	ResultType string `json:"resultType,omitempty"`
	TTLMs      int64  `json:"ttlMs,omitempty"`
	CacheScope string `json:"cacheScope,omitempty"`
}

// CallToolParams are the parameters of tools/call.
type CallToolParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments,omitempty"`
}

// ContentBlock is a single block of tool result content.
type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

// CallToolResult is the result of tools/call.
type CallToolResult struct {
	Content []ContentBlock `json:"content,omitempty"`
	IsError bool           `json:"isError,omitempty"`
	// ResultType is a stateless-era (2026-07-28) field: "complete" for
	// ordinary results; absent on legacy results, meaning "complete".
	// "task" means the upstream is running the call in the background
	// (SEP-2663) — see the Task* fields below.
	ResultType string `json:"resultType,omitempty"`
	// Task-handle fields, present when ResultType == "task": the id
	// the client polls with tasks/get, the task's current status
	// (working, input_required, completed, failed, cancelled), how
	// often to poll, and how long the handle stays valid.
	TaskID         string `json:"taskId,omitempty"`
	Status         string `json:"status,omitempty"`
	PollIntervalMs int64  `json:"pollIntervalMs,omitempty"`
	TTLMs          int64  `json:"ttlMs,omitempty"`
}

// IsTask reports whether this result is a task handle (SEP-2663)
// rather than a completed tool result.
func (r *CallToolResult) IsTask() bool { return r.ResultType == "task" && r.TaskID != "" }

// TaskResult is the result of tasks/get, tasks/cancel, or
// tasks/update (SEP-2663). Result carries the completed tool result
// (a CallToolResult) once Status is "completed"; it is absent while
// the task is still working.
type TaskResult struct {
	TaskID         string          `json:"taskId"`
	Status         string          `json:"status"`
	PollIntervalMs int64           `json:"pollIntervalMs,omitempty"`
	TTLMs          int64           `json:"ttlMs,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
}

// GetTaskParams are the parameters of tasks/get: the id from a task
// handle returned by tools/call.
type GetTaskParams struct {
	TaskID string `json:"taskId"`
}

// CancelTaskParams are the parameters of tasks/cancel.
type CancelTaskParams struct {
	TaskID string `json:"taskId"`
}

// UpdateTaskParams are the parameters of tasks/update: new input for
// a task waiting on input (status "input_required").
type UpdateTaskParams struct {
	TaskID string         `json:"taskId"`
	Input  map[string]any `json:"input,omitempty"`
}

// TextResult is a convenience constructor for a single text block result.
func TextResult(text string) *CallToolResult {
	return &CallToolResult{Content: []ContentBlock{{Type: "text", Text: text}}}
}

// ErrorResult is a convenience constructor for a failed tool result.
func ErrorResult(text string) *CallToolResult {
	return &CallToolResult{Content: []ContentBlock{{Type: "text", Text: text}}, IsError: true}
}
