# mcpporter

[![CI](https://github.com/RuthvikBathala/mcpporter/actions/workflows/ci.yml/badge.svg)](https://github.com/RuthvikBathala/mcpporter/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/go-1.21%2B-blue)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**The control plane for MCP servers. One gateway, every tool — with routing, secret injection, caching, audit logging, and rate limiting.**

## The problem

MCP adoption looks like this in practice: a dozen servers configured per client, API keys pasted into every client config, no idea which tools are actually called, and no way to share one setup across Claude Code, Claude Desktop, and Cursor. Every client holds secrets; nothing is observable.

mcpporter sits between your MCP clients and your upstream servers and fixes that:

```
┌─────────────┐      ┌──────────────────────────────────────────────┐      ┌──────────────┐
│ Claude Code │      │                  mcpporter                   │      │    github    │
│ Claude      ├─────►│  routing · auth injection · cache · audit ·   ├─────►│   postgres   │
│ Desktop     │ stdio│  rate limiting · admin API                   │ stdio│  filesystem  │
│ Cursor      │      └──────────────────────────────────────────────┘  HTTP └──────────────┘
└─────────────┘                         │
                                        ▼
                                  /healthz /status
```

- **One endpoint** — clients connect once; the gateway aggregates `tools/list` across all upstreams (with collision-safe `server__tool` prefixing), plus their Skills over MCP (`skills/list`, SEP-2640) as `server-skill` with the skill files served through `resources/read`, and passes through background Tasks (SEP-2663) with `tasks/get` / `tasks/cancel` / `tasks/update`.
- **Secrets stay server-side** — upstream API keys are injected from the gateway's environment (`${GITHUB_TOKEN}`); clients never hold them.
- **Caching** — repeated tool calls are served from cache with per-route TTLs.
- **Audit log** — every call is logged as JSONL (arguments are hashed, never stored raw).
- **Rate limiting** — per-route token buckets return proper MCP errors when exceeded.
- **Admin API** — `/healthz` and `/status` with uptime, upstream health, and cache stats.

## Quickstart

```bash
# Build both binaries
go build -o /tmp/mcpporter ./cmd/mcpporter
go build -o /tmp/echo-server ./examples/echo-server

# Check your config and upstream connectivity
/tmp/mcpporter validate --config examples/gate.yaml
# ✓ demo                 2 tools, 0 skills

# Start the gateway (MCP over stdio, admin on :18080)
/tmp/mcpporter serve --config examples/gate.yaml
```

Point any MCP client at it (example `mcp.json` for Claude Code):

```json
{
  "mcpServers": {
    "porter": { "command": "/tmp/mcpporter", "args": ["serve", "--config", "/path/to/gate.yaml"] }
  }
}
```

Try it manually:

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"t","version":"0"}}}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"demo__echo","arguments":{"text":"hello"}}}' \
| /tmp/mcpporter serve --config examples/gate.yaml 2>/dev/null
```

## Configuration

`gate.yaml` reference:

```yaml
gate:
  name: my-gate
  tool_prefix: true        # demo__echo instead of echo (default true)
  prefix_separator: "__"   # default "__"

upstreams:
  - name: github
    transport: stdio
    command: npx
    args: ["-y", "@modelcontextprotocol/server-github"]
    env:
      GITHUB_PERSONAL_ACCESS_TOKEN: "${GITHUB_TOKEN}"  # injected from gateway env
  - name: remote
    # Streamable HTTP: single POST endpoint, replies are JSON or SSE
    # streams. The client is dual-era: it probes stateless
    # (2026-07-28+) servers with server/discover and speaks the
    # per-request _meta protocol with no session, and falls back to
    # the 2025-03-26 initialize handshake + Mcp-Session-Id for legacy
    # servers. Use transport: sse with an /sse URL for legacy
    # HTTP+SSE servers (deprecated upstream since 2025-03-26).
    transport: streamable-http
    url: https://mcp.example.com/mcp
    headers:
      Authorization: "Bearer ${MCP_TOKEN}"

routes:
  - pattern: "github__*"   # glob on the gateway-visible tool name; first match wins
    upstream: github
    cache: true
    cache_ttl: 5m
    rate_limit: { per_second: 10, burst: 30 }
  - pattern: "*"
    upstream: remote

admin:
  listen: 127.0.0.1:8080  # GET /healthz, GET /status (empty = disabled)

audit:
  path: /var/log/mcpporter.jsonl  # JSONL; args are SHA-256 hashed, never raw
```

CLI:

```
mcpporter serve --config gate.yaml [--debug]   # run the gateway (stdio)
mcpporter validate --config gate.yaml          # check config + upstream health
mcpporter version
```

`--debug` dumps JSON-RPC frames to stderr with secret-like values redacted.

## Skills over MCP (SEP-2640)

Servers that publish Agent Skills (a `SKILL.md` plus supporting files, announced 24 Nov 2026
and now in public beta in Claude/Claude Code) have their skills aggregated by the gateway
alongside their tools:

- `skills/list` returns every exposed skill, renamed `<upstream>-<skill>` (e.g. a `pdf`
  skill on upstream `docs` appears as `docs-pdf`). The hyphen form is required: SEP-2640
  skill names allow only lowercase letters, digits, and hyphens, so the `__` tool separator
  would be invalid. Skill `skill://` URIs are rewritten to match the renamed skill.
- `skills/get` returns one skill entry by its gateway `skill://` URI.
- `resources/list` / `resources/read` serve the skill files, so clients can actually load a
  skill's `SKILL.md` and references. Only files from an exposed skill's manifest are readable.
- The gateway advertises the `resources` capability and the `io.modelcontextprotocol/skills`
  extension in `initialize`; `/status` reports the skill count.
- The same route globs that gate tools gate skills: a skill whose renamed name matches no
  route stays hidden. Upstreams without skills support (they answer `skills/list` with
  method-not-found) contribute nothing and do not break the gateway.

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"t","version":"0"}}}' \
  '{"jsonrpc":"2.0","id":2,"method":"skills/list"}' \
  '{"jsonrpc":"2.0","id":3,"method":"resources/read","params":{"uri":"skill://docs-pdf/SKILL.md"}}' \
| /tmp/mcpporter serve --config examples/gate.yaml 2>/dev/null
```

## Tasks (SEP-2663)

Some tool calls take minutes — a build, a data export, an enrichment job. With the Tasks
extension (final, generally available in Claude/Claude Code since 24 Nov 2026), the server
answers at once with a task handle instead of blocking, and the client polls for the result.
The gateway passes task handles through untouched:

- `tools/call` may return `{"resultType":"task","taskId":"...","status":"working",
  "pollIntervalMs":...}` instead of a result. The gateway registers the task id, never
  caches the handle (it is single-use state, not a reusable answer), and returns it as-is.
- `tasks/get` polls the task through the upstream that created it; a completed task carries
  the tool result nested under `result`. `tasks/cancel` cancels it; `tasks/update` sends new
  input to a task waiting on input (`input_required`).
- The gateway advertises the `io.modelcontextprotocol/tasks` extension in `initialize` and
  declares tasks support in its own client capabilities, so stateless upstreams may answer
  it with task handles. Over Streamable HTTP the task id travels as the `Mcp-Name` routing
  header, so a load balancer can route the poll to the instance holding the task.
- `/status` reports the number of tasks currently tracked. Only tasks created through the
  gateway's own `tools/call` are known, and the registry is in-memory: a gateway restart
  clears it, so a pre-restart task must be re-created by calling the tool again.

## Admin API

- `GET /healthz` → `{"ok":true}`
- `GET /status` → version, uptime, tool, skill, and task counts, per-upstream health, cache stats:

```json
{"version":"0.1.0","uptime":"2h3m4s","tools":42,"skills":3,"tasks":1,
 "upstreams":{"github":true,"remote":false},
 "cache":{"hits":120,"misses":35,"size":28}}
```

## Architecture

```
cmd/mcpporter/      CLI (serve / validate / version)
internal/
  mcp/              JSON-RPC 2.0 framing + MCP types (initialize, tools/list, tools/call)
  config/           gate.yaml loading, ${ENV} expansion, validation
  upstream/         MCP clients: stdio (subprocess), Streamable HTTP
                    (dual-era: stateless 2026-07-28 via server/discover,
                    legacy handshake + sessions), and legacy SSE transports
  proxy/            gateway core: aggregation, prefixing, routing, cache,
                    rate limiting, audit, debug redaction; Skills over MCP
                    aggregation (skills/list, skills/get, skill resources);
                    Tasks pass-through (SEP-2663); stdio + HTTP serving
  cache/            TTL cache keyed by (tool, canonical args hash)
  audit/            append-only JSONL audit log (args hashed, never raw)
  ratelimit/        per-tool token buckets
  admin/            /healthz + /status HTTP endpoint
examples/
  gate.yaml         runnable example config
  echo-server/      tiny demo MCP server (Go, stdio)
```

The gateway speaks raw JSON-RPC 2.0 directly — no MCP SDK dependency — so the
entire dependency tree is `yaml.v3` + `cobra`.

## Roadmap

- Stateless era on the gateway side: answer `server/discover` and accept
  per-request `_meta` from clients (upstream side already speaks
  2026-07-28 — see above)
- Stateless `server/discover` probe for stdio upstreams (with the spec's
  fallback-to-`initialize` rules and a bounded probe timeout)
- `subscriptions/listen` support for stateless change notifications
- Hot-reload of `gate.yaml` on SIGHUP
- Per-client API keys on the gateway side
- Prometheus `/metrics`
- Tool approval policies (require confirmation for destructive tools)

## Contributing

Issues and PRs welcome. Run the full check before pushing:

```bash
go build ./... && go vet ./... && go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
