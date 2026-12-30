# Application Passport — X-Ray

## 1. Identity

| Field | Value |
|---|---|
| Component | X-Ray (`xray`) |
| Description | Agentic memory substrate for local and Kubernetes use: typed memory as `MemoryCell` custom resources, semantic + keyword search, a code graph, an embedded web UI, MCP server, REST API, SSE stream and a Gemini Live voice WebSocket; `xray graph serve-snapshots` serves offline map snapshots plus per-tenant agent memory over MCP |
| Repo | https://github.com/triageagent-dev/x-ray (public) |
| Registry | ghcr.io/triageagent-dev/xray |
| Version | v2.24.3 |
| Go module | github.com/triageagent-dev/x-ray/v2 |
| Helm chart | charts/xray, version 2.0.0, appVersion v2.0.0 |
| CRD | xray.triageagent.dev/v1 `MemoryCell` (short name `mcell`, namespaced) |
| Owner | triageagent-dev (GitHub organization) |
| License | Apache-2.0 |
| Passport date | 2026-12-04 |
| Passport coverage | Rows on the snapshot server (`xray graph serve-snapshots`) verified at v2.13.1; rows on the main server (`xray serve`: voice, OAuth, REST, MCP) carried from the 2026-10-29 passport (v2.4.0) |
| Audit status | No CRITICAL, HIGH or MEDIUM code findings open in the snapshot server; LOW findings open; scanner reports no CRITICAL, HIGH or MEDIUM entry |
| Code review | Snapshot-server multitenancy reviewed 2026-12-04 and its MEDIUM findings fixed in v2.13.1; main server not re-reviewed |

## 2. Classification

| Field | Value |
|---|---|
| Class | Service (HTTP server with an in-process Kubernetes controller for `MemoryCell`); second mode `xray graph serve-snapshots` (HTTP MCP and UI server over map snapshots) |
| Type | Memory service + MCP server + voice agent (uses models) |
| Capabilities | Memory read/write/search (keyword, semantic), REST API, SSE live events, MCP tools, Gemini Live voice with tool calls, OAuth 2.1 authorization server for MCP (optional), code-graph read tools from mental maps, mental-map OCI pull, `xray graph` CLI (CGO build only) |
| Snapshot-server capabilities | MCP read tools over maps loaded from snapshot files or `mental_map` cells; browser graph UI with `/ws` live feed; `remember`, `forget`, `recall` into a notes map; per-tenant memory at `/mcp/t/<tenant>`; admin tools at `/mcp/admin`; Claude Code memory files written to and read from a per-tenant directory |
| Model role | Voice conversation model with function calling (Gemini Live); embedding model for retrieval. The snapshot server calls an embedding model only (queries and notes); it calls no generation model |
| Runtime | Kubernetes Deployment (1 replica default), or a local process |
| Public accessibility | Service type ClusterIP; HTTPRoute and Ingress templates disabled by default; MCP on a public host is opt-in (`mcp.exposeOnPublicHost`) |
| Production data access | Read/write: MemoryCell resources and their status in the release namespace; read: all Secrets in the release namespace |
| PII | User display name, hashed SSO identifier (SHA-256 prefix), voice transcripts, private user notes and session memories; tenant memories written by agents (free text, Claude Code project and memory file content) |
| Sensitivity | Private per-user notes (`scope=private`), session tokens persisted in the system configuration cell status (HMAC-hashed, identity AES-GCM encrypted), OAuth client credentials, MCP bearer token; agent token hashes (SHA-256) and grants in the tenant access store |
| Sign-in providers | GitHub OAuth (`--github-org` required, optional team), Microsoft Entra OAuth (`--azure-tenant-id` required), Google OAuth (`--google-domain` required, checked on the ID token `hd` claim; ID token `iss`, `aud`, `exp` and `email_verified` also checked; user id `google:<sub>`), generic OpenID Connect (`--oidc-group` required, checked on the ID token groups claim; `https` issuer and endpoints except on localhost; discovery, JWKS signature, `iss`, `aud`, `azp`, `exp`, `nonce` and `sub`; PKCE S256; user id `oidc:<sub>`); `--allow-any-user` admits every account of a provider |
| MCP authentication | Static shared bearer secret (Secret named by `--mcp-token-secret`), or OAuth 2.1 with PKCE S256, dynamic client registration, EdDSA JWT access tokens (`--mcp-oauth`); signing key and session HMAC key derived from the OAuth client secrets of the configured providers (GitHub, Entra, Google, OIDC) |
| MCP scopes | `xray:memory.read`, `xray:memory.write` |
| Snapshot-server authentication | Agent bearer tokens (`xat_` + 32 random bytes, base64url) looked up by SHA-256 hash in the access store; token lifetime `-agent-token-ttl` default 90d (`never` allowed); browser sign-in at `/login` with a server-side session (random 32-byte id, in memory, 12 h) |
| Snapshot-server modes | Open: loopback listen address, no `-require-token` and no `-allowed-hosts` entry beyond this machine (tenant chosen by path, no token). Auth: `-require-token` (every route needs an agent token except `/healthz`). Neither: non-loopback listen address with no `-require-token` (tenant paths need a token; plain routes follow `-auth-token-file`) |
| Tenancy model | Tenant key `^[a-z0-9][a-z0-9._-]{0,62}$`; tenant memory is the map `mem.<key>`; an agent holds a list of tenant keys or `*`; an agent has an admin flag; admin tools at `/mcp/admin` |
| Tenant admin tools | `tenant_list`, `tenant_create`, `tenant_set_flush_dir`, `tenant_delete`, `agent_list`, `agent_create`, `agent_grant`, `agent_revoke_grant`, `agent_rotate`, `agent_set_ttl`, `agent_delete` |
| First admin | Created at start when no unexpired admin agent exists: agent `admin`, tenants `*`, admin flag set; token printed once on stderr; only the hash is stored |
| Tenant store backends | SQLite file (`-store-path`; folder 0700, file 0600) or MemoryCell objects in the release namespace (`-store cells`; one cell per note, per tenant and per agent) |
| Memory files | With a tenant flush directory: `<dir>/<project>/memory/<name>.md` and a line in `<dir>/<project>/memory/MEMORY.md`; files 0600, directories 0755; the directory is read back every `-memory-sync-interval` (default 10 s) |
| Dev mode | `--dev` (chart value `dev`, default false): sign-in off, CORS any origin, built-in user `dev`; refused at startup together with a sign-in provider; warns when not listening on loopback |

## 3. Artifact

| Field | Value |
|---|---|
| Form | OCI image (single static binary `xray`) and Helm chart |
| Language | Go 1.27.3; UI in TypeScript (Next.js 16 static export, React 18) |
| Build tool | ko (`.ko.yaml`, CGO_ENABLED=0) for the image; `make build`, `make graph-build` (CGO, Tree-sitter) for local binaries |
| Base image | cgr.dev/chainguard/static:latest (no digest pin) |
| Embedded UI | Next.js export embedded with `go:embed` (internal/webui), served with a per-document script hash CSP |
| Runtime user | Base image default non-root user; no `securityContext` set in the chart |
| Sidecar image | ghcr.io/triageagent-dev/nomic-embed:v1.18.1-4ccc0ff (tag, no digest), native sidecar, model nomic-embed-text-v1.5 Q8_0 GGUF |
| Image pull policy | Always (chart default); IfNotPresent in `examples/values-snapshots-cells.yaml` |
| Image signing / attestation | None configured in the workflows |
| CI | GitHub Actions (build.yml, release.yml), workflow permissions `contents: read` plus job-level overrides, actions pinned by major-version tag |
| Go library packages | Module github.com/triageagent-dev/x-ray/v2: `pkg/memory`, `pkg/memstore`, `pkg/memstore/index`, `pkg/memstore/hub`, `pkg/memstore/cellsync`, `pkg/memstore/memtest`, `pkg/codegraph`, `pkg/xray`; private-item owner carried as a `user:<hash>` tag |
| Snapshot format | gzip + gob, optionally wrapped in age (X25519 recipients, chunked ChaCha20-Poly1305) |
| Chart values for the snapshot server | `strategy`, `extraVolumes`, `extraVolumeMounts`; `examples/values-snapshots-cells.yaml` (args `graph serve-snapshots -addr=:80 -store=cells -require-token`, ClusterIP service, no Ingress, embedder sidecar) |

## 4. AI / LLM Supply Chain

| Item | Value | Note |
|---|---|---|
| Voice model | gemini-3.8-live (flag `--voice-model`; `system_configuration.voiceModel` overrides) | Gemini Live bidirectional audio over WebSocket; main server |
| Voice backend | Vertex AI (`--gcp-project`, `--voice-location`) or Google AI API (`--gemini-api-key`) | Affective dialog never sent to `gemini-3*` models |
| Embedding model (chart default) | nomic-embed-text via in-pod llama.cpp sidecar, 256 dims | OpenAI-compatible endpoint on localhost:8090 |
| Embedding model (flag default) | gemini-embedding-001 via Vertex AI, 128 dims | Used when `--gcp-project` is set without an endpoint |
| Embedding model (snapshot server) | `-embedding-endpoint` default http://localhost:8090, `-embedding-model` default `nomic`, `-embedding-dims` default 256 | Embeds search and routing queries and each remembered note; must match the snapshots' fingerprint |
| LLM auth (Vertex) | Workload Identity / application default credentials | Chart annotates the ServiceAccount with `iam.gke.io/gcp-service-account` |
| LLM auth (Google AI) | API key from `--gemini-api-key` | Chart value `voice.geminiApiKey` exists and is not rendered into the Deployment |
| Voice tools | get_memory, list_memory, search_memory, get_memory_context, save_memory, end_session; fetch_memory, recent_memory, delete_memory (signed-in users); upsert_memory (users in `writeAllowedUsers`); search_graph tools when a mental map is loaded; tools of remote MCP servers listed in `system_configuration` | Allowlist from `voiceConfig.enabledTools` |
| Snapshot-server MCP tools | search_graph, search_graph_docs, get_graph_node, get_graph_impact, get_graph_risk, get_graph_stats, update_code_graph, list_skills, get_skill, recall, remember, forget | Same set on `/mcp` and `/mcp/t/<tenant>`; `remember` on a tenant path takes project, name, description and type for a Claude Code memory, or title, attrs and ttl for a free note |
| Per-answer / per-session tool-call bound | 6 / 40 (`end_session` and `save_memory` excluded) | internal/xray/voice.go; main server |
| Per-turn output token cap | `--voice-max-output-tokens`, default 8192 | 0 = unlimited |
| Per-user daily audio-token cap | `--user-daily-audio-token-limit` default 500000 (0 = unlimited); `system_configuration.maxUserDailyAudioTokens` overrides when non-zero | Chart default for the CR value: 0 |
| Concurrent voice sessions | `--max-concurrent-voice` default 20 (0 = unlimited); slot reserved before the session starts | |
| Voice session start rate limit | Per user (or client IP), burst 5, refill 1 per 6 s | |
| WebSocket frame cap | 1 MiB | |
| Tool result size budget | `--headroom-content-limit` default 0 (disabled); `maxItemContentChars` in the CR overrides | |
| System prompt source | `system_configuration` MemoryCell (`voiceConfig.systemPrompt`); built-in default when empty | Display name of the caller appended after control-character stripping and 128-character cap |
| Prompt context from memory | Newest 10 private notes and 3 session memories of the caller, 240 characters each, appended to the system prompt | |
| Input/output guardrail classifier | None present | |
| Snapshot-server limits | Embedding input cap `-embedding-max-input-chars` default 8192; remembered-note embedding text cut to 1200 characters; recall limit capped; no per-agent or per-tenant rate limit or quota; no request body size cap | |
| Egress: Vertex AI / Gemini API | Gemini Live WebSocket and embeddings; Workload Identity or API key | |
| Egress: embedding endpoint | `--embedding-endpoint` (chart: http://localhost:8090); optional credentials from env `EMBEDDING_API_KEY` (Bearer) and `EMBEDDING_HEADERS` (chart: Secret `embedding.secretName`), sent to that origin only (scheme, host and port) | No credentials when both are unset |
| Egress: remote MCP servers | URLs from `mcp.servers` in `system_configuration`; bearer token from a named Secret | |
| Egress: OTLP | `--otel-endpoint` (gRPC), optional bearer token from Secret; spans carry session id, hashed user id, transcripts and tool arguments (clipped) | Disabled when the flag is empty |
| Egress: OCI registry (snapshot server) | Registry host named by a `mental_map` cell's `graphRef` (digest-pinned); credentials from the Google keychain (Workload Identity or metadata server), the dockerconfigjson Secret named by `-registry-pull-secret`, or the process docker config | Pull timeout 2 min; artifact file cap 256 MiB |
| Egress: Kubernetes API (snapshot server) | `-store cells`: list/get/create/update/delete of MemoryCells in the store namespace; access records polled every 3 s, `mental_map` cells every `-map-cells-interval` (default 30 s) | |

## 5. Privileges

| Scope | Resource | Verbs | Note |
|---|---|---|---|
| Role `<release>-secret-reader` (namespace) | secrets (all in namespace) | get, list, watch | Process caches Secret contents for MCP token, OTLP token and remote MCP token lookup |
| Role `<release>-secret-reader` (namespace) | xray.triageagent.dev memorycells | get, list, watch, create, update, patch, delete | Also holds the snapshot server's tenant, agent and note cells with `-store cells` |
| Role `<release>-secret-reader` (namespace) | xray.triageagent.dev memorycells/status | get, update, patch | Session set, OAuth client registrations and usage counters are written to the system configuration cell status |
| Role `<release>-secret-reader` (namespace) | coordination.k8s.io leases | get, list, watch, create, update | Rendered when `leaderElect` is true or `replicaCount` is above 1 |
| ServiceAccount | `<release>` in `.Values.namespace` | | Annotated for a GCP service account via Workload Identity |
| ClusterRole / ClusterRoleBinding | None | | |
| Controller manager cache | Single namespace (`--namespace`) | | Leader election off by default, metrics and health probe binders off |
| Local process (non-cluster) | Reads age identity file (`--mental-maps-snapshot-key`, `XRAY_SNAPSHOT_KEY`), snapshot directory (`--mental-maps-dir`), kubeconfig when present | | |
| `xray graph serve` | Reads the repository paths it is given; writes snapshots when `-writable` | | Loopback listener by default |
| `xray graph serve-snapshots` files | Reads `-snapshot-dir`; reads and writes `-store-path`; with `-writable` writes snapshots and re-indexes files under served repository roots; with a flush directory reads and writes `<dir>/*/memory/*.md` and `MEMORY.md` | | Flush directory is an absolute clean path set by an admin agent or `-memory-flush-dir` |
| `xray graph serve-snapshots` agent grants | Agent with a tenant list: `/mcp/t/<tenant>` for each, plus the UI and live feed for shared maps and those tenants' memory. Agent with `*`: every tenant, the plain `/mcp`, `/metrics`, all UI data. Agent with the admin flag: `/mcp/admin` | | Applies in auth mode; in open mode `/mcp/t/<tenant>` needs no token |
| `xray graph agent-token` | Opens the SQLite store file directly; creates or deletes an agent; prints the token on stdout | | |

## 6. Network Surface

| Port | Protocol | Exposed by | Purpose | Deployed auth |
|---|---|---|---|---|
| 80 (chart `--http-address=:80`; flag default :8080) | HTTP | Service port 80 | Embedded UI, REST `/v1/*`, SSE `/v1/memory/events`, voice WebSocket `/v1/voice`, `/healthz` | Session cookie or bearer from GitHub/Entra/Google/OIDC sign-in; public paths: `/v1/auth/*`, `/v1/version`, `/v1/categories`, `/healthz`, `/manifest.json`, `/sw.js`. No auth under `--dev`. Process exits at startup without a sign-in provider, `--public-url` and (with MCP address set) an MCP token secret, unless `--dev` |
| 80 (when `--mcp-oauth`) | HTTP | Service port 80 | `/mcp`, `/authorize`, `/token`, `/register`, `/.well-known/*` | OAuth JWT (audience bound) or static shared secret on `/mcp`; discovery, `/register`, `/token` public; `/authorize` needs a session cookie and `writeAllowedUsers` membership (bypassed under `--dev`) |
| 8083 | HTTP | Service port `mcp` (when `mcp.enabled` and OAuth off) | Standalone MCP server (streamable HTTP) | Static shared bearer secret from the Secret named by `--mcp-token-secret`; fail-closed when empty; per-IP rate limit 5 req/s, burst 20 |
| 8085 (when mesh enabled) | HTTP, mutual TLS | Headless mesh Service `<release>-mesh` | Replica mesh of the main server | Mutual TLS with a chart-generated self-signed certificate |
| 9090 | HTTP | Pod annotation `prometheus.io/scrape` | `/metrics` (Prometheus) | None |
| 8090 | HTTP | Pod-local (sidecar) | Embedding endpoint | None |
| `-addr` of serve-snapshots (default 127.0.0.1:8085; example values `:80`) | HTTP | Service port 80 in the example values | `/mcp`, `/mcp/t/<tenant>`, `/mcp/admin`, `/ui`, `/ws`, `/projects`, `/graph`, `/search`, `/node`, `/status`, `/version`, `/metrics`, `/login`, `/logout`, `/healthz` | Auth mode: agent bearer token on every route but `/healthz`, `/login`, `/logout`; `/mcp/t/*` and `/mcp/admin` accept a bearer token only; UI routes (GET `/ui`, `/ws`, `/projects`, `/graph`, `/search`, `/node`, `/status`, `/version`) accept any agent and filter by its grants; every other route needs an agent with `*`. Open mode: tenant paths need no token; `/mcp/admin` needs an admin token. The plain `/mcp` shows no tenant memory in every mode |
| Host and Origin checks of serve-snapshots | HTTP | Loopback listen address, or any `-allowed-hosts` entry | Host header must be loopback or listed; Origin header must equal the request Host or be in `-allowed-origins` | Applies to every route but `/healthz` |
| `/login` of serve-snapshots | HTTP | Browser | Form with one password field; POST body `token`, 4096-byte cap; CSP `default-src 'none'`, `frame-ancestors 'none'`; `X-Frame-Options: DENY`; `Cache-Control: no-store` | Cookie `xray_session`: HttpOnly, SameSite=Strict, Secure when the request is TLS or `X-Forwarded-Proto` is https; expires at 12 h or at token expiry; session resolved to the agent by token hash on each request |
| Gateway / Ingress | HTTPS | `httpRoute.enabled`, `ingress.enabled` (both false by default); optional Cloud Armor backend policy | Public host routing to port 80; `/mcp` to 8083 only with `mcp.exposeOnPublicHost` or `mcp.hostname` | TLS terminated at gateway; HSTS sent when `X-Forwarded-Proto` is https |
| Response headers | | All responses | `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, CSP; HTML documents carry a CSP with `script-src 'self' blob:` plus SHA-256 hashes of their inline scripts | Main server |
| CORS | | `--public-url` origin only; any origin under `--dev` | Credentials not allowed | Main server |
| Request body cap | | `--max-request-bytes` 1 MiB (non-WebSocket routes) | | Main server; on the snapshot server only `/login` has a cap |
| HTTP server timeouts | | Snapshot server | No read, header or write timeout configured | |
| Cookies | | `xray_session` (HttpOnly, Secure, SameSite=Lax, 24 h), `xray_oauth_state` (HttpOnly, Secure, SameSite=Lax, 10 min) | | Main server |
| Egress hosts | | github.com, api.github.com, login.microsoftonline.com, graph.microsoft.com, oauth2.googleapis.com (Google sign-in token exchange), the OIDC issuer named by `--oidc-issuer` (discovery, token exchange, JWKS), Vertex AI / Gemini API, OCI registry named by a mental-map `graphRef`, OTLP endpoint, remote MCP server URLs, Kubernetes API server (snapshot server with `-store cells`) | | |

## 7. Dependency Vulnerabilities

| Ecosystem | Manifest | Components (SBOM) | CRITICAL | HIGH | MEDIUM | LOW | UNKNOWN |
|---|---|---|---|---|---|---|---|
| Go | go.mod | 144 | 0 | 0 | 0 | 0 | 1 |
| npm | ui/package-lock.json | 203 | 0 | 0 | 0 | 0 | 0 |
| Go (nested module) | adapters/adk/go.mod | 137 | 0 | 0 | 0 | 0 | 1 |

| Scan detail | Value |
|---|---|
| SBOM format | CycloneDX 1.6 (syft), `bin/sbom/` (not committed) |
| Scanner | trivy (vuln scanner), 2026-12-05, offline run against the local vulnerability database dated 2026-12-02 |
| UNKNOWN entry | golang.org/x/crypto 0.58.0, GO-2026-5932 (openpgp package); `golang.org/x/crypto/openpgp` is not in the compiled package set of either Go module |
