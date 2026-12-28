# The code graph

`xray graph` is the derived half of X-Ray's memory. It parses repositories, documentation and Kubernetes manifests into one semantic graph (symbols, call edges, imports, doc sections), snapshots the graph to disk, and serves it over MCP. An agent asks structural questions instead of grepping: who calls this, what breaks if I change it, where was this decided. The pipeline is described in [graph-pipeline.md](graph-pipeline.md).

It runs on a laptop with no cluster and no database, or in a cluster next to the memory server. Embeddings come from an OpenAI-compatible `/v1/embeddings` endpoint you run (llama.cpp, Ollama, vLLM or LM Studio). Nothing else leaves the host.

| Question | Grep | `xray graph` |
|---|---|---|
| Where is X implemented? | many hits, most irrelevant | ranked by meaning |
| Who calls X? | textual matches, including comments | resolved call edges |
| Who calls X, and who calls those? | none | `get_graph_impact` with `direction=callers` and `exclude_tests=true` |
| What breaks if I change X? | none | `get_graph_impact` blast radius |
| Is this change risky? | none | `get_graph_risk` LOW, MEDIUM or HIGH |
| Why was it done this way? | none | `search_graph_docs` over ADRs and READMEs |

## Two builds

Only the Tree-sitter parser needs a C toolchain, so CGO is the boundary. The parse sub-commands are stubbed in the static build and exit with a message pointing at the CGO build.

| | static (`make build`) | CGO (`make graph-build`) |
|---|---|---|
| `serve-snapshots`, `servicemap`, `search`, `impact`, `services`, `update`, `status`, `build`, `install`, `keygen`, `dump <snapshot>` | yes | yes |
| `serve`, `snapshot`, `dump <repo-dir>` (these parse) | no | yes |

The static build is what runs in a cluster. The CGO build is for workstations and for the CI job that builds snapshots.

## Quickstart

```bash
make graph-build                                   # bin/xray-parser
bin/xray-parser graph serve -repo myapp=/path/to/myapp
```

`serve` parses and embeds on start, holds the graph in memory and re-indexes on edit, listening on `127.0.0.1:8084`. Register it with the agent, for Claude Code in `.mcp.json`:

```json
{ "mcpServers": { "xray": { "type": "http", "url": "http://localhost:8084/mcp" } } }
```

`xray graph install -dir <repo>` drops four skills (explore-codebase, review-changes, debug-issue, refactor-safely) and a post-edit hook into the repository's `.claude/`, so the graph re-indexes itself as files change.

## Snapshots

Build the graph once, offline, into a portable `<label>.graph.gob.gz` (embeddings included), then serve it from anywhere. No parser, no re-embedding, fast cold start.

```bash
bin/xray-parser graph snapshot -repo myapp=/path/to/myapp -snapshot-dir ~/.xray-maps
bin/xray graph serve-snapshots -snapshot-dir ~/.xray-maps
```

One `serve-snapshots` process serves many maps. A search with no `map` is routed by meaning to the best-matching one. `-writable` lets the server edit a worked copy, flush it back on eviction and shutdown, and keep agent notes (below).

**In the memory server.** `xray --mental-maps-dir <dir>` loads the same snapshots into the memory server, so one endpoint answers both `search_memory` and `search_graph`, and the voice layer gets code tools. A `MemoryCell` that carries a graph in `data.graph` registers as a map without a restart. For a graph too large for a cell (about 480 nodes), `data.graphRef` holds a digest-pinned OCI reference instead, say a `make maps-image` image, and the server pulls it, with the credentials of `--registry-pull-secret` for a private registry, and registers the same way. An encrypted snapshot opens with `--mental-maps-snapshot-key`. The maps have a graph page at `/v1/maps/` (the `/ui` page with its map selector), behind the same sign-in as the API. Cell: `kind: mental_map`, `subject: <map label>`, `data: {graphRef: {mime: text/plain, bytes: "ghcr.io/you/maps@sha256:..."}}`.

**Maps image.** `make maps-image MAPS="a b"` packs snapshots into a local OCI image tarball (a scratch image with `/maps/*.graph.gob.gz`). Push it to a registry and point a `mental_map` cell at it by digest (`data.graphRef`): the memory server pulls it and registers the map. The target never pushes; it prints the command to do so.

**Catalog maps.** `xray graph servicemap -in catalog.json -label name` builds a map from people, services or records instead of code. Pass `-summary` so the map can be routed to: a catalog has no README to describe it. `xray graph services <snapshot>` goes the other way and derives a service catalog from a code map.

## Encrypted snapshots

A snapshot is gzip over gob, and `strings` reads every field back. When maps travel as OCI images, `xray graph keygen -out snapshot.key` makes an age identity and prints its public recipient. Builders pass the recipient (`-snapshot-recipient`, `$XRAY_SNAPSHOT_RECIPIENT`); servers hold the identity (`-snapshot-key`, `$XRAY_SNAPSHOT_KEY`, or `--mental-maps-snapshot-key` on the memory server).

The key reads and the recipient writes. A map read encrypted is re-encrypted to the identity's own public key on every flush, and the flush refuses rather than write plaintext. The identity encrypts nothing else, so a plaintext map and the notes map stay plaintext. An encrypted map found with no matching key is skipped with a warning that names the flag. This protects the file at rest, not the MCP API: the running server holds every map in memory.

## MCP tools

All read tools carry the read-only, non-destructive and idempotent annotations. Replies are lean: 5 pointers by default and at most 20, and `limit` is the only size control.

| Tool | Arguments | Purpose |
|---|---|---|
| `search_graph` | `query`, `limit`, `map` | Find code and manifests by meaning |
| `search_graph_docs` | `query`, `limit`, `map` | Find documentation prose by meaning |
| `get_graph_node` | `qn`, `relations_only` | Full body of one node and its relations both ways (`calls`, `called_by`, `imports`); `relations_only` leaves the body out |
| `get_graph_impact` | `seeds`, `depth`, `max_nodes`, `direction`, `exclude_tests` | Blast radius of changing symbols; `direction` `callers` or `callees` walks one way and returns each symbol with its file, line and the node it was reached through |
| `get_graph_risk` | `qn`, `depth`, `max_nodes` | LOW, MEDIUM or HIGH change-risk for one symbol |
| `get_graph_stats` | `map` | Node and edge counts, languages, embedded count, router summary |
| `list_skills`, `get_skill` | none, `name` | Operating procedures carried as `Doc` nodes in a map |
| `update_code_graph` | `paths` | Re-index changed files |
| `recall` | `query`, `limit` | Read agent notes back, newest first or ranked by `query` (keyword and meaning together); notes with the same text come back once, with `copies` |
| `remember` | `text`, `title`, `attrs`, `ttl` | Write one note into the notes map; it expires after `-memory-ttl` (7 days) unless `ttl` says otherwise. Needs `-writable` |
| `forget` | `qn` | Remove one note. Refuses anything that is not a note. Needs `-writable` |

Node names are qualified by map: `repo//path::Symbol`.

## Access

Both servers listen on loopback unless told otherwise (`127.0.0.1:8084` for `serve`, `127.0.0.1:8085` for `serve-snapshots`), and every request but `/healthz` passes three checks.

- **Host.** On a loopback address only `localhost`, `127.0.0.1` and `::1` are accepted; `-allowed-hosts` adds names. This stops a web page from rebinding its own hostname to the loopback address and driving the server from the browser.
- **TLS.** `serve-snapshots -tls-dir <folder>` serves HTTPS with the folder's `tls.crt` and `tls.key` and follows a renewal without a restart; `-tls-require-client-cert` also asks every caller for a certificate signed by its `ca.crt`. A probe that has none uses `-health-addr`, which answers `/healthz` only. In the chart: `serverTLS`.
- **Origin.** A browser request from another origin is refused unless it is in `-allowed-origins`. MCP clients, curl and the hook send no Origin and pass.
- **Token.** `-auth-token-file` (or `$XRAY_AUTH_TOKEN_FILE`) requires `Authorization: Bearer <token>`. A browser signs in at `/login` with the token in a form (a POST body, never a URL) and gets a session cookie that holds a random id, not the token. Without it nobody is asked for a credential, so a server given a wider `-addr` logs a warning.

```bash
openssl rand -hex 32 > ~/.config/xray/token
bin/xray-parser graph serve -repo myapp=/path/to/myapp -addr :8084 -auth-token-file ~/.config/xray/token
export XRAY_AUTH_TOKEN=$(cat ~/.config/xray/token)   # read by the hook and update/status/build
```

`update_code_graph` and `POST /update` index only files inside a served repository. A path that leaves one, through `../` or a symlinked directory the build did not follow, comes back in `unowned` and is never read.

## Tenants and Claude Code memory

`serve-snapshots` can keep notes, tenants and agents in a store and serve one memory per tenant (ADR-069, ADR-070, ADR-071). Nothing changes without `-store-path` or `-store`.

| | Local | Cluster |
|---|---|---|
| Store | `-store-path ~/.xray/xray.db` (SQLite, `0600`) | `-store cells` (MemoryCells in the namespace) |
| Who is the caller | The path: `/mcp/t/<tenant>`, no token (loopback, no `-require-token`) | An agent token, `-require-token` on every route but `/healthz` |
| Tenant memory | Map `mem.<tenant>`, written to Claude Code's files with a flush directory | Map `mem.<tenant>` as `private` cells |
| UI | Every map, tenant memory included | Sign in at `/login`; an agent sees the shared maps and its tenants' memory, an agent granted `*` sees all |
| Maps | `-snapshot-dir` | `mental_map` cells, inline or a digest-pinned OCI `graphRef` |

```bash
# Local: Claude Code's memory as tenant cc, written to and read back from its files
bin/xray graph serve-snapshots -snapshot-dir ~/.xray-maps -writable \
  -store-path ~/.xray/xray.db -tenants cc -memory-flush-dir cc=$HOME/.claude/projects
claude mcp add --transport http xray-memory http://127.0.0.1:8085/mcp/t/cc
```

Tenants and agents are records, changed while the server runs through the admin tools at `/mcp/admin` (an admin agent's token): `tenant_create`, `tenant_set_flush_dir`, `agent_create` (the token is shown once), `agent_grant`, `agent_rotate`, `agent_set_ttl`, `agent_delete`. Only a token's hash is stored, and tokens expire (`-agent-token-ttl`, default `90d`). A store with no working admin gets the agent `admin` at start, its token printed once to stderr. `xray graph agent-token -store-path ... -admin` makes one from the command line.

On a tenant path `remember` with `project` and `name` saves a Claude Code memory and replaces it on a second save; with neither it saves a free note, as on the plain `/mcp`. Agents that share a tenant share its memory; an agent in another tenant cannot see it.

A tenant can have maps of its own beside its memory, seen by nobody else. On a server with a SQLite store the map is uploaded (ADR-072): the tenant's agent adds one while the server runs, and the sender needs no embedder. A server in a cluster takes them from a registry instead, see below.

```bash
export XRAY_AUTH_TOKEN=...   # the agent's token; not needed on a local open server
xray graph push -server https://xray.example.com -tenant acme -name docs ~/code/project/docs
xray graph push -server https://xray.example.com -tenant acme -list
xray graph push -server https://xray.example.com -tenant acme -name docs -delete
```

The map is `map.acme/docs`; the tenant's own session may call it `docs`. It is found by its words at once and by meaning when the server has embedded it (`"embedding": false` in the list). Push it again after a change; only changed texts are embedded. Limits: `-tenant-maps` 10, `-tenant-map-mb` 16, `-tenant-map-nodes` 20000. A map from `-snapshot-dir` or a `mental_map` cell is shared with every tenant.

**In a cluster (`-store cells`) a tenant's maps come from an OCI registry (ADR-074).** The server embeds none and keeps only a reference by digest. By default admins prepare and add them:

1. An admin says where the tenant's maps may come from, with `tenant_set_map_sources` at `/mcp/admin`: `{"tenant": "acme", "sources": [{"repository": "ghcr.io/acme/maps", "credential": "acme", "encrypted": true}]}`. `tenant_adds: true` lets the tenant's agents add maps from there as well. A tenant starts with no source.
2. `xray graph push -server https://xray.example.com -tenant acme -name docs -to ghcr.io/acme/maps ~/code/project/docs` embeds the map on this machine, pushes it with your own `docker login` and gives the server the reference. It first checks that the local embedder makes the vectors the server's model makes. A map that is in a registry already is added with `-ref ghcr.io/acme/maps@sha256:...`.

| Flag | Holds |
|---|---|
| `-map-credentials-dir` | Registry logins, one docker config a file: `credential: acme` is `acme.json`. `credential: workload` is the server's own cloud identity, which is used for nothing else. No credential: no login |
| `-map-keys-dir` | A private age key for each tenant, `acme.key` (`xray graph keygen`). `push` encrypts with it by itself, and a tenant's maps open with its own key only. Where tenants share a repository, set `encrypted: true` |

The server calls registries over HTTPS only, with a certificate the system trusts, directly and not through a proxy, and never a loopback or link-local address. Taking a source away stops its maps at once. The list (`-list`) says of each map whether it is `loading`, why it is not served (`error`), or that it was embedded for another model and is found by its words only until it is pushed again (`rebuild`). Maps uploaded to a cluster with 2.23 or 2.24 are listed as `uploaded` and not served: push them again.

With tenants, a note saved on the plain `/mcp` goes to the shared notes map, which every tenant reads. The tools there say so, and `remember` refuses a `project` or a `name` once there is a tenant.

Run one replica of a server that takes notes (a store, or `-writable`), and update it with the `Recreate` strategy. It answers from the copy of the notes it read at start and keeps the UI's sign-ins in memory, so a second one serves old notes and sends people back to `/login`; the chart refuses `replicaCount` above 1. The memory server (`xray serve`) does run in several replicas (ADR-068).

In a cluster, `charts/xray/examples/values-snapshots-cells.yaml` runs this server in auth mode, internal only, with the embedder sidecar; read the first admin's token from the pod's log after the first start.

## Command line

| Command | Does |
|---|---|
| `update <file>...`, `status`, `build` | Thin HTTP clients onto a running server; `update` re-indexes changed files in roughly 10 to 70 ms |
| `search <query>` | What `search_graph` does, straight over the snapshots with no server; needs the embedder. `-project`, `-kind code\|docs`, `-limit`, `-server URL` |
| `impact <qn>...` | `get_graph_impact` over a snapshot, with no server and no embedder |
| `push <folder>` | Add a private map to a tenant of a running `serve-snapshots`; also a built `.graph.gob.gz`. `-tenant`, `-name`, `-summary`, `-list`, `-delete`. With `-to <registry/repository>` it is embedded here and goes to an OCI registry (ADR-074), and with `-tenant` a server in a cluster gets the reference; `-ref` gives it one that is there already |
| `dump <target>` | A repository directory is parsed; a snapshot is read. `-header`, `-vectors`, `-routing`, `-json` |
| `keygen` | Make an age identity for encrypted snapshots |
| `version` | Print the version |

## What it indexes

- **Code.** Go with resolved call, import and inherit edges; TypeScript, TSX, JavaScript, Python, Java, Rust, Ruby, C, C++, PHP, C# and Kotlin through a generic tags extractor that stores symbol bodies and call edges.
- **Documentation.** Markdown: one `Doc` node per file and a `Section` node per second-level heading.
- **Manifests.** YAML, Helm templates included: one `Manifest` node per document, with reference edges to images, Secrets and ConfigMaps. It reads files only, with no cluster access.
- **Infrastructure.** Compose files, Dockerfiles, application config and SQL DDL feed the service map that `xray graph services` derives.

## In the cluster

There is one chart, `xray`. The memory server takes maps as cells that carry a graph (`data.graph`) or point at one in a registry (`data.graphRef`), or as files in `--mental-maps-dir`; the voice model and every MCP client then reach them on the same endpoint as the memory tools. For a snapshot server on its own, run `xray graph serve-snapshots` from the same image.
