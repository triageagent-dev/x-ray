# X-Ray

Agentic memory substrate for local and Kubernetes-native use.

X-Ray gives an agent two kinds of memory:

- **Authored memory.** Typed items that agents and people write: facts, patterns, events, notes. In a cluster each item is a `MemoryCell` custom resource (`xray.triageagent.dev/v1`); in a program they live in the process.
- **Derived memory.** A graph of source code, documentation and Kubernetes manifests, built from files that already exist and searched by meaning: who calls this, what breaks if it changes, where was it decided.

Both are searched by keyword and by meaning, and a web UI that is part of the binary draws the memory and lights it up as agents recall.

There are three ways to run it:

| You want | Use | Section |
|---|---|---|
| Memory for the coding agents on one machine (Claude Code and others), one memory per tenant, code maps | `xray graph serve-snapshots` on loopback, a SQLite file | [Run it locally](#run-it-locally) |
| A shared memory service for your agents and your team | the Helm chart | [Run it on Kubernetes](#run-it-on-kubernetes) |
| Memory and a code graph inside one agent, no server | `pkg/memory`, `pkg/codegraph`, `pkg/memstore` | [Use it as a Go package](#use-it-as-a-go-package) |

An agent that uses an X-Ray already running needs only an MCP client, or `pkg/xray`: see [Connect an agent to X-Ray](#connect-an-agent-to-x-ray).

[Specification](docs/spec.html) · [Code graph and tenants](docs/graph.md) · [Adding X-Ray to an agent](docs/sdk.md) · [Architecture decisions](docs/adr/README.md) · [Changelog](CHANGELOG.md)

### Two servers in one binary

| | `xray serve`, the memory server | `xray graph serve-snapshots`, the tenant memory server |
|---|---|---|
| Memory | Typed items; `MemoryCell` objects in a cluster, in process without one | Notes maps: one shared, one per tenant (`mem.<tenant>`) |
| Store | `MemoryCell` objects | A SQLite file (`-store-path`) or `MemoryCell` objects (`-store cells`) |
| Code maps | `mental_map` cells | Snapshot files (`-snapshot-dir`) or `mental_map` cells |
| Interfaces | MCP, REST `/v1`, server-sent events, Gemini Live voice, web UI | MCP (`/mcp`, `/mcp/t/<tenant>`, `/mcp/admin`), graph web UI |
| Who is the caller | GitHub, Entra, Google or OIDC sign-in; OAuth 2.1 or a shared token for MCP | Local: the tenant path, no token. Auth mode: an agent token, sign-in at `/login` |
| Runs | On Kubernetes (the chart's default), locally with `make run` | Locally on loopback, or on Kubernetes with `-store cells` |

## What it does

- **Typed memory.** Every item has a `kind` (`stable_fact`, `event`, `note`, `system_identity`, `operational_pattern`, `active_concern`, `watch_item`, `hypothesis`, `recent_change`, `unknown`), a `scope` (`public` or `private`), a subject, tags, a confidence, typed links and an optional expiry.
- **Recall.** Search fuses keyword and semantic ranking, collapses near-duplicate facts and weighs query words by how distinctive they are. With an embedding endpoint it also ranks by meaning; without one it falls back to keyword search.
- **Provenance.** Every item records who wrote it. A write that names a person is `human`, anything else `derived`, and a model's write never replaces a person's. A wrong item is refuted, and the items drawn from it are retired with it.
- **Code graph.** Go and ten other languages, Markdown and YAML become one graph per repository, with resolved call and import edges. It serves `search_graph`, `get_graph_node`, `get_graph_impact` and `get_graph_risk`, and snapshots can be age-encrypted. See [docs/graph.md](docs/graph.md).
- **Tenants.** The tenant memory server keeps one memory per tenant, and the maps a tenant adds itself (`xray graph push`), private to the agents granted that tenant, and can write a tenant's memory as Claude Code's own memory files and read them back. Tenants and agents are records changed while the server runs; only a token's hash is stored.
- **Web UI.** Embedded in the binary. The memory server serves the memory graph at `/`: search, per-kind lists, voice, and a live view of recalls. The tenant memory server serves the code maps and memories at `/ui`, each agent seeing what it is granted.
- **Interfaces.** MCP on both servers. The memory server adds a REST API, a server-sent event stream and a Gemini Live voice WebSocket. The Go packages below run the same store and graph in your own process.
- **Access control.** The memory server: GitHub, Microsoft Entra, Google or generic OpenID Connect sign-in, an optional GitHub org and team restriction, and OAuth 2.1 for MCP clients with read and write scopes. The tenant memory server: loopback with no token locally, or `-require-token` with an agent token on every route and a tenant grant per agent.

## How a recall shows up

<p align="center"><img src="docs/img/recall.svg" alt="The memory map, lit by recalls: cells glow and fade back, a blue fibre lights the recalled region, the recalled cells fire with spike rings, and a pulse of light runs along their links." width="880"></p>

Every recall is an event. When an agent recalls memory, through `search_memory` or `get_memory_context` over MCP, or by voice, the store publishes a **hit** event: the ids of the items it returned, the query, the kind of each item and the tags of each shared item. A write publishes a **change** event. Both reach every connected client over a live stream. This server streams them as server-sent events at `/v1/memory/events`, and the web UI in the binary listens to that stream. A deployment that carries the same events over a WebSocket, as a Triage controller does, drives the same UI. Private items are never named on the stream.

The web UI turns a hit into light, the way optogenetics does: a neuron made to carry a light-gated channel fires when blue light reaches it. In the graph:

1. **The region.** The kinds in the event, and the tags for a kind split by tag, name the region, so a blue fibre lights it even when the recalled cell is not one of the nodes drawn.
2. **The cells in it** wash blue in the order the light reaches them, nearest the fibre first.
3. **The recalled cells** fire hardest: a white-blue double flare, three spike rings, and an afterglow that lasts a few seconds.
4. **The synapses.** A pulse of light runs from each recalled cell along its links to the memories it connects to.

This sits on top of the category-coloured flash the graph already draws, and a repeat hit fires again. The region treatment is one fast attack and a smooth decay, about two pulses a second at most, because flicker over a large area is a photosensitivity risk; the fast effects stay on the small dots, and `prefers-reduced-motion` gets one slow wash.

### Base components

| Component | Does what here |
|---|---|
| **Semantic search** | Exact cosine search over embeddings: a query is compared with every candidate, so a change costs no index rebuild. Memory reads the vectors from its cells and a code-graph map carries them in its snapshot, so neither a restart nor loading a map is an embed pass. |
| **Tree-sitter** | The parser behind the code graph. Go gets resolved call, import and inherit edges; TypeScript, JavaScript, Python, Java, Rust, Ruby, C, C++, PHP, C# and Kotlin go through a generic extractor. The grammars are C and link into the CGO build, which is why only that build parses. |
| **Kubernetes** | `MemoryCell` custom resources are the store; etcd persists, replicates and audits them. |
| **MCP** | The agent interface to both kinds of memory, over streamable HTTP, with OAuth 2.1 or a shared secret. |

## Run it locally

### Memory for coding agents

One process on loopback keeps the memory of every coding agent on the machine, in a SQLite file, one tenant per agent or team, and serves code maps beside it. It needs an embeddings endpoint (llama.cpp, Ollama, vLLM or LM Studio; the default is `http://localhost:8090` serving `nomic` at 256 dimensions), for example:

```bash
llama-server --host 127.0.0.1 --port 8090 --embeddings \
  -m nomic-embed-text-v1.5.Q8_0.gguf -c 8192 -b 8192 -ub 8192 -np 4   # 2048 tokens per slot
```

Then at least one code map (the server refuses an empty map directory), and the server with Claude Code's memory as the tenant `cc`:

```bash
make graph-build                                   # bin/xray-parser: the CGO build, which can parse
bin/xray-parser graph snapshot -repo myapp=/path/to/myapp -snapshot-dir ~/.xray-maps

bin/xray-parser graph serve-snapshots \
  -snapshot-dir ~/.xray-maps -writable \
  -store-path ~/.xray/xray.db \
  -tenants cc -memory-flush-dir cc=$HOME/.claude/projects

claude mcp add --transport http xray-memory http://127.0.0.1:8085/mcp/t/cc
```

- **The store.** `-store-path` is a SQLite file (folder `0700`, file `0600`) holding the notes, the tenants and the agents. Without it notes are written into their snapshot files and there are no tenants.
- **Tenants.** `/mcp/t/<tenant>` serves that tenant's memory, the map `mem.<tenant>`. On loopback with no `-require-token` the path names the tenant and no token is asked. `-memory-flush-dir cc=<dir>` writes the tenant's memories as Claude Code's Markdown files and reads the files back, so the memory Claude Code already has arrives on the first start.
- **The UI.** `http://127.0.0.1:8085/ui` shows every map and every tenant's memory.
- **Code maps.** A `<label>.graph.gob.gz` in `-snapshot-dir` is a map. Serving needs no cgo (`make build` gives `bin/xray`, which serves the same flags); building a map does. `-snapshot-key` opens age-encrypted maps.
- **The first admin.** The first start with a store prints an `admin` token once to stderr; only its hash is kept. It opens `/mcp/admin`, where tenants and agents are created while the server runs.
- **Tokens on one machine.** Add `-require-token` to ask an agent token on every route; a browser then signs in to the UI at `/login`.

Flags, the admin tools and the Claude Code memory format are in [docs/graph.md](docs/graph.md#tenants-and-claude-code-memory).

### The code graph of one repository

For a coding agent working in one repository: a live graph that re-indexes as files change. It needs the CGO build and the same embeddings endpoint:

```bash
make graph-build                                   # bin/xray-parser
bin/xray-parser graph serve -repo myapp=/path/to/myapp
```

Register it in `.mcp.json` as `http://localhost:8084/mcp`, and run `xray graph install -dir <repo>` to add skills and a hook that re-indexes the graph as files change.

### The memory server

The memory server and its web UI without a cluster, sign-in off:

```bash
make run          # server and web UI on :8080, auth off (--dev); needs Node 22 to build the UI
open http://localhost:8080
```

Without a kubeconfig the server keeps memory in process only, and items are lost on restart. Add `--embedding-endpoint` (any OpenAI-compatible endpoint) or `--gcp-project` for semantic search.

## Run it on Kubernetes

The chart runs one of the two servers. By default it is the memory server, below; [the tenant memory server](#the-tenant-memory-server-on-kubernetes) runs from the same chart with other values.

### The memory server

The chart runs the `xray` server: REST, MCP and voice, with memory stored as `MemoryCell` objects and a local embedding sidecar for semantic search. It needs Kubernetes 1.29 or later (the sidecar is a native sidecar), Helm 3, and a namespace of its own: the server reads Secrets in its namespace.

The images and charts are published to GitHub Packages:

| | |
|---|---|
| Image | `ghcr.io/triageagent-dev/xray:<version>` |
| Chart | `oci://ghcr.io/triageagent-dev/charts/xray` |

#### A first look

Sign-in off, reached through `kubectl port-forward`. Use it for a trial only.

```bash
kubectl create namespace xray
kubectl -n xray create secret generic xray-mcp-token --from-literal=token="$(openssl rand -hex 24)"

helm upgrade --install xray oci://ghcr.io/triageagent-dev/charts/xray \
  --version <version> -n xray --set dev=true

kubectl -n xray rollout status deploy/xray
kubectl -n xray port-forward svc/xray 8080:80 8083:8083 &
curl localhost:8080/v1/version
```

Open http://localhost:8080 for the web UI.

`dev=true` adds `--dev`, which turns sign-in off and accepts any origin. MCP is on port 8083 and takes the secret as `Authorization: Bearer <token>`. If the images are in a private registry, create a pull secret in the namespace and add `--set 'imagePullSecrets[0].name=<secret>'`.

The chart installs the `MemoryCell` CRD from its `crds` directory, skipped if the cluster already has it. Helm never upgrades a CRD, so apply a changed one by hand. The embedding sidecar runs in the pod on `localhost:8090`, with the model baked into its image.

#### For real use

Without `--dev` the server refuses to start unless it has a sign-in method and the address users reach, and it says which is missing. After creating the namespace and the MCP token as above, set both up:

```bash
kubectl -n xray create secret generic github-oauth \
  --from-literal=GITHUB_CLIENT_ID=<id> --from-literal=GITHUB_CLIENT_SECRET=<secret>
helm show values oci://ghcr.io/triageagent-dev/charts/xray --version <version> > values.yaml
```

Edit `values.yaml`:

- set `github.secretName: github-oauth` (or `azure.secretName` for Microsoft Entra, `google.secretName` for Google, `oidc.secretName` for a generic OpenID Connect issuer);
- in `args`, uncomment `--public-url=https://xray.example.com` and `--github-org=<your org>`, with your own address and organisation (`--github-team` narrows it to a team). With OIDC, set `--oidc-group=<group>` instead, `--oidc-groups-claim=realm_access.roles` for a nested claim, and `--oidc-scopes=groups` when the issuer needs that scope to put groups on the ID token;
- set `ingress.enabled: true` with a `hostname`, or use `httpRoute` for a Gateway API route.

```bash
helm upgrade --install xray oci://ghcr.io/triageagent-dev/charts/xray \
  --version <version> -n xray -f values.yaml
```

To give each MCP client a token of its own, which also makes its writes count as `human`, set `mcp.oauth.enabled: true`, uncomment the `--mcp-oauth` lines in `args` and remove `--mcp-address=:8083`. The shared secret still works as a fallback.

`--mcp-member-access` lets a signed-in user who is not an admin use MCP: they read shared memory and keep private notes of their own, and cannot read or change anyone else's private cells or write shared ones. Without it MCP stays admin-only.

Clients that register themselves (Claude Code) need nothing more: open registration accepts loopback and custom-scheme redirect URIs. A client that is given a client ID and posts the code to its own https callback is pre-registered with `--mcp-static-client-id=<id>` and `--mcp-static-client-redirect-uris=<uri>[,<uri>]`; the redirect URI must match exactly. Enter that ID, with no secret, in the client's settings.

With any sign-in provider, `--access-users=<principal>[,…]` and `--access-admins=<principal>[,…]` (or `ACCESS_USERS`, `ACCESS_ADMINS`) name who may sign in and who also gets the admin interface (an MCP token, voice writes), without editing `writeAllowedUsers`. A principal is `google:<address>` (in `--google-domain`), `google:*@<domain>` (every account of `--google-domain`; in `--access-users` only, sign-in without admin), `github:<numeric user id>`, `azure:<Entra object id>` or `oidc:<sub>` (the subject is compared exactly); ids rather than logins, because a login can be renamed and re-registered. Once either list is set, only listed principals sign in, whichever provider they use, and the server refuses to start with a principal for a provider that has no client id.

**Replicas.** The chart runs one. Above one (`replicaCount: 3`) the memory server (`xray serve`, not an `xray graph` mode) gets `--leader-elect`, so one replica runs the sweeps that delete expired memory, and a mutual-TLS mesh over which the replicas share their counters, each person's daily token spend, logins, OAuth client registrations and MCP authorization codes (ADR-068). Run X-Ray in a namespace of its own and limit the mesh port (8085) to the release's pods with a NetworkPolicy. Search-hit pulses, the voice session cap and rate limits are per pod.

**Voice.** Voice runs on Gemini Live. Set `--gcp-project` (Vertex AI, with Workload Identity on a service account that has Vertex AI User) or `--gemini-api-key`. The default model, `gemini-3.8-live`, is served on Vertex only in the multi-regions `eu` and `us`, so add `--voice-location=eu`; `--gcp-location` keeps the embeddings location. A browser needs HTTPS (or localhost) for the microphone.

**A code map from a registry.** Build a map with `xray graph snapshot`, pack it with `make maps-image MAPS="<label>"`, push the image, and give the memory server a cell that points at it by digest. The server pulls the image, registers the map, and answers code questions over MCP and by voice:

```yaml
apiVersion: xray.triageagent.dev/v1
kind: MemoryCell
metadata: {name: map-myrepo}
spec:
  id: map-myrepo
  kind: mental_map
  scope: public
  subject: myrepo            # the map's label
  status: active
  title: myrepo code map
  content: The code graph of myrepo, for questions about how it is built.
  confidence: high
  createdAt: "2026-01-01T00:00:00Z"
  updatedAt: "2026-01-01T00:00:00Z"
  data:
    graphRef: {mime: text/plain, bytes: "ghcr.io/you/maps@sha256:..."}
```

Run the server with `--mental-maps-dir=/tmp/maps` (it may be empty: it turns the map registry on) and, for a private registry, `--registry-pull-secret=<dockerconfigjson secret>`. An age-encrypted snapshot opens with `--mental-maps-snapshot-key`. See [docs/graph.md](docs/graph.md).

**Traces.** `--otel-endpoint=http://collector:4317` sends voice traces over OTLP/gRPC, and `--otel-token-secret=<secret>` sends a bearer token from a Secret with them, for a collector that asks for one.

**Voice, tracing and the rest.** Every flag is listed by `xray -help`, and every chart value, with the optional `args` as comments, is in [`charts/xray/values.yaml`](charts/xray/values.yaml). There is one chart; code maps load into it from a registry, as described above.

### The tenant memory server on Kubernetes

[`charts/xray/examples/values-snapshots-cells.yaml`](charts/xray/examples/values-snapshots-cells.yaml) runs `xray graph serve-snapshots` with `-store cells` and `-require-token`: notes, tenants and agents are `MemoryCell` objects in the namespace (a tenant's memory as `private` cells), every route but `/healthz` needs an agent token, and the embedding sidecar runs beside it. It is internal only: a ClusterIP Service, no ingress.

```bash
kubectl create namespace xray
helm upgrade --install xray oci://ghcr.io/triageagent-dev/charts/xray \
  --version <version> -n xray -f values-snapshots-cells.yaml
kubectl -n xray logs deploy/xray -c xray | grep -A4 'X-Ray: no working admin'
```

On its first start the server creates the agent `admin` and prints its token once to its log; only the hash is stored, and later starts change nothing while an admin works. With that token on `/mcp/admin`, create a tenant with `tenant_create` and an agent with `agent_create` (its token is shown once), and grant the agent the tenant with `agent_grant`. The agent then uses `http://xray.xray.svc/mcp/t/<tenant>` with `Authorization: Bearer <token>`. A person signs in to the UI at `/login` with an agent token and sees the shared maps and that agent's tenants; an agent granted `*` sees all.

Code maps arrive as `mental_map` cells in the namespace, read every 30 seconds: an inline graph or a digest-pinned OCI `graphRef`, as in the cell above. For Google Artifact Registry, grant the pod's Workload Identity principal read on the repository; for any other private registry, name a dockerconfigjson Secret with `-registry-pull-secret`.

## Use it as a Go package

X-Ray is also a Go library. The same memory store and code-graph engine the server runs can live inside your agent's process, with no server, no cluster and no MCP in between. The only network call is to the embedding endpoint you choose.

| Package | What it is |
|---|---|
| `pkg/memory` | The memory store in your process, below |
| `pkg/codegraph` | The code graph in your process, below |
| `pkg/memstore` and its subpackages | The memory engine for your own service: store, search, vector index, cell sync, live event hub ([Go reference](https://pkg.go.dev/github.com/triageagent-dev/x-ray/v2/pkg/memstore)) |
| `pkg/xray` | The typed MCP client, and the `Memory` and `CodeGraph` interfaces the store, the graph and the client all implement |

```bash
go get github.com/triageagent-dev/x-ray/v2
```

### Memory

```go
import (
	"github.com/triageagent-dev/x-ray/v2/pkg/memory"
	"github.com/triageagent-dev/x-ray/v2/pkg/xray"
)

store, err := memory.New(ctx,
	memory.WithEmbeddings("http://localhost:8090", "nomic", 256), // optional: semantic search
	memory.WithFile("agent-memory.json"),                         // optional: survive a restart
)
if err != nil { /* ... */ }
defer store.Close()

store.Upsert(ctx, xray.Write{
	Kind: xray.KindStableFact, Scope: xray.ScopePublic, Confidence: "high",
	Title: "Checkout retries on 503", Content: "Three times, with jitter.",
})
items, _ := store.Search(ctx, "how do payments retry?", xray.WithLimit(5))

// A fact turns out to be wrong: retire it, and everything that cited it.
store.Refute(ctx, items[0].ID, "the spikes predate the cache", nil)
```

This is the store the server uses: typed items, a keyword index, a vector index when you give it embeddings, merging of restated facts, recall shaping and provenance. `WithOrigin(xray.OriginHuman)` marks a store that holds what a person told the agent, so a model's write never replaces it. Without `WithEmbeddings`, search is by keyword only. `WithFile` loads the file when the store opens and rewrites it after every change.

### Code graph

```go
import "github.com/triageagent-dev/x-ray/v2/pkg/codegraph"

emb, _ := codegraph.NewEmbeddings(ctx, "http://localhost:8090", "nomic", 256, 8192)
g, err := codegraph.Build(ctx, emb, codegraph.Repo{Label: "myapp", Path: "./myapp"})
if err != nil { /* ... */ }

hits, _ := g.SearchGraph(ctx, "where do we retry payments?", xray.Limit(5))
impact, _ := g.Impact(ctx, []string{hits.Results[0].QN}, 2, 50) // what a change reaches
risk, _ := g.Risk(ctx, hits.Results[0].QN, 0, 0)                // LOW, MEDIUM or HIGH

g.UpdateGraph(ctx, "./myapp/pay/retry.go") // after the agent edits a file
g.Save(ctx, "myapp.graph.gob.gz")          // later: codegraph.Load, with no parsing
```

`Build` parses with Tree-sitter, so it needs a build with `CGO_ENABLED=1` and a C compiler. A build without cgo can still `Load` a snapshot and search it, and `Build` returns `codegraph.ErrNoParser`. `g.Handler()` returns the graph as an MCP `http.Handler`, if the agent should offer it to others.

### Run on either

`*memory.Store` and `*xray.Client` both implement `xray.Memory`, and `*codegraph.Graph` and `*xray.Client` both implement `xray.CodeGraph`. An agent written against those interfaces runs on the in-process store while you develop and against a shared X-Ray in production without a change. `examples/agent` is a complete agent loop that does exactly this: with no `XRAY_URL` it embeds X-Ray, with one it connects.

### Google ADK

`adapters/adk` makes X-Ray the memory service of a Google ADK agent, over either an embedded store or a running server:

```go
store, _ := memory.New(ctx, memory.WithFile("agent-memory.json"))
save, _ := xrayadk.SaveTool(store)

assistant, _ := llmagent.New(llmagent.Config{
	Name: "assistant", Model: llm,
	Tools: []tool.Tool{preloadmemorytool.New(), loadmemorytool.New(), save},
})
r, _ := runner.New(runner.Config{
	AppName: "my-app", Agent: assistant,
	SessionService: sessions, MemoryService: xrayadk.New(store),
})
```

See [docs/sdk.md](docs/sdk.md) for the full walk-through.

## Connect an agent to X-Ray

For an agent that uses an X-Ray you already run, on Kubernetes or on a laptop. Everything X-Ray offers is an MCP tool, so any MCP client works, and the Go SDK, `pkg/xray`, wraps the tools in typed calls.

| What | Where |
|---|---|
| Memory server, shared secret | `http://<host>:8083/mcp`, `Authorization: Bearer <token>` |
| Memory server, OAuth 2.1 | `https://<your address>/mcp`, a token per user |
| Tenant memory, local | `http://127.0.0.1:8085/mcp/t/<tenant>`, no token |
| Tenant memory, auth mode | `http://<host>/mcp/t/<tenant>`, `Authorization: Bearer <agent token>` |
| Code maps and shared notes | `xray graph serve-snapshots`, `http://127.0.0.1:8085/mcp` (an agent granted `*` in auth mode) |
| Code graph, live | `xray graph serve`, `http://127.0.0.1:8084/mcp` |

From inside the cluster the memory server is `http://xray.xray.svc:8083/mcp`; from outside, port-forward it as above, or put it behind your own ingress with authentication.

```go
c, err := xray.Connect(ctx, "http://localhost:8083/mcp", xray.WithToken(token))
if err != nil { /* ... */ }
defer c.Close()

c.Upsert(ctx, xray.Write{
	Kind: xray.KindOperationalPattern, Scope: xray.ScopePublic,
	Title: "Checkout retries on 503", Content: "Three times, with jitter.",
})
items, _ := c.Search(ctx, "payment retries", xray.WithLimit(5))

hits, _ := c.SearchGraph(ctx, "who handles retries", xray.OnMap("myapp"))
```

A refusal by the server comes back as `*xray.ToolError`, and `xray.IsNotFound` tests for a missing item. The credential decides how a write is classed: an OAuth token that names a person records it as `human`, the shared secret as `derived`. `Call` reaches any tool the typed methods do not cover.

A coding agent such as Claude Code needs no SDK: add the URL as an MCP server, as in [Run it locally](#run-it-locally).

## Build

```bash
make build        # static binary, bin/xray: the memory server with the web UI, and the read side of the graph
make build UI=0   # the same without the web UI, so no Node is needed
make graph-build  # CGO binary, bin/xray-parser: adds the parsing modes of `xray graph`
make ui-dev       # UI hot reload on :3000 against a running server
make test         # the Go tests; make ui-test for the web UI
make lint
```

Go 1.27.3 or later, and Node 22 for the web UI. The CGO build needs a C compiler for the Tree-sitter grammars. Images are built with ko, and the release builds the UI first.

## License

[Apache License 2.0](LICENSE). Third-party notices are in [NOTICE](NOTICE).
