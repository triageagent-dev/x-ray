# ADR-069: Multitenancy

**Status:** Phases 1-2 implemented for `serve-snapshots`, locally (SQLite) and in a cluster (MemoryCells, auth mode); the main memory server and grants by sign-in not built

## Context

X-Ray separates people, not organizations. A private note belongs to one signed-in user, identified by a
hash of their ID (ADR-037), and a member's MCP token is bound to its owner (ADR-067). Everything else is
shared by everyone who can sign in: public cells, every loaded map (and the graph page at `/v1/maps/`), the
live event feed, and the notes map. An agent can keep a private working set by passing a stable `subject`,
but that is a naming convention between callers, not a boundary.

One server cannot yet serve two customers, two teams, or two agents that must not see each other. The
workaround is one server per tenant, with its own `-snapshot-dir` (tested with a second server and its own
`-memory-map`).

Two things already point at the idea. `pkg/memstore` names `tenant/<key>` as "the unit a host isolates
memory by" (`PartitionTagPrefix`), and `pkg/meshsync` groups counters by tenant. A Triage deployment of the
same API serves tenants under `/v2`, decided by the core, not by X-Ray.

ego solves the same problem and is the model here:

- A **tenant key** is `<sender>/<label>`; a sender can only create tenants inside its own namespace.
- A **grant** gives a team or user a role and a list of tenants: one key, `<sender>/*`, or `*`.
- A signed-in user that no grant covers sees nothing, and an unreadable team list is refused, never
  defaulted.
- The filter sits in the stores, not in each endpoint; sessions, traces, usage, scores and the live feed all
  go through it.
- A token can be limited to tenants. A client that serves many tenants holds a delegate token and must name
  one tenant on every call; a call with none, or an unlisted one, is refused.
- Admins name, merge and purge tenants.

## Decision

**A tenant is an admin-created key. Tenanted data needs a grant; data with no tenant behaves as it does
today.**

1. **Key.** A label matching `[a-z0-9][a-z0-9._-]{0,62}`, created by an admin. No namespace prefix: writers
   do not create tenants, so two writers cannot collide on one (ego needs the prefix because senders do).
2. **Where the key lives.** Cells carry the existing `tenant/<key>` tag. A map's snapshot header carries a
   `tenant` field, set at build time (`xray graph snapshot` and `servicemap` take `-tenant`). A note carries
   a `tenant` attribute that the server sets, never the caller.
3. **No tenant means shared.** A cell, map or note with no tenant stays visible to every signed-in user, as
   now. A deployment that creates no tenant sees no change. This differs from ego, where every row has a
   tenant; X-Ray has shared knowledge by design.
4. **Grants.** A grant names a principal, in the grammar of `--access-users` (ADR-066: `google:`, `github:`,
   `azure:`, and `google:*@<domain>`), a role (`admin`, `member`, `viewer`) and tenants (keys or `*`). They
   live in the `system_configuration` cell (`tenantGrants`) in a cluster and in `--tenant-grants-file`
   locally, and reload without a restart like the rest of that cell. A principal with no grant sees only
   untenanted data. Team grants wait until X-Ray can read teams for every provider.
5. **Agents are principals.** A coding agent (Claude Code, Codex, any MCP client) is a principal like a
   person, written `agent:<name>` in a grant. In a cluster its credential is a token kept in a Secret
   (`--mcp-agent-tokens-secret`, one key per agent name), and the grants file or cell says which tenants
   `agent:<name>` holds. Two agents granted the same tenant share it; an agent granted another tenant cannot
   see it. So Claude Code and Codex can be one tenant, to share a project's memory, or two, to stay
   isolated, by changing one grant line.
6. **A tenant owns its maps and notes, not a principal.** Every principal granted a tenant reads and writes
   that tenant's notes map and memory map (ADR-070), within its role. Nothing is per user or per agent
   unless that agent is its own tenant.
7. **One rule, enforced at the stores.** `Visible(principal, tenant)` is the only check. It is applied in:
   `pkg/memstore` (get, list, search, summary), `engine.Registry` (`Resolve`, `ResolveMap`, `ResolveByQN`,
   `ProjectList`, metrics), the notes read paths, the event hub, and the voice and MCP tools through them.
   An unauthorized map or note is *not found*, never *forbidden*, so a caller cannot probe names. `/v1/maps/`
   inherits it from the registry.
8. **Credentials.** An OAuth token issued at `/authorize` carries the principal's tenants as a claim, taken
   from the grants at issue time and re-checked on use, so a revoked grant stops working at once. The static
   `--mcp-token-secret` stays an admin token. A delegate token (a core serving many workspaces) must pass
   `tenant` on every call.
9. **Writes.** A write lands in the caller's tenant: the only one it holds, or an explicit `tenant` argument
   checked against its grants. A caller cannot write outside its grants.
10. **Notes.** `remember` keeps its lock of no map argument (ADR-054). Notes go to the notes map bound to the
   caller's credential: one map per tenant (`notes.<key>`), with the existing `-memory-map` for callers with
   no tenant. The binding comes from the credential, never from an argument, so the poisoning protection
   stays.
11. **Admin.** Create, name and purge a tenant. Purge removes its cells, its notes map file and its maps in
   one step, and the mesh forgets its counters (`meshsync.Forget` already exists for this).
12. **Out of scope.** Per-tenant token quotas, billing, and cross-tenant search. A Triage `/v2` deployment
    keeps taking its tenant from the core.

## Local and Kubernetes

One model, two ways to say who the caller is.

| | Local server | Kubernetes |
| --- | --- | --- |
| Who is the caller | Nobody signs in; a client picks its tenant with the path `/mcp/t/<tenant>` | A credential: a person's sign-in, an OAuth client, or an agent token from the Secret |
| Which tenants exist | `--tenant-grants-file`, or `--tenants a,b` when there is nothing to grant | The `tenantGrants` entry of the `system_configuration` cell |
| Who may use a tenant | Any process that can reach the loopback port | Only a principal whose grant names it; the path must be a tenant the credential holds |
| Default | A server started with no tenants is one tenant, `local`, and `/mcp` is its path | A credential with exactly one tenant gets it on `/mcp` |

A local server's isolation is a convention: the server listens on loopback only, and any local process could
read `~/.xray-maps` directly anyway. Real isolation needs the cluster setup with credentials. The local path
exists so one machine can run Claude Code and Codex against the same model, as one tenant or two, and test
the grants before they go to a cluster.

## Phases

1. **Model and filter.** Key, tag, snapshot header field, `Visible`, grants file and cell, enforcement in
   `pkg/memstore` and `engine.Registry`, the token claim.
2. **Agents, notes and feeds.** `agent:<name>` principals and the tokens Secret, the `/mcp/t/<tenant>` path,
   the notes map per tenant, the event hub filter, voice tools.
3. **Admin.** Tenant API and picker in the UI, name and purge, `-tenant` on the build commands.
4. **Triage.** Align `/v2` so the core's tenant becomes the principal's grant, with no second source of truth.

## Tests

One table-driven suite is the gate: for each of two tenants and an untenanted item, a principal with no
grant, one grant, `*` and an admin token tries every surface (cell get, list, search and summary; map
resolve, project list, graph, node and search; notes recall; the event feed; MCP tools; voice tools) and
must see exactly what the rule allows. A surface added later joins the table or the suite fails.

## Consequences

- One server can serve several customers or agents without a server per tenant.
- Every read path takes a principal. The code graph's local tools have none today (the hub says so in its
  header), so each gets a "no principal means local, all visible" default that a server with tenants
  configured refuses.
- A map built without `-tenant` is shared. Moving an existing map into a tenant needs a rebuild or a header
  edit.
- Grants live in one place per deployment, so replicas must read the same cell (ADR-068).
- The tenant is a column in the store of ADR-071 (SQLite) and a tag on the cell (cluster), so the filter is
  applied when data loads as well as when it is read.

## Open questions

- Where grants live for a server with no cluster and no file flag: file only, as proposed, or also a command.
- Whether an untenanted principal should see shared data when tenants are configured (proposed: yes).
- Team grants, and which providers can supply teams.
- Whether an agent token should be a bearer secret or a signed token that expires, as member tokens do.

## Built so far (2026-12-03, `xray graph serve-snapshots`)

> The decisions above were written before the build and name `--tenant-grants-file`, the `tenantGrants` entry, `--mcp-agent-tokens-secret` and the notes map `notes.<key>`; none exists. As built, tenants, agents and their grants are records in the store (below), seeded by `-tenants` and `-agent-grants-file`, agent tokens are created by the admin tools, and a tenant's notes are in `mem.<tenant>`. Grants by principal, role and sign-in (decision 4) are not built.

- **Checks run from memory.** The records are loaded once and kept in process; an admin change updates memory
  and is then written through to the store. A request never reads the store. A change another process makes to
  the file (the admin command) is picked up by a poll every 3 seconds, the only path with a delay.
- **Tenants and agents are records in the server, not flags.** The store (`internal/codegraph/access`) holds
  tenants (key, name, the directory its memories are written to), agents (name, the SHA-256 of its token, an
  admin flag) and grants (agent to tenant, or `*`). On a local server it is SQLite, in the file that holds the
  notes (`-store-path`); in a cluster it is one `MemoryCell` per tenant and per agent (`-store cells`), all
  `private`. The records are served from memory, as above. With 100 tenants nothing is listed anywhere:
  creating them took about 24 ms in the test.
- **Admin tools.** `/mcp/admin` serves `tenant_list`, `tenant_create`, `tenant_set_flush_dir`,
  `tenant_delete` (confirmed by repeating the key; it removes the tenant's grants and its memory map, not the
  files already written), `agent_list`, `agent_create` (returns the token once), `agent_grant`,
  `agent_revoke_grant`, `agent_rotate`, `agent_set_ttl` and `agent_delete`. It needs an admin agent's token. The
  last admin cannot be deleted.
- **Token lifetime.** An agent's token has an expiry (`expires_at`, or none). `agent_create` and `agent_rotate`
  take a `ttl` (`30d`, `24h`, `90m` or `never`); with none the server's `-agent-token-ttl` (default `90d`)
  applies. `agent_set_ttl` moves the expiry of the current token without changing the token. A token past its
  expiry is refused like an unknown one, and `agent_list` shows `expires_at` and `expired`. The check is a
  timestamp compared in memory. Tokens that existed before keep no expiry until it is set. `xray graph agent-token -store-path ... -admin` makes an admin on a SQLite store only; on a fresh store of either backend the server itself creates the first admin at start.
- **Tenant endpoints.** `/mcp/t/<tenant>` is one route for every tenant. An unknown tenant is 404 whatever the
  caller sent. On a loopback server with no auth mode a client picks its tenant by the path and sends no token,
  as the local column above says; anywhere else a missing, wrong or ungranted token gets the same 404 as an unknown tenant, so a probe learns no tenant name. The memory of tenant `T` is the map `mem.T`
  (ADR-070), visible only to that tenant's endpoint through one rule (`engine.TenantVisibility`) that
  `Resolve`, `ResolveByQN` and `ResolveMap` apply, so a named map, a qualified name and semantic routing all
  honour it.
- **Notes on a tenant path.** `remember` on `/mcp/t/<tenant>` takes two forms. With a project and a name it
  saves a memory (ADR-070). With neither it saves a free note with `title`, `attrs` and `ttl`, exactly as the
  plain endpoint does, into the same map `mem.<tenant>`, and `forget` takes its `qn`. An agent written for the
  plain endpoint, such as the always-on agent (`remember`, `recall`, `search_graph` with an `attr` filter),
  therefore runs against a tenant endpoint unchanged, with `--xray-memory-map mem.<tenant>`, the tenant URL and
  an `Authorization` header.
- **The UI and the live feed.** `/graph`, `/node`, `/search`, `/projects`, `/status` and `/ws` show the shared
  maps and the memory of each tenant the caller holds. In auth mode that is the signed-in agent's grants, and an
  agent granted every tenant sees all of it; the feed cuts each frame per connection. A loopback server with no
  auth mode shows every map (only its own machine reaches it). A server open to the network with no sign-in
  shows no tenant's memory. The plain `/mcp` never shows a tenant's memory.
- **Seeding.** `-tenants`, `-memory-flush-dir tenant=dir` and `-agent-grants-file` only add to the store at
  start (the grants file is an import of an earlier file's agents, skipping any that exist), so they may stay
  in a service definition; they are not how tenants are managed.
- **Auth mode (`-require-token`).** No route answers without an agent token except `/healthz` and `/login`.
  A browser signs in with a form at `/login`: the token goes in a POST body, never in a URL, and the cookie
  (`xray_session`, HttpOnly, SameSite=Strict) holds a random session id. The server keeps the session in
  memory with the token's hash, looks the agent up by it on every request (a rotated, deleted or expired
  token ends its sessions at once), and ends it after 12 hours, at `POST /logout` or at a restart. Any agent may
  sign in; what the UI shows follows its grants (above). The plain `/mcp`, `/metrics` and writes need an agent
  granted every tenant, and a session never opens `/mcp/t/<tenant>` or `/mcp/admin`, which take a header.
- **First admin.** A store with no working admin (a fresh one, or one whose every admin has expired) gets
  one at start: the agent `admin`, granted every tenant, with the default token lifetime. Its token is printed
  once to stderr (the pod's log in a cluster) and only its hash is stored. Every later start changes nothing
  while an admin works, so a token rotated or expired through the tools stays that way.
  With `-first-admin-token-file` (the chart's generated Secret `<release>-first-admin`, kept across upgrades
  with `lookup`) the admin takes that token instead and nothing is printed; the file is used only in the same
  condition, so it never undoes a rotation. It fails closed: `admin` is created from the file only when the
  store holds no agent with the admin flag at all (expired ones count) and, on cells, has never given that token
  out, and renewed only while `admin` exists and still holds the file's token (the same credential). Every
  other store with no working admin (`admin` rotated away, or deleted after a second admin was made) makes the
  server refuse to start, printing nothing. On cells zero admin records can still happen: the last-admin guard
  counts admins in each replica's copy, refreshed every 3 s, so two replicas can each delete one of the last two
  admins. So the cells store keeps a MemoryCell per file token it gave out (label
  `xray.triageagent.dev/store=first-admin`, outside `Version`, holding the token's SHA-256 like an agent cell),
  and a token given out once is never given out again. A token rotated away before this record existed has none.
  SQLite has one server per file, so it keeps no such record. Replicas of a fresh install start from the same file
  at once: a start that fails reads the store again and decides once more, so an `admin` another replica has just
  created from that file counts as a working admin, and a rotated-away token is still refused. Recovery: as
  cluster admin, delete the agent records
  of the admins and replace the Secret with a new token, then restart. On cells an agent is a MemoryCell named
  `a-<sha256 prefix>`, found with `kubectl get memorycells -n <ns> -l xray.triageagent.dev/store=agent`
  (the record is in `spec.data`); on SQLite, `xray graph agent-token -delete` honours the last-admin guard, so with the server stopped delete the
  `admin=1` rows of `access_agents` (and their `access_grants`) directly.
  The chart's Secret carries `helm.sh/resource-policy: keep`, so a reinstall fails on the leftover Secret until
  it is deleted or adopted. The token is also in the Helm release record (`helm get manifest`), readable by
  whoever can read Secrets in the namespace.
- **Notes in a cluster are private cells.** Each note of `mem.<tenant>` is a `MemoryCell` with `scope:
  private`. Whoever can read MemoryCells in the namespace can still read them; that is the cluster's RBAC.
- **Not built:** the main memory server (it does not serve tenant endpoints yet), grants by sign-in (people, teams), per-tenant quotas, tenant
  rename, a `-tenant` on the build commands, and the `/v1/maps/` page of the main server, which serves every
  map it has.
