# ADR-073: Shards, Primaries and Read Replicas

**Status:** Phases 1 to 3 implemented, behind `serve-snapshots -shards` and the chart's `shards.enabled`: leases, shard map, leader and
replicas (`internal/shard`), notes followed and written with confirmation (`internal/codegraph/cellstore`), requests and pages
passed on (`cmd/xray/graph_shards.go`, `graph_shardpages.go`) and limits (`internal/codegraph/limits`). Phase 4, the test on a cluster,
and section 8 are not built. The protocol is modelled in `docs/tla/Shard.tla`.

## Context

`xray graph serve-snapshots` is the server that holds many tenants. It runs as one replica, and the chart refuses
more. A second one would hold every tenant again, read the notes only at its start, and embed every change
again: no more room, no less work, and searches that miss what the other replica saved. One replica also means
no service while it restarts, and one embedder for everybody.

The memory server (`xray serve`, ADR-068) runs several replicas, but each holds everything too. It does not
change here.

Wanted: a replica more gives more room and more speed; a replica lost loses no confirmed note; one tenant cannot
slow the others; and a note that was saved is found by the next search, whichever replica answers.

## Decision

### 1. Who holds what

| Part | Rule |
|---|---|
| Shard | There are 64, fixed. A tenant belongs to one, by a hash of its key, and is held whole: its notes, its vectors and its own maps |
| Primary | One replica per shard. It makes every write of the shard and the embedding that goes with it, and answers searches |
| Reader | At least one more replica per shard (`readers`, default 1). It follows the store and answers searches |
| Leader | One replica (`pkg/leaderlease`). It spreads the shards over the replicas by their size and load and moves them when a replica comes or goes. No request passes through it |
| Shared maps | Read-only, from OCI. Every replica loads them, as today |

A replica holds its shards and nothing else of the tenants. With 3 replicas and one reader each has about two thirds
of the data, with 6 about one third.

### 2. The store stays the source of truth

Notes stay in MemoryCells, one per note, with the vector the primary made. A reader **pulls** its shards from the
cluster with a watch per shard (a label on the cell) and embeds nothing. The primary sends no notes to it.
Two objects are added:

- **A lease per replica**, renewed every 2 s. A lease per shard would be 64 renewals for the same knowledge.
- **The shard map**, one object: the primary and the readers of each shard. Every write to it is conditional on the
  version that was read, so two leaders at once do no harm.

Each start of a replica, and each return after a lost lease, takes a new id: the pod's name and a random part. The
lease, the shard map and the mesh use that id. The pod's name alone, which `pkg/leaderlease` uses today, would give
a restarted container the rights of its former life.

### 3. The path of a request

Any replica takes any request: it checks the token, finds the shard and answers, or passes the request to a replica that
holds it. A search goes to the least busy holder, a write to the primary. A replica that does not hold the shard
refuses, and the first one reads the map again.

**What passes between replicas goes over the mesh only** (`pkg/mesh`): requests passed on, "count me in", "do you have
this change". It has its own port and its own certificate authority. The server port does not serve these calls, also not with
`-tls-require-client-cert`: agents hold certificates of that authority.

- **Where to.** The map names a replica's id, never an address to call. A request goes out on the mesh connection of that
  id, and the mesh dials and accepts only pods its headless Service resolves to. Nothing in a request can choose the target.
- **What.** A message with fixed fields: tenant, operation, body, and the caller's credential. No header of the original request
  is passed on, `X-Forwarded-*` included.
- **Who.** The holder checks the credential and the tenant again, as if the caller had come to it. It believes nothing
  the first replica says about the caller. The mesh certificate is the same for all pods, so it proves a pod of the release and no
  more. A message passed on is not passed on again.
- **Browsers.** A session holds no token, so none can be passed on. Every replica knows every session, over the mesh, under
  the hash of its id; the id itself is only in the browser. It is not sealed: all pods share the mesh certificate, so a key derived
  from anything they share would protect it from nobody who can speak on the mesh. A sign-out is kept as long as the session would have
  lasted, so a replica that missed it does not bring the session back. The holder of a page looks the session up itself and
  checks its agent's access again.

### 4. The rules

Kubernetes cannot write a lease and a note in one transaction. A paused replica can wake up and finish a write
after another took its place, so "one primary holds the lease" is not enough. The model needs each of these: without any
one of them TLC finds a history that breaks a guarantee.

| | Rule | Without it |
|---|---|---|
| 1 | A replica trusts its lease for 10 s after the last renewal was sent; the leader waits 15 s | two primaries |
| 2 | The leader ends the lease in the store first, by a conditional write, waits, and gives the shard away after that | a late renewal revives the old primary: two primaries |
| 3 | A write is confirmed when every reader that answers searches has it | a search misses a saved note |
| 4 | A new reader answers only after the primary counts it in | a search misses a note saved while it was joining |
| 5 | It then lists the shard with a consistent read | a search misses older notes |
| 6 | A reader that is still loading lets writes go on, and answers searches once it has every change it let go | a search misses a note saved while it was loading |
| 7 | A live replica is asked to give a shard up; it stops first and then takes itself out of the map | a search on the dropped reader misses new notes |
| 8 | A replica that renews its lease but does not follow the store or answer the others has its lease ended | writes of its shards wait for ever |
| 9 | A forgotten note leaves a mark for 10 minutes, longer than any request can live | a delayed write brings a forgotten note back |

**Counting in (4).** The leader gives a shard to a replica as *joining*. A joining replica answers nothing, and no write waits
for it. It asks the primary the map names to count it in. The primary reads the map from the store, and if the replica
is joining there, makes it a *reader* by a conditional write, and only then says yes. So the primary itself writes every
reader into the map, and knows whom to ask. If the primary dies or does not answer, the replica asks the next one the map names, or
finds itself named primary. A replica that can reach the API server but no other replica never gets further than joining, and
does not hold up a write.

A replica that starts while others live waits until it reaches one of them before it takes a lease. When every replica is cut off
from every other, their leases end one after another and one goes on alone.

**A consistent read (5)** is a list with `resourceVersion` left empty, page by page, and a watch from the version it
returned. A list with `resourceVersion=0`, and the first list of a controller-runtime cache, may be old and must not be used here.

**Loading (6).** The primary's question carries the note and its version. A loading reader writes both down before it answers
"still loading", and answers searches only when its watch has shown it each of them at that version or a later one. The list is
in its own memory: if the reader dies, it starts again at rule 4 and owes nothing.

**A replica that stalls (8).** Asked about a write it has not seen, a reader reads that note from the store. If that fails for 5 s it
stops answering for the shard, says so, and starts again at rule 4. A replica that cannot do its work for any shard
stops renewing. When one does not answer the primary for 5 s, the primary ends its lease: ending a lease is a conditional
write that needs no leader, and only the leader then gives the shards away. A primary that reaches no other replica at all is the one cut
off, and gives up its own lease. A renewal proves only that the process runs.

**Writes at once, and conflicts.** The primary works on many notes at once and on one write at a time for each note. Every
write is conditional on the version it was based on. A conflict (409) comes from a former primary's late write or from a person
who edited the cell. The primary reads the note again and tries again, up to 5 times: "remember" replaces the text, "forget" forgets
what is there. After that the caller gets an error that says nothing was saved. If the store did not answer, the caller hears
"may be saved".

A confirmation always stands for a change of the cell. Forgetting a note that is already forgotten writes its mark once more:
without that, a save sent earlier could still land after the confirmed "forget".

### 5. What a caller sees

| Event | Searches | Writes |
|---|---|---|
| A shard moves, or a replica stops in order (update, scale down) | go on | the ones under way are finished first, the next ones wait for the hand-over |
| A reader dies or does not answer | go on, on the other holders | its shards wait until its lease is ended and waited out, 20 to 25 s |
| A reader's watch stalls | go on, on the other holders | its shards wait 4 s; the reader then loads them again |
| A primary dies | go on, on the readers | its shards wait until a reader has taken over, 15 to 20 s |
| The leader dies | go on | go on; no shard moves until there is a new one, about 15 s, which adds to the waits above |
| Every holder of a shard dies at once | wait until another replica has loaded it | the same; nothing confirmed is lost |
| A new reader loads a shard | go on, on the other holders | go on |
| The API server is away | go on; after 10 s the answer is marked "may be out of date" | refused |

Rule 1 is about answers without that mark: they, and writes, stop 10 s after the last renewal. A marked answer
promises only what the replica had, and no guarantee of the model covers it.

A write whose primary died before it answered is reported as "may be saved". Sent again, it is the same note and not a
second one.

### 6. One tenant and the others

Limits are counted per tenant on the replica that answers: requests at once, writes a minute, notes, bytes. Only the primary
writes, so the last three are exact; with one reader a tenant can have twice the requests at once. In the
embedder a search goes before a write, and a write before background work; tenants take turns. Each replica
has its own embedder, so its load is split as the shards are. Private data is in the memory of the holders only.

Two heavy tenants can fall in one shard. Their notes are confirmed separately, so a slow write of one does not hold up the
other's, but they share a primary and its embedder. Taking turns limits that, and the leader can leave such a shard alone
on a replica. It cannot part the two.

Moving shards must not flood the API server: a replica loads two shards at a time, lists page by page, and waits longer after each
failure; the leader moves shards at most every 30 s, except to replace a lost holder, and gives none to a replica
that restarted three times in ten minutes.

### 7. What Kubernetes does and does not protect

- **A replica can write every tenant's cells and the shard map.** RBAC cannot limit it to its shards or to its own lease.
  The parting of tenants is done by X-Ray, not by the API server, so a replica that is taken over reaches all tenants.
  Run it in a namespace of its own, with a role limited to that namespace: get, list, watch, create, update and delete on
  MemoryCells and leases, nothing cluster-wide.
- **Notes are plain text in their cells**, as every other memory cell is. Whoever may read the cells can read them; this record
  changes nothing there.
- **The shard map** names shards and replicas, no tenants.

### 8. Maps

The server embeds no map. A person builds one locally, vectors included, and pushes it to an OCI registry; a cell
names it by digest. This replaces the uploads of ADR-072. Which registries a tenant may name, and with which key, has
its own record, and until that exists no tenant can name one: a reference is an address to call and
a file to unpack, so it needs an allowed list and the size limits of uploads. Here it only matters that a tenant's
maps load where its shard lives.

## Phases

1. **Hold a part.** Shard label on the cells, watch per shard, the mark of a forgotten note, the shard map, the leases with an
   id per start.
2. **Share the work.** Primaries, readers, the mesh calls of section 3, confirmation, the limits of section 6.
3. **What is still per pod.** Browser sessions, the live feed, the race for the first admin token. Only now does the chart
   allow more than one replica. `/status` and `/metrics` stay per pod.
4. **Prove it.** On a cluster: 3 replicas under load, killed, cut off and stalled at random, every confirmed note searched
   for on every holder; search speed with 1, 2 and 3 replicas.

No release has a part of this before phase 4 has passed.

## Consequences

- With one replica there are no readers to wait for, and it works as today. SQLite is one process and does not change.
- A tenant must fit in one replica. Splitting a tenant is not planned; a busy one gets more readers.
- A write waits for the watch of the readers. That is expected to be tens of milliseconds, and is measured in phase 2.
- A new primary is a reader that already answers searches, if there is one.
- A dead reader holds up the writes of its shards until its lease ends. The alternative, to confirm without it, lets a
  search miss a saved note.
- The timings assume that clocks run at nearly the same speed, not that they show the same time.
- etcd holds every note, and it is not made for millions. The store is one interface (ADR-071), so a database can take
  its place; the rules above need only conditional writes, a consistent list and a watch.
- The number of shards is fixed when the cells are labelled. Changing it relabels every cell.

## Alternatives

- **Every replica holds everything**, as the memory server does. Simple, but a replica more adds no room, and
  a save must reach all of them.
- **Raft between the replicas.** It would keep a second log beside etcd, which is one already, and need volumes.
- **A lease and nothing more.** A lease does not stop a write that is already on its way; section 4 is what it lacks.
