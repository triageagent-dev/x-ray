# ADR-071: One Store Interface, SQLite Locally and Objects in Kubernetes

**Status:** Phases 1 and 3 implemented for `serve-snapshots` (notes, tenants and agents in SQLite or MemoryCells); phases 2 and 4 not built

## Context

X-Ray keeps everything it serves in process memory. Storage is read once, at start, and written back so a
restart does not lose what was added. Today that write-back differs by surface, and it is the wrong shape in
each:

- **Maps** are one `<label>.graph.gob.gz` file each. A change to a writable map, such as the notes map,
  rewrites the whole file: `remember` on the 318 KB `session` map, an edit to the 5 MB `ccmem` map. The
  directory watcher reads the new file back after 400 ms and can see it half written, so a build is staged in
  another directory and renamed in (the `xray-memory` skill says so).
- **The memory server** (cells, voice notes, `/v1`) has no storage of its own. Locally it is in process only
  and loses everything on restart. In a cluster it persists through `MemoryCell` objects, which the
  `CellSyncer` loads at start and writes to.
- **Neither is transparent.** A local setup and a cluster setup are configured and operated differently, and
  a feature (ADR-069 tenants, ADR-070 memory files) would have to be built twice.

Two facts make a simpler shape possible. Reads never come from storage after start. And the core already
changes served state by building a new value and swapping it in whole (the UI bundle, an `atomic.Pointer`),
which needs no lock on the read path.

## Decision

**One `Store` interface under the in-memory engine. SQLite is the local backend and `MemoryCell` objects
are the cluster backend. The same X-Ray binary runs both and picks one at start.**

1. **Memory is the served copy.** Search and every read use the in-memory graph and cell set. Storage is
   read at start and written after a change. It is never read to answer a request.
2. **The interface.** `Store` has `Load` (everything for a map or the cell set, at start), `Apply` (a batch of
   upserts and deletes for one map or tenant, atomic) and `Close`. The engine knows nothing else about
   storage. `engine.Registry` and `pkg/memstore` both write through it, replacing the gob flush and the
   memory server's missing write-back.
3. **Backends.**
   - `sqlite`: one database file, `~/.xray/xray.db` by default (`--store-path`), WAL mode, pure Go
     (`modernc.org/sqlite`, no CGO, as in ego). It is the default when X-Ray is not in a cluster.
   - `cells`: `MemoryCell` objects through the `CellSyncer` that exists. It is the default in a cluster. A
     graph too large for a cell (about 480 nodes) stays a `graphRef` image (ADR-056).
   - `--store=sqlite|cells|none` overrides. `none` is today's `--dev` memory-only behaviour.
4. **One record format: the `MemoryCell` manifest.** What the store holds is the manifest the cluster already
   uses (`xray.triageagent.dev/v1`, kind `MemoryCell`): the item's fields, its tenant tag (ADR-069), and
   `spec.embedding`, the base64 float32 vector, kept with the fingerprint of the text it was made from. A cell
   whose fingerprint matches is seeded from its stored vector, with no embedder call; any other is embedded
   and the vector and fingerprint are written back together. That is the rule the `CellSyncer` follows today,
   and the SQLite backend follows it unchanged. So embeddings live inside the manifest on both backends, never
   in a separate store.
5. **What goes in SQLite.** One row per manifest: its key, the manifest as JSON, and columns derived from it
   for the queries (tenant, kind, expiry, update time). The manifest is the source and the columns are an
   index of it, so a write is one row, and a tenant filter or TTL sweep is a query. The same YAML is the
   exchange format: `xray export` writes a local store as a multi-document manifest file that `kubectl apply`
   accepts, and `xray import` reads one into SQLite, so memory moves between a laptop and a cluster, and a
   backup is a file anyone can read. A built map (code or service graph, replaced whole by a build) is not
   a row: it stays a file locally and an image reference in a cluster (point 8).
6. **Writes follow changes.** A change to an in-memory object queues its row. Notes and memories write
   through to SQLite before the call returns (a single small row). A bulk change, such as a rebuilt map or an
   import, is one batched transaction. A graceful stop flushes the queue, so a hard kill loses at most
   queued bulk work, never an acknowledged note.
7. **Updating a served graph builds a new one.** A change to a map's content produces a new graph and
   swaps it in with an atomic pointer, as the core does for its UI bundle. In-flight readers finish on the
   old graph. The engine takes no read lock, and a failed build leaves the served graph unchanged.
8. **Built maps stay files.** A `-snapshot-dir` of `*.graph.gob.gz` remains the source of built maps locally,
   as a remounted image volume or a `graphRef` image is in a cluster (ADR-056). The store holds writable data;
   the directory holds artifacts someone else built. Both load at start.
9. **Migration, local.** On first start with an empty database, X-Ray imports the existing writable snapshot
   files (the notes map and `ccmem`) and leaves every file in place. Nothing is deleted. The files are
   ignored once the database holds that map.
10. **One writer.** SQLite has one writer, so a local server is one process. More than one replica uses the
   `cells` backend. `--leader-elect` and the replica mesh (ADR-068) exist only in `xray serve`, which has no SQLite
   store; `serve-snapshots` has neither.

## Phases

1. **Interface and SQLite.** `Store`, the SQLite backend, write-through for notes, import of the notes map,
   the swap for `engine.Registry` edits.
2. **Memory server on the store.** Cells and voice notes persist locally through the same interface.
3. **Cells backend behind the interface.** Move the `CellSyncer` writes under `Store` with no behaviour change.
4. **Export and import.** `xray export` and `xray import` of the manifest file, the same file a cluster applies.

## Tests

- The same contract suite runs against `sqlite`, `cells` (envtest) and an in-memory fake: apply, load, delete,
  expiry, tenant filter, and a batch that fails leaves nothing behind.
- A kill after an acknowledged `remember` finds the note on restart.
- A store exported and applied to a cluster, and a cluster's cells imported into SQLite, round-trip with the
  vectors intact and no embedder call when the text fingerprints match.
- A change builds a new graph: a reader that started before the swap finishes on the old graph, a reader
  after it sees the new one, and a failed build leaves the old one served.
- The import of a real notes map reproduces every node and leaves the source file untouched.
- Not built: `--leader-elect` is a flag of `xray serve` only, and `xray serve` has no `sqlite` store, so there is no
  such combination to refuse.

## Consequences

- Local and cluster setups differ only in the backend and how identity is established (ADR-069); a feature is
  built once.
- The memory server finally persists locally, which it never did.
- The swap costs one copy of the changed map per edit. Notes maps are small, so it is cheap for them; a large
  code map is rebuilt rarely.
- The tenant column is part of the schema from the start, so ADR-069's filter is a `WHERE` on the load.
- Every record is a manifest, so one serializer and one fingerprint rule cover both backends, and a local
  database can be read, diffed and applied to a cluster with ordinary tools.
- A new dependency, `modernc.org/sqlite`, in the static binary (the code-graph build already carries CGO for
  Tree-sitter and is unaffected).

## Open questions

- Whether a local directory of manifest files should be a third backend beside SQLite (readable and
  git-able, but one file per write); the export covers backup and exchange without it.
- The default database path is `~/.xray/xray.db`; the maps directory `~/.xray-maps` keeps only built maps.

## Built so far (2026-12-03)

- `engine.NotesStore` with a SQLite backend (`-store-path`, WAL, `modernc.org/sqlite`): one row per note and
  one row per vector, and a write sends only the rows that differ. The registry loads a store's maps at start
  from rows and stored vectors with no embedder call, imports a named snapshot file once
  (`-store-import`, the file untouched), writes after every change, and never evicts a store-backed map. A
  file of the same label that appears later is ignored.
- The SQLite store keeps `result` JSON and the vector cache rather than the `MemoryCell` manifest of point 4:
  a note's rows are `parser.Result` JSON and its vector keyed by the hash of its text. The manifest form, and
  `xray export` and `xray import` of it, are not built.
- The same SQLite file also holds the access records of ADR-069 (`access_tenants`, `access_agents`,
  `access_grants`, `access_meta`).
- **Cells backend (`internal/codegraph/cellstore`, `-store cells`).** One `MemoryCell` per note (kind `note`, the parse result and the vector as data blobs, named by a hash of the map and the note's file) and one cell per tenant and per agent (the token's hash, never the token). A write is an update of that cell; the in-memory copy still serves every request. A second pod sees a change after the access service's poll. Tested against the controller-runtime fake client and on a GKE cluster (a restart reloads notes, tenants and agents with no embedder call). Note cells are `private`. Maps in a cluster come from `mental_map` cells, inline (`data.graph`) or as a digest-pinned OCI reference (`data.graphRef`) pulled with the workload's Google identity, checked every 30 s; `-snapshot-dir` is optional there.
- **File modes.** The SQLite store creates its folder `0700` and its database `0600`, and narrows an existing file with wider bits; the `-wal` and `-shm` files follow the database's mode. The database holds every note's text, unencrypted: disk encryption is the operator's.
- **Not built:** the memory server (cells, voice notes) on the same interface,
  export and import, and the build-and-swap of point 7 (the registry still edits a map's graph under its
  indexer's lock, as before).

## Amendments

### 2026-12-22 — A stored vector carries the fingerprint of the embedder that made it

This closes the open question of a model or dimension change (#184).

- **What is stored.** Beside each note's vector, both backends keep the `EmbedFingerprint.Digest` of the
  embedder settings that made it: the hex SHA-256 of `-embedding-model`, `-embedding-dims` and the two input
  caps. SQLite keeps it in `vecs.fp`, a column added to an existing database at open. A note cell keeps it in
  the annotation `xray.triageagent.dev/vec-fingerprint`, written in the same update as `data.vec`. That is not
  the memory server's `embedding-fingerprint`, whose value also covers the text and the vector. Per vector
  rather than one value per map, so a map embedded only in part is told apart.
- **One rule, in the registry.** The stores only keep the value. When a map is registered, a vector whose
  fingerprint is not the server's own is stale. If it has the server's dimensions it keeps serving searches
  until it is replaced, as a cell's stale vector does in the memory server (ADR-005, `SeedOrEmbed`); a vector
  of other dimensions is dropped, and its note is out of the semantic search until it has a new one. Dropping
  every stale vector instead would leave a map without semantic recall for as long as the embedder cannot
  re-embed it.
- **Re-embedding.** `Registry.StartNotesEmbedder` runs `EmbedStoredNotes` at start and then every minute, on
  the server's context. A map is loaded without an embedder call, so no request waits for it. The pending
  texts are read and the new vectors applied under the indexer's lock; the embedder runs without it. A text
  that changed or went meanwhile is skipped. A failed batch is retried one note at a time, so a note the
  model refuses keeps what it had and does not hold up the others; after three failures in a row the
  embedder is taken for down until the next pass. A map is written back once it has new vectors, and a
  failed write-back is repeated by the next pass without embedding again; a stale vector is written back
  with its own fingerprint, never the server's. One pass runs per map at a time.
- **Writes.** `remember` embeds only its own note. `forget` and the expiry sweep never call the embedder:
  a removal needs no vector. So neither fails because other notes are still pending. With `-store cells` a
  write stores the notes changed here first and the vectors of other notes after them; a cell that refuses
  its vector holds up neither (`ErrVectorsLeft`), and the next pass tries it again. After three refusals in a
  row the rest waits for that pass. A cell that refuses a note's own change still fails the writes of its map
  until it is stored. A map's writes to the
  store are serialized from reading its state to the end of the write (one flush at a time, #193), so a
  background write-back never writes back a note that a `forget` or the sweep removed meanwhile.
- **Replicas sharing the cells.** That lock covers one process, and each replica holds its own copy of the
  notes. One replica is supported (the amendment below), but two overlap for the moment of an update or a
  rollback, so with `-store cells` every write follows one rule (`docs/tla/NotesStore.tla`, variant
  `guard-every-flush`). A note this replica changed itself, added or removed is written as is; it tells
  that change by the note, without its vector, differing from what it last read or wrote. A note whose only
  change is its vector gets just the vector, its fingerprint and the cell's hash, by an update with the
  resource version it read, and only while the cell still holds the same note: a cell another replica
  deleted or edited keeps what it holds, and no cell is created this way. A write that meets another
  replica's write of the same cell reads the cell again and applies the same rule. A map this replica never loaded
  deletes none of the cells it finds there. The rule holds in every write, `remember`, `forget` and the
  sweep included, since any of them carries the vectors a pass embedded and did not write yet. SQLite keeps
  vectors in rows of their own, keyed by text, so a new vector never touches a note there. Each cell is
  recorded as it is written (#193), so a write that fails on the way is retried by the same rule and does
  not write again what already landed.
- **The model name decides.** For a stored vector the name decides, unlike a snapshot header where it is
  advisory (`checkFingerprint`): a stored vector carries no other sign of its model, so a renamed model label
  embeds the notes once more.
- **Limits.** The fingerprint comes from the flags only: another model file served under the same
  `-embedding-model` (a GGUF swap in the sidecar) is not detected. Notes maps kept in snapshot files
  (`-writable` without a store) are not covered.
- **Cost of the upgrade.** Vectors stored before this carry no fingerprint, so every replica embeds every
  stored note once. The hash annotation covers the note and its vector, as in versions without fingerprints,
  and not the fingerprint, so an older replica finds a newer cell unchanged during a rolling upgrade or a
  rollback and leaves it. A note changed through an older replica loses the fingerprint, and a newer replica
  embeds it once more when it loads. 2.22.0 and 2.22.1 had the fingerprint in the hash: their cells are taken
  as up to date and get the new hash with their next change; until then a replica older than 2.22.0 still
  writes them back.

### 2026-12-23 — One replica of a `serve-snapshots` that takes notes

The server answers from the notes it read at start and keeps the UI's sessions in memory. A second replica serves
old notes, does not know a session of the first, and can go on showing the notes of a deleted tenant to a new one of
the same key (#125, #128, #156). It is therefore supported with one replica only: the chart refuses more, and the
update strategy is `Recreate`. The memory server is the one that scales (ADR-068). What a write does to the notes of
another process stays guarded (`docs/tla`), for the moment an update overlaps. `serve-snapshots` without a store
or `-writable` takes no notes and may run in several; only the sign-ins at `/login` stay on the pod that made them.
