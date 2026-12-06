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
   `cells` backend and the mesh (ADR-068). The `sqlite` backend refuses to start with `--leader-elect`.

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
- `sqlite` with `--leader-elect` refuses to start.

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

- A model or dimension change: a cell's fingerprint covers its text, so a changed embedder needs a re-embed
  pass over every record (a store-level fingerprint of model and dimensions, checked at load).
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
- **Cells backend (`internal/codegraph/cellstore`, `-store cells`).** One `MemoryCell` per note (kind `note`, the parse result and the vector as data blobs, named by a hash of the map and the note's file) and one cell per tenant and per agent (the token's hash, never the token). A write is an update of that cell; the in-memory copy still serves every request. A second pod sees a change to tenants and agents after the access service's poll, and to notes after the same kind of poll over the note cells' resource versions (`Registry.WatchStoredNotes`, every 3 s, a metadata-only hash per map): `ReloadStoredNotes` reloads only the maps that moved, changes only the notes that differ, in place and from the stored vectors, and reads and applies the rows under the map's own lock, exclusively of `Remember`, `Forget` and `RemoveNotesMap` on that map and of the expiry sweep, so a reload never reverts a write of its own pod or brings back what it removed (read and apply stay one step because a cells write is a diff against the rows last read). Both search indexes are rebuilt from the stored vectors as part of the swap, so search follows a reload even with the embedder down; notes that arrive without a vector are embedded afterwards without the map's lock, and a failed load or embed leaves the map unseen, so the next poll retries it. A map is registered or reloaded only for a tenant the pod's access service knows (`Registry.SetNotesLive`), and a map held for a tenant that is gone is dropped: a deleted tenant's rows stay until the next start and must not be served. Locks are per map (notes lock, then sweep lock) and moved maps reload on their own goroutines, so one map stuck on the store or the embedder holds up no other. `RemoveNotesMap` also holds the sweep lock, and a sweep checks the map is still registered before it flushes, so a sweep that started before a `tenant_delete` cannot write the map back. Two pods writing the same note at once still end with the last write. The SQLite store has no version and is not polled (one replica). Tested against the controller-runtime fake client and on a GKE cluster (a restart reloads notes, tenants and agents with no embedder call). Note cells are `private`. Maps in a cluster come from `mental_map` cells, inline (`data.graph`) or as a digest-pinned OCI reference (`data.graphRef`) pulled with the workload's Google identity, checked every 30 s; `-snapshot-dir` is optional there.
- **File modes.** The SQLite store creates its folder `0700` and its database `0600`, and narrows an existing file with wider bits; the `-wal` and `-shm` files follow the database's mode. The database holds every note's text, unencrypted: disk encryption is the operator's.
- **Not built:** the memory server (cells, voice notes) on the same interface,
  export and import, and the build-and-swap of point 7 (the registry still edits a map's graph under its
  indexer's lock, as before).
