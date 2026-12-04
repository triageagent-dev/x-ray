# ADR-070: Claude Code Memory as a Writable Map

**Status:** Phases 1-3 implemented for `serve-snapshots`; a flush for another agent's file format not built

## Context

Claude Code keeps its memory as Markdown files, `~/.claude/projects/<project>/memory/<name>.md`, with a
line for each in that project's `MEMORY.md`. X-Ray holds an index of them: the `ccmem` map, built from the
files as `Doc` and `Section` nodes. The files are the memory and X-Ray holds vectors pointing at them.

Saving a memory takes two steps, and the second is easy to skip. Claude Code writes the file, then calls
`update_code_graph` with its path. Nothing does that by itself: there is no hook, so a memory that is
written and not re-indexed is invisible to X-Ray recall until the next rebuild.

`remember` is a different thing. It writes a short, expiring note (7 days by default) into the one notes
map (`session`), with no file behind it, and it appends: the same fact saved twice is two notes.

The wanted flow is the reverse. Claude Code writes straight into a map in X-Ray, and when X-Ray runs
locally it writes the files, so Claude Code's own loader (which reads `MEMORY.md` and the files at the start
of a session) still works.

## Decision

**A writable memory-files map is the store. X-Ray writes the files, when it has a directory to write to.**

1. **The map.** The memory of tenant `T` (ADR-069) is a writable notes map, `mem.<T>`, shared by every
   principal granted that tenant: Claude Code, Codex, a second Claude Code on the same project. Each memory
   is one `Memory` node with the attributes `project` (the Claude Code project directory name, for example
   `-Users-den-code-triageagent-dev`), `name` (the file name without `.md`), `type` (`user`, `feedback`,
   `project` or `reference`) and `description`; the body is the file body. Memories do not expire. A one-time
   import turns today's `ccmem` files into `mem.local`, the tenant of a server with none configured. An
   agent that must stay apart is its own tenant, with its own `mem.<T>`.
2. **The tenant binds the map, not the caller.** `remember` has no map argument (ADR-054) and keeps none. On
   `/mcp/t/<tenant>` the registry's notes map is `mem.<tenant>`, and in a cluster the credential must hold
   that tenant (ADR-069). Plain `/mcp` keeps `session` for callers with no tenant. Locally, Claude Code
   connects to `/mcp/t/<tenant>` with no sign-in; in a cluster it sends its agent token.
3. **Upsert by name.** On that endpoint `remember` takes `project` and `name` (required), `type` and
   `description`, and replaces the node with the same project and name. `forget` takes the same pair. Session
   notes stay append-only.
4. **Flush to a directory.** With `-memory-flush-dir <tenant>=<dir>` (default off, meant for a local
   server), every write and forget in that tenant's map writes `<dir>/<project>/memory/<name>.md` and updates
   that project's `MEMORY.md`. The format is Claude Code's. Another agent in the tenant reads the same
   memories through MCP; a flush in its own file format (Codex's) is a separate adapter, not part of this
   decision.
   - The file has Claude Code's own format: a frontmatter block with `name`, `description` and
     `metadata.type`, then the body. It is written to a temporary file in the same directory and renamed, so
     a reader never sees half a file.
   - `MEMORY.md` gets one line per memory, `- [Title](name.md) — hook`. X-Ray adds, updates or removes only
     the line whose link is that file and never reorders or touches another line, because the index is
     curated by hand.
   - `project` and `name` must match `[A-Za-z0-9._-]+` with no separator and no leading dot, and the target
     must stay inside `<dir>`; anything else is refused before the write. Files are created `0600`.
   - A flush that fails (a missing directory, a read-only disk) does not fail the write. The map is the
     store; the failure is logged, and the next write and a startup reconcile bring the files level.
5. **Files that change outside X-Ray.** Claude Code can still write a file itself. A watcher on the flush
   directory imports a file whose modification time is newer than its node. The newest wins, and a
   replaced version is logged. Phase 1 imports once, at startup, with `xray graph memory-import`.
6. **Servers with no directory.** A cluster server has no flush directory. `mem.<tenant>` persists through the
   store of ADR-071: SQLite locally, `MemoryCell` objects in a cluster. The flush files are a copy, written
   from the in-memory map after the store has the write. The files exist only where a flush directory is set.
7. **Instructions.** The `xray-memory` skill changes from "write the file, then `update_code_graph`" to "save
   through `remember` on the tenant's endpoint". The file appears by flush. If Claude Code writes the file
   itself anyway, the watcher (phase 2) catches it, so the two paths meet in the same place.

## Phases

1. **Store and flush.** `mem.<tenant>` as a notes map, the import, `/mcp/t/<tenant>` (the local path of
   ADR-069 phase 2), upsert `remember` and `forget`, flush with the `MEMORY.md` line rule. A local server
   needs only `--tenants`, not grants.
2. **Watcher.** Import of files changed outside X-Ray, with the conflict rule.
3. **Cluster.** Agent tokens and grants for the same tenants (ADR-069 phases 1 and 2), and a second agent's
   flush adapter if wanted.

## Tests

- A node flushes to a file whose bytes equal the file Claude Code writes for the same memory.
- A round trip, import then flush, of a copy of a real memory directory reproduces every file byte for byte
  and leaves `MEMORY.md` unchanged.
- `MEMORY.md` keeps every other line, in order, when one memory is added, updated and removed.
- A `project` or `name` with `..`, a separator, a leading dot or an absolute path is refused and writes
  nothing.
- Saving the same `project` and `name` twice leaves one node and one file.
- A failed flush leaves the write in the map and is retried at the next write.
- With no `-memory-flush-dir`, nothing is written to disk outside the snapshot directory.

## Consequences

- Saving a memory is one call, and it is recallable as soon as it returns.
- The map becomes the store and the files a copy of it. That reverses today's arrangement, so a rebuild
  of `ccmem` from the files is replaced by the import, and an edited file must be imported before a flush
  overwrites it (the modification-time rule in 5).
- The flush writes into `~/.claude/projects`, which Claude Code owns. The line rule and the path checks keep
  X-Ray to its own files and lines.
- A tenant path is another place to secure. It inherits the same sign-in and the same `remember` lock.

## Open questions

- Whether a `type` of `user` should flush at all on a shared server, since those memories describe a person.
- The file format and location Codex expects, if its memory should flush too.
- What to do with `ccmem`'s `Doc` and `Section` nodes after the import: drop them (proposed) or keep them
  searchable beside the new nodes.

## Built so far (2026-12-03)

- `mem.<tenant>` is a notes map in the SQLite store (ADR-071); `/mcp/t/<tenant>` binds it. `remember` takes
  `project`, `name`, `text`, `description`, `type`, `title`; the same project and name replaces the memory
  (the node's file is `memory/<project>/<name>.md`, so a replacement is a replacement); none expires; `forget`
  takes `project` and `name`. The plain `/mcp` keeps the free-note `remember` that other agents use.
- `-memory-flush-dir tenant=dir` writes the Markdown file and its `MEMORY.md` line (`internal/memfiles`).
  The file is Claude Code's layout; an existing index line for the file is replaced in place and every other
  line is kept in order. A failed write is reported in the reply and does not lose the memory.
- The directory is read back: at start (929 files imported, none skipped, in 209 s because each is embedded
  once) and every `-memory-sync-interval` (10 s). A file with no memory is added; a file whose text changed
  replaces the map's copy when the file is newer; when the map's copy is newer the file is rewritten from the
  map. A memory whose file was deleted stays. Each node carries `file_hash`, the hash of the file it was last
  written to or read from, so an unchanged file costs one read and a hash.
- A memory is embedded by its first 1200 characters (an embedder reads a fixed window and refuses more) and
  keeps its whole text in the node's body. A save the embedder refuses leaves the map as it was.
- Writing a memory in Claude Code's frontmatter drops the extra keys Claude Code adds (`node_type`,
  `originSessionId`, `modified`); `name`, `description` and `metadata.type` are kept.
- **The tenant is the deployment's choice.** A local server names the tenant Claude Code uses (for example `cc`,
  so the map is `mem.cc` at `/mcp/t/cc`); a tenant created with a flush directory imports every file in it at
  once (934 files, about 110 s). Two tenants must not share one flush directory.
- **In a cluster** a tenant's memory is the same map in `MemoryCell` objects (ADR-071) with no flush directory,
  reached with an agent token granted that tenant.
- **Not built:** a flush for another agent's file format (Codex), and removal of the old `ccmem` document map,
  which still serves.
