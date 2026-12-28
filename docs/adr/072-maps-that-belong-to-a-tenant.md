# ADR-072: Maps That Belong to a Tenant

**Status:** Implemented for `serve-snapshots` with a SQLite store. In a cluster (`-store cells`) decisions 2 to 5 are replaced by
[ADR-074](074-tenant-maps-from-a-registry.md): the maps come from a registry and are not uploaded.

## Context

A tenant's memory (`mem.<tenant>`) is private, but every other map a server loads is shared: any tenant's agent
finds it. ADR-069 planned a `tenant` field in the snapshot header and a `-tenant` flag on the build commands;
neither was built. And only an operator can load a map, from the maps folder or a `mental_map` cell.

A person who keeps their memory in a tenant also has larger knowledge to bring: the documentation of a
repository, a book, a project. It must be theirs alone, and they must be able to add it themselves.

## Decision

1. **The label says who owns a map.** A map of tenant `T` is `map.T/<name>`, beside its memory `mem.T`. A tenant
   key has no slash, so the first one ends it. Every surface already asks its question by label, so one function
   (`engine.LabelTenant`) answers for MCP, the UI, the live feed, metrics and routing alike. A node's qualified
   name takes its prefix from the label when the graph is built, so a map moves under a tenant with no rewrite,
   and two tenants may each have a `docs`. This replaces the header field of ADR-069, decision 2.
2. **A tenant adds its maps while the server runs.** `PUT`, `GET` and `DELETE` on `/mcp/t/<tenant>/maps[/<name>]`,
   behind the same check as the tenant's MCP endpoint: whoever may use the memory may manage the maps. A browser
   session does not open the route. `xray graph push -tenant T <folder>` is the client.
3. **The sender needs no embedder.** An upload carries the parsed graph and no vectors. The server serves it at
   once, found by its words, and embeds it in the background with its own model. A new version keeps the
   vector of every text that did not change, and a server that starts with another model embeds the map again.
   The maps take turns, 256 texts each, apart from the notes' embedder.
4. **An upload is not a snapshot file.** A snapshot is gob, which is not made for hostile input. An upload is
   gzip over one JSON record a line, a node or an edge each, counted as it is read. A line holds at most 1 MiB and
   the whole unpacks to at most 16 times `-tenant-map-mb`. The sender's path is not in it, so no uploaded map
   can claim a folder of the server for `update_code_graph`. A node of kind `Memory` is refused.
5. **The store keeps it whole** (ADR-071): one row in SQLite; in a cluster, private part cells of 700 KB and one
   head cell that is written last, so a write that fails leaves the old version. It is encrypted when the server
   has `-snapshot-recipient` and the key to read it back.
6. **It goes with its tenant.** `tenant_delete` removes a tenant's maps with its memory, and `tenant_create` clears
   what an earlier tenant of that key left. No map file and no map cell can take, replace or drop such a label.
7. **Limits.** `-tenant-maps` (10; 0 turns this off), `-tenant-map-mb` (16, compressed), `-tenant-map-nodes`
   (20000). One upload a tenant and four in all are read at a time. In a cluster a map with its vectors takes at
   most 24 MB of etcd.

In a tenant's session its own map also answers to its short name (`map: "docs"`), before a shared map of that name.

## Consequences

- An operator's map stays shared, as before. To make one private, push it to a tenant; a map cell cannot name an owner.
- With a store, a map file or cell labelled `map.<something>/<name>` is no longer served: the label is reserved.
- The server can read every map it serves, also an encrypted one. A key per tenant is not built.
- A pushed map does not follow its folder: push it again. Only changed texts are embedded.
- A second server process on the same store sees a new map at its next start, as with notes.

## Tests

`TestTenantMap_OnlyItsTenantSeesIt` (every MCP tool, the UI's routes, the live feed and the maps route, as the other
tenant, the plain endpoint, an agent granted all, a browser session and nobody),
`TestTenantMap_GoesWithDeleteAndWithItsTenant`, `TestTenantMap_UploadLimits`, `TestPush_AFolder`,
`TestPush_KeepsTheTokenOffPlainHTTP`, `TestLabelTenant`,
`TestOwnedMap_FoundAtOnceEmbeddedInTheBackgroundKeptOverARestart`, `TestOwnedMap_ANewVersionEmbedsOnlyWhatChanged`,
`TestOwnedMap_LimitsAndDeletion`, `TestOwnedMap_NoFileOrCellStandsInForOne`,
`TestMapUpload_HostileInputIsRefusedAndBounded`, `TestTenantMapsOnCells_AMapLargerThanACell`,
`TestTenantMapsOnCells_AFailedWriteLeavesTheOldVersion`. The cells store was tested on a fake client, not on a cluster.
