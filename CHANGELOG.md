# Changelog

## [Unreleased]

### Added
- First part of ADR-073, not in use yet: `internal/shard` has the replica leases that can be ended, the shard map, and the leader's step that spreads 64 shards over the replicas (`TestReplicas_NeverTwoPrimariesUnderRandomFaults`, `TestLeader_*`, `TestLease_*`, `TestPlan_*`).
- `-store cells`: every note's cell carries the number of its shard in a label. Notes without one get it within a minute (`TestLabelShards_GivesOlderNotesTheirShard`).
- Second part of ADR-073, not in use yet: a replica holds only the shards the map gives it (`shard.Replica`) and follows their notes in the cluster with a watch, vectors included, writing nothing (`cellstore.Follower`; `TestReplicas_EachHoldsOnlyItsShards`, `TestFollower_*`, `TestReplica_StartsOverWhenItsLeaseIsEnded`). The tests run on an API server in memory (`internal/kubetest`) and, with `KUBEBUILDER_ASSETS`, on a real one.
- Third part of ADR-073, not in use yet: the primary of a shard saves and forgets notes in the cluster, each write conditional on the version it was based on, and reports success only when every replica that answers searches has the change (`cellstore.Writer`, `shard.Replica.Confirm`; `TestWriter_*`). `TestWriter_NoConfirmedNoteIsMissedOrUndoneUnderFaults` runs 15 s of random faults, longer with `XRAY_FAULTS_FOR`.
- `serve-snapshots -shards` shares the tenants among several replicas (ADR-073, phase 2). Any replica takes any tenant's request; one that does not hold the tenant passes it over the mesh to one that does, where the token is checked again (`TestShards_*`). Without the API server searches go on, with a note that they may be out of date, and nothing is said to be saved. A planned hand-over of a shard, and an orderly stop, first finish the writes under way (`TestWriter_AHandOverWaitsForTheWriteUnderWay`).
- With `-shards`, limits for each tenant: `-tenant-requests`, `-tenant-writes-per-minute`, `-tenant-notes`, `-tenant-notes-mb`. The embedder takes searches before writes and writes before background work, and tenants in turn (`-embed-at-once`; `TestQueue_*`, `TestTenants_*`).
- With `-shards` the web UI is the same on every replica: a sign-in or sign-out counts on all of them, a page about a tenant's memory comes from a replica that holds it and checks the caller again, `/projects` lists what all of them hold, and the live feed shows what happens on the others (`TestShards_TheUIIsTheSameOnEveryReplica`, `TestShards_TheLiveFeedShowsTheOtherReplicas`). `/status` and `/metrics` stay per replica.
- `/readyz`: with `-shards` a replica is ready when it knows who holds what.
- Chart: `shards.enabled` with `replicaCount` 2 or more, a disruption budget, and pods spread over nodes (`examples/values-snapshots-shards.yaml`). The first time, update with `strategy.type: Recreate`.
- `hack/shard-load`: the test of `-shards` on a cluster. Its results are in ADR-073.
- **In a cluster (`-store cells`) a tenant's maps come from an OCI registry (ADR-074).** The server embeds none of them and keeps a reference by digest.
  - `xray graph push -to <registry/repository>` embeds a map on the person's machine and pushes it with their own login (`TestPushToARegistry_*`). With `-tenant` it first compares the local embedding model with the server's by the vector of one sentence, encrypts with the tenant's key when there is one, and gives the server the reference; `-ref` adds a map that is in a registry already.
  - `tenant_set_map_sources` (`/mcp/admin`) sets the repositories a tenant's maps may come from, with which login, whether only encrypted ones, and whether the tenant's agents may add them. A tenant starts with none. Taking a source away stops its maps at once (`TestWithdrawnSource_*`).
  - `-map-credentials-dir` has the registry logins and `-map-keys-dir` a key for each tenant (`TestFetch_UsesOnlyTheLoginTheSourceNames`, `TestKeys_EachTenantsOwnOnly`).
  - The file is lines with vectors, bounded as it is read, not a snapshot (`TestMapArtifact_*`).
- The list of a tenant's maps (`GET /mcp/t/<tenant>/maps`) tells how the server embeds.

### Changed
- **Breaking, `-store cells` only: a tenant's map is no longer uploaded to the server.** Maps uploaded with 2.23.0 and 2.24.0 are not served any more. `xray graph push -list` shows them as `uploaded`; push them to a registry instead, or remove them with `-delete`. A server with a SQLite store works as before (`TestMapRefs_NoUploads`, `TestUploads_AreListedAndRemovedButNotServed`).
- `-store cells`: a forgotten note leaves an empty cell for ten minutes, so a write that was delayed on its way cannot bring the note back (`TestForget_ADelayedCreateDoesNotBringTheNoteBack`, `TestSweepMarks_RemovesAMarkOnlyAfterItsTime`). Nothing of the note stays in it. Forgetting now needs the right to update cells, which saving a note already needs.

### Fixed
- Replicas that started together on an empty `-store cells` each showed a first admin token, and only one of them worked. One replica makes it and shows it (`TestAccess_ReplicasThatStartTogetherMakeOneAdmin`).
- Chart: the embedder gets as many threads as its CPU limit, unless `--threads` is in its args. Without that llama.cpp took one for every second core of the node and was throttled.
- Two free notes (saved without project and name) within the same millisecond got the same name, and the second replaced the first. The name of a free note now ends in a random part (`TestRemember_FreeNotesOfOneMomentHaveNamesOfTheirOwn`). Notes saved before keep their names.
- Mesh: a request to one replica by name failed in the moment between the connection and that replica saying its name. It waits up to two seconds for the name (`TestRequest_WaitsForAPeerThatHasNotSaidItsName`). A sign-in completed on another replica right after the two connected could be refused by this.

## [2.24.0] - 2026-12-27

### Added
- **`serve-snapshots` can serve HTTPS itself, with mutual TLS.** `-tls-dir` takes a folder with `tls.crt`, `tls.key` and `ca.crt`, as cert-manager writes them, and follows a renewal without a restart. `-tls-require-client-cert` refuses a caller without a certificate of that authority. `-health-addr` answers `/healthz` alone, for the kubelet (`TestServerTLS_OnlyACallerOfItsAuthorityAndRenewedWithoutARestart`). `xray graph push -tls-dir` is the client side.
- Chart: `serverTLS.secretName` and `serverTLS.requireClientCert` turn it on, and `embedding.sidecar.podOnly` keeps the embedder on the pod's own loopback. The defaults render as before.

### Fixed
- A tenant's new map is reached at once by a search that names no map. Until its nodes were embedded only a search that named the map found it (`TestOwnedMap_ANewMapIsPickedAmongOthersBeforeItIsEmbedded`). An upload while the embedder is down is kept, and reached this way once it answers again (`TestOwnedMap_AnUploadWhileTheEmbedderIsDownIsKept`).
- The embedding client reuses its connections. It opened a new one for nearly every text, so embedding a large map could use up the machine's ports (`TestClient_ReusesConnectionsOfABatch`).

## [2.23.0] - 2026-12-27

### Added
- **A tenant can have maps of its own (ADR-072, `serve-snapshots`).** Until now only a tenant's memory was private and every other map was shared with all tenants.
  - `xray graph push -tenant acme -name docs <folder>` adds the documentation of a repository, a book or a project to a running server, with the agent's token. `-list` and `-delete` manage them; the route is `/mcp/t/<tenant>/maps`.
  - The map is `map.<tenant>/<name>`. Only the tenant's agents find it, on MCP, in the UI and in the live feed (`TestTenantMap_OnlyItsTenantSeesIt`), and it is deleted with its tenant.
  - The sender needs no embedder. The map is found by its words at once and embedded by the server in the background; a new version embeds only what changed.
  - Limits: `-tenant-maps` (10; 0 turns it off), `-tenant-map-mb` (16), `-tenant-map-nodes` (20000).

### Changed
- With a store, a map file or map cell labelled `map.<something>/<name>` is refused: the label belongs to a tenant.

## [2.22.2] - 2026-12-23

### Fixed
- **Two replicas that write the same note cells at once no longer fail or skip a write (`-store cells`).** It happens while a pod is replaced (ADR-071).
  - `remember` failed when another replica wrote the note's vector, or created the same note, at the same moment. It reads the cell again and writes (`TestRegistryOnCells_ARememberThatMeetsAVectorWriteIsStored`, `TestRegistryOnCells_ANoteTwoReplicasCreateAtOnceIsStored`).
  - A new vector was skipped, and taken for written, when anything else in its cell changed meanwhile. The cell is read and checked again (`TestRegistryOnCells_AChangeBetweenTheReadAndTheWriteOfAVectorStands`).
  - During an upgrade or a rollback, a replica older than 2.22.0 wrote its own copy of every note back over the newer cells. The hash on a cell is again the one those versions compute (`TestNotes_AnOlderVersionFindsACellWithAFingerprintUnchanged`). Cells written by 2.22.0 and 2.22.1 are not rewritten for it (`TestNotes_ACellOf2_22IsNotWrittenAgain`).

## [2.22.1] - 2026-12-23

### Added
- `memstore.Store.FilteredKeep`: a list by status and kind that copies only the items a function admits. (`TestFilteredKeep_IsFilteredOfWhatIsKept`)

### Fixed
- **The image of a private note is served to its owner only.** `GET /v1/memory/{id}/image` did not check the scope, so any signed-in user who knew the id got another user's image, with a header that let shared caches keep it. Everyone else now gets the 404 the note itself gives, and a private image is sent with `no-store` (`internal/xray`, `TestServer_ImageOfAPrivateNote_IsForItsOwnerOnly`, ADR-028).
- **A map carried by a MemoryCell is loaded once, comes back after a bad update, and leaves with its cell** (`internal/xray`, ADR-056).
  - The startup pass and the watch could load the same map at the same time, so an artifact was pulled and registered twice (`TestSyncMapCell_TwoPassesAtOncePullOnce`).
  - After an update the registry refused, going back to the old graph was skipped as unchanged, so the map was gone until a restart. `xray graph serve-snapshots` had the same (`TestSyncMapCell_GoingBackAfterARefusedUpdate`, `TestMapCells_GoingBackAfterARefusedUpdate`).
  - A deleted cell whose name is not `mental-map-<subject>` left its map searchable; a map another cell carries under the same label stays (`TestReconcile_ADeletedCellTakesItsMapAlong`, `TestDropMap_ALabelAnotherCellCarriesStays`).
- **A note cell that refuses its new vector no longer holds up the other notes (`-store cells`).** After a change of the embedding model, one cell that could not take its vector (an admission policy, for one) ended every write of its map: `forget` failed and the note stayed, `remember` failed and the note was often not stored, and the vectors of other notes were not written. What a call changes itself is written first now, then every vector that can be; the background pass writes the rest later (`TestRegistryOnCells_ACellThatRefusesItsVectorHoldsUpNoOtherNote`).

## [2.22.0] - 2026-12-23

### Changed
- **The graph page draws a notes map as typed regions.** Every note of a `mem.<tenant>` map is kind `Memory`, so the page showed one region. The graph dump (`/graph`, `code_graph_data`) now gives a note a `group`: its attribute `memory_kind` (pattern, fact, theory, question, written by alwayson's reflection) or, without it, `type` (user, feedback, project, reference, ADR-070), and the page draws a region per group with the derived colours it gives any unknown kind; a fifth group reuses a colour, as a fifth derived kind does. A derived kind or group now also takes a free sector, so up to eight of them no longer overlap (`User` and `Reference` hashed to the same one), a group named in another script than Latin gets an id of its own (`Нотатка` and `Рішення` both were `kind--`), and a map's kinds are derived afresh when another map is loaded. `kind` stays `Memory`, so kind filters, search and recall are unchanged; a search hit, a recall flash and a pinned panel of a note use its group. Nodes without a group, every code node among them, dump as before (`internal/codegraph/graph`, `internal/codegraph/ui`, `TestDump_NamesANoteByItsType`).

### Fixed
- **A stored note's vector is used only with the embedding model that made it.** A notes map loaded from a store (`-store-path` or `-store cells`) kept the vectors of the previous model when the new one had the same dimensions, so recall compared new queries with old vectors and said nothing (#184). Each stored vector now carries the fingerprint of the embedder settings that made it (`-embedding-model`, `-embedding-dims` and the input caps): a column in SQLite, the annotation `xray.triageagent.dev/vec-fingerprint` on a note cell. A vector of another fingerprint and the same dimensions keeps serving searches until a background pass embeds its note again and writes the map back; one of other dimensions is dropped, and its note is left out of the semantic search until then. The pass runs at start and every minute while notes are left, on the server's context, and no request waits for it. A note the embedder refuses keeps what it had and does not hold up the others, a failed write-back is retried without embedding again, and no write brings back a note forgotten meanwhile or undoes an edit, also when replicas share the cells: a note a replica did not change itself gets only its new vector, and only while its cell still holds the same note (`docs/tla/NotesStore.tla`, `guard-every-flush`), on top of the cells each write records as it goes (#193), so a write that fails on the way is retried by the same rule; `remember` embeds only its own note, and `forget` and the expiry sweep no longer call the embedder. For stored notes the model name decides, so renaming the model label embeds the notes once more (a code snapshot's model name stays advisory). The fingerprint comes from the flags only: another model file served under the same `-embedding-model` (a GGUF swap in the sidecar) is not detected. Notes maps kept in snapshot files (`-writable` without a store) are not covered. Vectors stored before this version carry no fingerprint, so after the upgrade every replica embeds every stored note once (`internal/codegraph/engine`, `internal/codegraph/cellstore`, `internal/codegraph/index`, `TestEmbedStoredNotes_AVectorOfAnotherModelServesUntilItIsReplacedAndWrittenBack`, `TestEmbedStoredNotes_AVectorStoredBeforeFingerprintsIsReplacedOnce`, `TestEmbedStoredNotes_AFailingEmbedderKeepsTheOldVectorUntilItSucceeds`, `TestEmbedStoredNotes_ANoteTheModelRefusesDoesNotHoldUpTheOthers`, `TestForget_WorksWhileStoredNotesWaitForTheirVectors`, `TestSweepMemory_WorksWhileStoredNotesWaitForTheirVectors`, `TestRemember_DuringAReEmbedLosesNothing`, `TestStartNotesEmbedder_ACancelledRequestDoesNotStopTheReEmbed`, `TestImportNotesFile_VectorsOfAnotherModelNameAreReplaced`, `TestRegistryOnCells_AChangedModelReEmbedsAndWritesBack`, `TestRegistryOnCells_ACellWithoutAFingerprintIsReEmbedded`, `TestNotesStore_AVectorKeepsTheFingerprintItWasWrittenWith`, `TestNotes_AVectorKeepsTheFingerprintItWasWrittenWith`, `TestEmbedStoredNotes_AFailedWriteBackIsRetriedWithoutEmbeddingAgain`, `TestEmbedEach_StopsWhenTheEmbedderFailsThreeTimesInARow`, `TestRegistryOnCells_AForgetDuringABackgroundWriteBackStaysForgotten`, `TestRegistryOnCells_AWriteLeavesACellWithoutAFingerprintAsItWas`, `TestRegistryOnCells_AnotherReplicasWriteBackKeepsAForgetAndAnEdit`, `TestRegistryOnCells_AWriteAfterAnUnwrittenReEmbedKeepsAnotherReplicasEdit`, `TestNotes_ANewVectorReachesOnlyACellThatHoldsTheSameNote`, `TestRegistryOnCells_AFirstNoteThatFailsOnceKeepsTheNotesOfAnother`, `TestNotes_ARetryAfterAFailedWriteKeepsAnEditMadeElsewhereMeanwhile`).

## [2.21.0] - 2026-12-23

### Changed
- **The chart refuses more than one replica of an `xray graph serve-snapshots` that takes notes.** The notes live in one process, so a second replica served old ones. An installation with `replicaCount` above 1 and `-store`, `-store-path` or `-writable` has to set it to 1 before it updates. The memory server is not affected (ADR-071, #125, #128, #156).
- **`remember`, `recall` and `forget` on the plain `/mcp` of a server with a store say that every agent reads those notes.** They called them "your own", and `remember` ignored a `project` or a `name`. Once the server has a tenant it refuses both, since a memory of a project belongs to a tenant (`/mcp/t/<tenant>`) (`TestPlainRemember_WithTenantsSaysItIsShared`, #127).
- ADR-069 says that the right to write MemoryCells in the server's namespace is that of an admin (#126).

## [2.20.3] - 2026-12-23

### Fixed
- **Notes saved at the same moment through `xray graph serve-snapshots` are all kept.** Two writes of one notes map could run at once, and the older state, written last, removed the note saved in between; or a note saved during a write was taken for written. The call reported success, and the note was gone after a restart. One write of a map runs at a time now, and a change made meanwhile goes out with the next. It could happen in all three places a map is kept: a file (`-writable`), SQLite (`-store-path`) and cells (`-store cells`) (`TestRemember_TwoAtOnceAreBothStored`, `TestRemember_ManyAtOnceAreAllInTheFile`).
- **A replica's first note in a map no longer removes the notes another replica saved there (`-store cells`).** A replica that started before the map existed took the other notes for its own removed ones. A write removes only what this process has read or written now. A replica still serves the notes of another only after a restart (#128) (`TestRegistryOnCells_AReplicasFirstNoteKeepsTheNotesOfAnother`, `TestNotes_SyncOfAMapNeverReadRemovesNothing`, #156).
- A write under way when a tenant's notes are removed does not bring them back, and `tenant_create` first removes what a deleted tenant of the same key left in the store. A note whose write landed with an error can be forgotten (`TestRemoveNotesMap_AWriteUnderWayDoesNotBringItBack`, `TestTenantCreate_StartsWithoutTheNotesOfADeletedOne`, `TestRegistryOnCells_ANoteWhoseWriteReportedAnErrorCanBeForgotten`).

### Changed
- The TLA+ model of the notes store covers a replica that starts before the map exists and several writes at once, which it took for granted before (`docs/tla`).

## [2.20.2] - 2026-12-23

### Changed
- A filtered list of the memory (`pkg/memstore`, `Filtered`) takes room for the items it returns, not for every item of the store.

## [2.20.1] - 2026-12-23

### Added
- **A TLA+ model of replicas that share the note cells (`docs/tla`).** It checks that no forgotten note comes back and no edit is undone while a replica embeds its notes again for another model. Documentation only: the program is the same as in 2.20.0.

## [2.20.0] - 2026-12-22

### Changed
- **The words of the memories take half the memory, and a search is about 15% faster (`pkg/memstore`).** The results are the same. The index of the trigrams of every word is gone: only the few items near the last place of a result need their overlap, which is now read from their words (`TestTrigramOverlap_MatchesTheReference`). Where a word is in its text takes 1 byte and not 12, the normalised text is kept only where it has other words than the lower-cased one, and a word or a pair of words is held once and not once per item. In the benchmarks: 25.6 KB an item before, 12.8 KB now, and 23.4 ms before, 20.9 ms now for a search over 20,000 items.

### Removed
- `memstore.NewTrigramIndex`. Its result was an unexported type.

## [2.19.3] - 2026-12-22

### Changed
- **A lexical search works out the trigram overlap only for the items it could still bring into the result.** The overlap is a tie-breaker worth at most 20 points, but was worked out for every item that shares a trigram with the query, which took most of the time. The results are the same. At 20,000 items a search takes 24 ms, 94 ms before (`BenchmarkKeywordSearch`). The counter `search.kw_trigram_hits` now looks at those items only (`pkg/memstore`, `TestRankAndLimit_TheBoundIsWideEnough`, `TestKeywordSearch_TheBoundLeavesOutNoResult`).

## [2.19.2] - 2026-12-22

### Changed
- The cell index refuses a vector whose length differs from its partition's rows. The callers already check the length, so nothing changes for them (`pkg/memstore/index`, `TestSubjectIndex_RefusesAVectorItsBlockCannotHold`).

### Fixed
- **An embedded struct is known by its declaration, not by a word in its name.** A struct named like `interfaceInfo`, or with `interface` in a type parameter's constraint, was taken for an interface, so calls to its promoted methods had no edge. An interface with `struct{}` in a constraint was taken for a struct. A map gets the edges when it is rebuilt (`internal/codegraph/graph/link.go`, `TestIsGoStruct_ReadsTheDeclaredKind`).

## [2.19.1] - 2026-12-22

### Changed
- **Grouping near-duplicate notes splits each note into words once.** Every comparison split both notes again, and most of the time of a search that returned a full list went there. 40 notes of 60 words, all different: 22 ms before, 2 ms now (`pkg/memstore`, `TestClusterNearDuplicates_SplitsEachItemOnce`, `BenchmarkClusterNearDuplicates`).
- **`get_graph_impact` says how to ask for callers only.** Its description starts with `direction=callers` and `exclude_tests=true`, and a long reply that mixes callers and callees points at them. The defaults are the same. The voice tool of that name takes both arguments too (`TestImpactResult_ALongMixedReplyPointsAtCallers`, `TestVoiceImpact_TakesDirectionAndExcludeTests`).

### Fixed
- **A call to a method of an embedded Go struct has an edge.** With `type A struct{ B }`, `a.MethodOfB()` was left unresolved. The linker now looks on the embedded structs, the shallowest first, and stops at an embedded interface or a type of another module, whose methods it cannot know. Against the Go type checker on five projects it finds 251 of 263 such calls (10 before), with no wrong edge added and none lost. A map gets the edges when it is rebuilt: `FactsVersion` is 3, so an older map is reported as stale, and `xray graph serve` parses it again with its stored vectors (`internal/codegraph/graph/link.go`, `TestBuild_PromotedMethodResolvesToTheEmbeddedStruct`, `TestBuild_PromotedMethodNeedsProof`).
- **A server killed while it saves a map leaves no file behind for good.** The unfinished `.tmp-*` file stayed beside the map. The next save, and the start of a `-writable` server, remove those that nothing has written to for an hour (`TestWriteSnapshot_RemovesAbandonedTemporaryFiles`).

## [2.19.0] - 2026-12-22

### Added
- **A search can be limited to partitions before it ranks (`pkg/memstore`).** `SearchConfig.SamePartition` names the partitions a search may read; without it every index is read, as before. `Store.KeywordSearchScoredKeep` and `index.CellStore.SearchScoped` are the two channels on their own, each with a scope and a per-cell predicate.

### Changed
- **The cell index and the word index are kept per partition.** A search reads the caller's own partition, the cells of none and the shared ones, so its cost follows the size of that partition and not of the store (`TestHybridSearch_ReadsNoOtherPartition`, `TestLexSet_FollowsTheItem`).
- **What a caller may see is settled before the ranking.** Hits of other partitions were dropped from the ranked window afterwards, so enough of them left it empty or half full, and one could pass for the confident lexical answer. Token weights of a scoped search now come from the partitions it reads. A search routed to a subject is limited the same way (`index.CellStore.SearchSubjectScoped`).
- **Vectors lie side by side, scaled to length 1.** Comparing a query with a cell is one multiplication per number over adjacent memory, on every processor: 0.26 ms for 6,250 cells of 256 dimensions, 4 ms for 100,000. A change overwrites one row (`pkg/memstore/index`, `TestCellStore_BlocksMatchAPlainScan`).
- **A lexical search takes from the vocabulary what it used to work out by reading every item.** Which words match which query token is settled once per search, one typo is found in one pass without a table, and only the returned items are copied. The results are the same: 336 ms became 27 ms at 12,500 items (`TestCoverage_SaysWhatReadingTheItemsSays`, `TestWithinOneEdit_IsTheEditDistance`).

### Fixed
- **Tags changed through `Store.Mutate` count for the search.** The item was not indexed again, so its new tags had no effect until it was stored the next time (`TestMutate_MovesTheItemToItsPartition`).
- **A search can read an item's links while one is replaced.** `AddLink` changed the slice in place, which a search shares (`TestKeep_SeesLinksThatDoNotChange`).
- An empty embedding is refused, and a cell whose vector is all zeros has no edges in a neighbourhood.

## [2.18.0] - 2026-12-22

### Changed
- **An edited file or a saved note no longer rebuilds its map's indexes.** `update_code_graph`, `remember`, `forget` and the memory file sync rebuilt the map's whole vector graph and keyword index after every change, and searches of that map waited: 7.9 s on a map of 19,550 nodes. The vector graph is gone: a search compares the query with every node, which takes about 4 ms on that map and costs a change nothing. The keyword index re-reads only the nodes whose text changed. Both together now take about 22 ms on the same map (`internal/codegraph/index`, `TestTrigramIndex_SyncEqualsAFreshBuild`, `BenchmarkIndex_BuildAfterAnEdit`).
- **A code search finds the nearest nodes, all of them.** The graph was approximate and a kind filter ran after it, so on the same map its ten best code results held 75% of the true ten nearest by meaning. The scan is exact (`TestSearchSemantic_IsExactUnderAFilter`). A text copied into several files still takes one place among them.
- A snapshot no longer carries a vector index and is smaller. Older snapshots load as before. An X-Ray older than this one also reads the new files, and builds its own index when it loads one.
- `xray graph serve -brute-force` is accepted and has no effect: every search is an exact scan.

### Fixed
- A search during an update could read a node's vector while it was being written, or find nodes that had none yet. Unchanged nodes now keep their vectors throughout (`TestSearch_DuringAnUpdate`).
- A query embedded at another dimension than the map was passed to the vector search. It now gets no semantic results, and the log says why (`TestSearchSemantic_AnotherDimensionFindsNothing`).

- **A server killed while it saves a map no longer destroys it.** A map file was written over in place, and at shutdown the writes can outlast the time the system gives a process (about 5 s under launchd), which left half a file that no longer loads. A map is now written beside the old one and swapped in when complete (`TestWriteSnapshot_AFailedWriteKeepsTheOldFile`).

### Removed
- The `github.com/fogfish/hnsw` dependency.

## [2.17.0] - 2026-12-22

### Fixed
- **A memory search answers in milliseconds on a store that changes.** After a cell was deleted, or its vector replaced, the next search rebuilt the whole vector graph of that subject before it answered: 7.4 s at 12,500 cells of 256 dimensions, and nearly every search on a busy store. The cell index has no graph any more. A search compares the query with every cell, which is exact, takes milliseconds on the same store and grows with cells times dimensions; a change costs nothing. `SearchByEmbedding` and `Neighborhood` waited the same way and are fixed too. The code-graph index keeps its graph (`pkg/memstore/index`, `TestSubjectIndex_ASearchSeesEveryChangeAtOnce`, `BenchmarkSubjectIndex_SearchAfterADelete`).
- **Equally similar cells come back in one order.** The newest first, then by id, so `SearchByEmbedding` gives the outcome recorded last for a templated text. Cells with the very same vector are all returned; the graph kept one of them (`TestCellStore_EquallySimilarCellsAreOrdered`, `TestSubjectIndex_IdenticalVectorsAreAllReturned`).

## [2.16.0] - 2026-12-15

### Changed
- **`recall` ranks notes by their words and their meaning together.** A query ranked the notes by cosine alone, so a sibling of the note asked for often came first: notes share a vocabulary, and the rare word in the question is what tells them apart. `recall` now fuses a BM25 order over the notes with the cosine order by reciprocal rank (`internal/codegraph/index/bm25.go`, `index.Select.Fuse`). On 1,011 notes and 120 queries the right note came first for 82% of plain questions (68% before) and was in the first ten for 98% (88% before); for keyword queries first place rose from 87% to 93%.

### Fixed
- **`recall` returns a note once.** A memory file present in several project folders is several notes with one text, and each copy took a place in the reply: a third of the first five places held a note already listed. Notes with the same text now collapse to the best ranked one, which reports the rest in `copies` (`internal/codegraph/mcpserver/recall.go`).

## [2.15.1] - 2026-12-15

### Changed
- **A tenant endpoint on a local open server offers `update_code_graph`.** Since 2.13.1 no tenant endpoint offered it, so an agent connected at `/mcp/t/<tenant>` could not re-index a file it had just edited and its maps went stale. On a loopback server with no `-require-token` the plain `/mcp` already offers the tool to every local process, so the tenant endpoint now offers it too. Behind a token nothing changes: a tenant's agent still cannot re-index the shared maps (`cmd/xray/graph_tenants.go`).

## [2.15.0] - 2026-12-15

### Added
- **`get_graph_impact` answers "who calls X" in one call.** The walk went both ways and returned only names and distances, so callers, callees and tests came back mixed and a caller question needed one `get_graph_node` per function. `direction` is now `both` (the default, unchanged), `callers` or `callees`, and `exclude_tests` leaves tests out. A one-way reply gives each symbol's kind, file and line, the node it was reached through and the edge kind, and says whether the list is complete or was cut at `max_nodes` (`internal/codegraph/graph/graph.go`, `internal/codegraph/mcpserver/results.go`). `xray graph impact` takes `-direction` and `-exclude-tests`.
- **`get_graph_node` takes `relations_only`.** It returns the node's identity, file, line and relationships without the body, for tracing edges (`internal/codegraph/mcpserver/mcpserver.go`).

### Fixed
- **A Go function used as a value has a caller.** A handler passed to a registry, set in a struct literal, assigned or returned was not a call, so it had no incoming edge and its registration was missing from every impact walk. The Go parser now emits a `references` edge for such a use, and the linker keeps it only when it resolves to a function of the repository; locals and parameters are never taken for a function of the same name (`internal/codegraph/parser/extract_go.go`, `internal/codegraph/graph/graph.go`).
- **A method call on the first value of a multi-result call resolves.** `a, b, c := s.get()` left `a` untyped unless the results were `(T, error)`, so `a.Method()` had no edge. The first result of any result list is now typed (`internal/codegraph/parser/helpers_go.go`).
- **A call through a struct field of func type resolves.** With `client func() *Client`, `c := p.client(); c.Fetch()` had no edge. The field's result type is recorded and the linker follows the call (`internal/codegraph/parser/helpers_go.go`, `internal/codegraph/graph/link.go`).
- The three code-graph fixes above reach a map when it is rebuilt.
- **A search for one kind of cell does not rebuild the vector graph.** After a cell was deleted, or its vector replaced, the next search rebuilt the whole graph of that subject (about four seconds at 10,000 cells), also a search filtered by kind, which scans the entries and never reads the graph. A kind search now leaves a dirty graph to the next search that reads it (`pkg/memstore/index`, `TestMemoryCellStore_AKindSearchDoesNotRebuildTheGraph`).
- **A cloned item has its own data map.** `Item.Clone` copied the tags, links and evidence but shared `Data` with the stored item, so a caller that changed the data of an item it got from `Items` changed the stored item too, without the store's lock (`pkg/memstore`, `TestItem_CloneSharesNoSliceAndExpiry`).

## [2.14.0] - 2026-12-09

### Added
- **An embeddings endpoint that checks credentials works.** Until now gateway mode sent none, so LiteLLM, vLLM or llama.cpp `--api-key` answered 401 to every embedding. Two environment variables now apply to the `--embedding-endpoint` host (`POST /v1/embeddings`, and `POST /tokenize` for `--embedding-max-input-tokens`) in `xray serve`, every `xray graph` command and the SDK: `EMBEDDING_API_KEY` is sent as `Authorization: Bearer <key>`, the scheme OpenAI-compatible servers check; `EMBEDDING_HEADERS` adds any other headers as `name=value,name=value` with percent-encoded values, the format of `OTEL_EXPORTER_OTLP_HEADERS`, for a gateway that reads its key elsewhere (`x-litellm-api-key` on a LiteLLM behind a proxy, `api-key` on Azure OpenAI). They go to that origin only (scheme, host and port; host case and the default port do not matter), not to a redirect target, so `localhost` and `127.0.0.1` are different endpoints. A leading `Bearer` scheme in the key is dropped, and a key that is only the scheme is refused. A malformed value, a header that would break the request (`Content-Type`, `Accept-Encoding`, `Content-Encoding`, `Expect`, `Host`, the framing headers, `Proxy-Authorization` and `Proxy-Connection`), an `Authorization` that is only the `Bearer` scheme, an endpoint that is not an `http://` or `https://` URL while credentials are set, or an `Authorization` set by both is refused when the embedder is built, without echoing the value: `xray graph` commands exit with the error; `xray serve` logs it and, as for any embedder init failure, runs without semantic memory and, with `--mental-maps-dir`, without the code-graph tools. The endpoint's response body or error message in an error has the configured credentials masked: the key and every header whose name says auth, key, token, secret, password, credential, cookie, session or signature at any length, with the token of a value such as `Bearer …`; other header values (an org or tenant id) only from 8 bytes, so an ordinary error stays readable. The quoted text is cut to 512 bytes on a character boundary, since a gateway may echo the key it got. The startup logs and a failed request's error show the endpoint without userinfo or query; the startup logs name the headers sent (never their values) or say none are set, and warn when they go over plain http to a host other than loopback; a 401 or 403 from `/v1/embeddings` or `/tokenize` says to check both variables. In Vertex AI mode (no `--embedding-endpoint`) they are ignored with a warning. They are environment variables, not flags, so they stay out of `/proc/<pid>/cmdline`. The chart sets both from one Secret with `embedding.secretName`, keys optional; the Secret is read at start, so a rotated key needs a rollout (`internal/embedclient`).

### Fixed
- **`/mcp/t/<tenant>` no longer tells a caller which tenant names exist.** A valid token got 401 for an existing tenant it was not granted and 404 for an unknown one; without `-require-token` even a request with no token saw 401 and 404 apart, because the router looked the tenant up before the token. The router now checks the token first: no token, or a wrong or expired one, gets 401 with the `Bearer` challenge on every tenant path, as `-require-token` already answers in front of it (RFC 6750); a valid token gets the same 404 for an unknown tenant and for one it is not granted (ADR-069, decision 7).

### Documentation
- **ADR-069 and ADR-071 name what was built.** ADR-069 says that `--tenant-grants-file`, `tenantGrants`, `--mcp-agent-tokens-secret` and `notes.<key>` do not exist, and ADR-071 no longer says the `sqlite` backend refuses `--leader-elect` (that flag and the replica mesh exist only in `xray serve`). The message for a store whose `admin` is not an admin gives the fix for each backend: `xray graph agent-token` with `-store-path`, `-name` and `-tenants` on SQLite, deleting that agent's MemoryCell on cells. The help of `-tenants`, `-require-token` and `-memory-flush-dir` says they need a store, `-store-path` or `-store cells`, as the server checks; it said `-store-path`.

## [2.13.1] - 2026-12-05

### Changed
- **The test that guards the voice model's text is exact.** The check added in 2.13.0 (#118) looked only at sentences containing a verb such as "call" or "use", so a removed tool name in any other sentence passed, and a memory kind in a sentence with such a verb failed. `TestVoiceModelText_NamesOnlyRegisteredTools` now checks every snake_case word in the model-visible text against the registered voice tools, their parameters and enum values, and the memory kinds, and rejects `get_pinned_items`, `get_agent_notes` and `get_memory_items`. No production code changes.

### Fixed
- **`forget` on a tenant with no notes yet no longer names other tenants' memory maps.** Its "no map named …; registered maps: …" error listed every map, `mem.<other>` included, because `remember` and `forget` ran without the caller's visibility rule (`cmd/xray/graph_tenants.go`). The same held for the plain `/mcp` before its notes map existed. The note store is now scoped per caller like the resolver, and the isolation suite probes a tenant that has written nothing.
- **Review fixes:** `-store-import` of a tenant memory file works again; start-up flush directories are checked as one final set (`tenant=` clears one), and one directory spelled two ways (a link, another case on macOS) counts as one; the `MEMORY` name is refused on write only; a deleted tenant's memory is dropped on every replica and its rows at the next start; `-allowed-hosts` naming only this machine keeps local open mode; a refused map cell is not pulled again; memory files over 256 KiB are skipped, and skipped files are logged once.
- **A map cell or map file can no longer replace or drop a tenant's memory.** With a store, `mem.<tenant>` labels belong to the store: `AddSnapshotBytes`, `AddSnapshot` and `RemoveSnapshotByLabel` refuse them (`internal/codegraph/engine/registry.go`).
- **A tenant endpoint no longer offers `update_code_graph`.** One tenant's agent could re-index the shared maps every tenant reads (`cmd/xray/graph_tenants.go`).
- **A store no longer opens writes on a public address.** With no token and no `-writable`, the plain `/mcp` offers no `remember` beyond loopback (`cmd/xray/graph_servesnapshots.go`).
- **Local open mode needs no `-allowed-hosts`.** A loopback server that also accepts another Host (a reverse proxy) asks a token on tenant paths and hides tenant memory in the UI.
- **Memory files: no `MEMORY` name, no symlinks.** A memory named `MEMORY` (any case) overwrote the index; a link in the flush directory sent writes and reads to its target. Both are refused, in the writer and in the directory sync (`internal/memfiles`).
- **Two tenants cannot share or nest a flush directory**, and a file system root is refused (`internal/codegraph/access`). The tool handler and the sync of one directory now share one writer, so index lines are not lost. A server whose start-up flags give two tenants one directory refuses to start.
- **Limits:** a 10 s header timeout and 2 min idle timeout on the server, a 1 MiB request body cap, and a 256 KiB cap on one note or memory.
- **One bearer parser:** the tenant and admin endpoints accept the `Bearer` scheme in any case, like the outer layer. `-auth-token-file` with `-require-token` is refused at start instead of half-working.
- A sync scan in flight when its tenant is deleted no longer recreates the tenant's memory map. A token whose hash two agents carry (a hand-made agent cell) authenticates as neither.
- `tenant_delete` on `-store cells` drops the tenant from each agent in place, so a rotation another replica made at the same moment is kept and the old token does not work again (`internal/codegraph/cellstore`).
- With more than one replica, `agent_rotate`, `agent_set_ttl` and `agent_grant` no longer write back a replica's stale copy of the agent record. A grant or an expiry change on one replica within the poll interval of a rotation on another used to restore the old token hash: the rotated-away token worked again and the new one stopped. The store now reads the record and writes it back in one step (a transaction in SQLite, the resource version in cells) and a change to an agent that no longer exists fails instead of creating it.
- **A cell retired while `SeedAll` runs is no longer made active again by the list copy.** Since 2.13.0 (#133) `Store.Mirror` takes any unseen `resourceVersion` whatever its stamp, and `SeedAll` passed the `resourceVersion` of its list. A cell retired between the list and the mirror arrived as the stale list copy and came back `active`, at startup and when a replica takes the lease. `SeedAll` now mirrors list copies without a `resourceVersion`; only the reconcile, which reads the cell's latest cached state, passes it, so a GitOps restore still reaches the replicas. A cell retired during a start can still show as active until its own reconcile runs, as for any change made while the list is read.
- `tenant_delete` removes the tenant's stored notes even when the serving pod never loaded its map. Before, notes written through another replica stayed in the store and came back to a tenant created again under the same key after a restart.
- The chart with `replicaCount` above 1 no longer adds `--leader-elect`, the `--mesh-*` flags, the mesh Secret, the headless Service and the `leases` permission when it runs an `xray graph` mode (`serve`, `serve-snapshots`), which defines none of those flags and crash-looped on `flag provided but not defined: -leader-elect`. The memory server is unchanged.
- The embedders' log lines show the input on a whole character. Since 2.13.0 the text sent to the embedder ends on a whole UTF-8 character, but the `text=` preview in the warning about a cut input was still cut on a byte, so Ukrainian or emoji text logged a broken last character.

### Security
- `golang.org/x/net` 0.62.0 in both modules.

### Documentation
- The README is organised around the three ways to run X-Ray: locally (the tenant memory server on loopback with a SQLite file, for coding agents), on Kubernetes (the memory server, or the tenant memory server on cells with agent tokens), and as a Go package. It says which of the two servers has voice, REST and OAuth and which has tenants. The specification has a section on the tenant memory server: store, tenants, agents and tokens, and its local and auth modes.

## [2.13.0] - 2026-12-05

### Added
- **A voice session can follow links between memory cells.** The voice tool `get_memory_context` is the MCP tool of the same name: from an anchor cell it returns the cells it reaches over links (same `anchor` and `max_depth`, 3 hops by default and 8 at most, shared cells only, bodies compressed like `search_memory`'s, at most 20 cells per answer with a `truncated` flag when more matched). A document assistant whose sections link to the next one (`precedes`) no longer has to guess neighbour ids. It follows `voiceConfig.enabledTools` like the other read tools.

### Fixed
- Text cut for the embedder (the input cap, the query-cache key, and a code-graph doc section body) now ends on a whole UTF-8 character, so Ukrainian or emoji text is no longer left with a broken last character. The limits and the ASCII result are unchanged.
- **The voice model is no longer told to call tools that do not exist.** After ADR-051 folded `get_pinned_items` and `get_agent_notes` into `fetch_memory` and `list_memory`, the pinned-items system-prompt line and the `upsert_memory` and `delete_memory` descriptions still named the old tools, so the model got `unknown tool` or guessed; the default voice system prompt named `get_memory_items`. They now name `fetch_memory` (no ids returns the pinned items) and `list_memory(kind="note")`. A test checks every tool name in the default prompt, prompt additions and tool descriptions is registered.
- **The search docs and comments match the code.** The spec and the Graphiti plan no longer describe the removed cross-encoder reranker, and the search comments no longer say lexical-first (the default fuses both channels).
- **ADR-016, ADR-019 and ADR-020 point to ADR-037** for the retired `agent_note` kind and for `scope`, which is `public` or `private`, not `global|domain|service`.
- **A GitOps restore of a retired `MemoryCell` reaches the running replicas.** `Store.Mirror` dropped any incoming cell stamped older than the in-memory item, to protect a local change not yet written back. A cell retired by `supersede_memory`, `expire_memory` or `consolidate_memory apply=true`, then restored by Flux to its manifest (`active`, the manifest's older `updatedAt`), stayed retired in every running replica until it restarted. An item that holds no change of its own (its content is the last the cluster said) now takes a cell with a new `resourceVersion` whatever its stamp; a local change not yet written back stays protected. A caller of `Mirror` that sets no `Item.ResourceVersion` sees no change.

## [2.12.1] - 2026-12-04

### Changed
- On a tenant path the tool descriptions, `get_graph_stats` counters and error messages name only the maps that tenant may see, and `/graph` with no map picks a visible one.
- The live feed sends a search's query text only to subscribers that see every map; a subscriber limited to some tenants gets the hit nodes it may see without the text.

## [2.12.0] - 2026-12-03

### Added
- **Multitenancy, notes in a store, and Claude Code memory as a map in `xray graph serve-snapshots` (ADR-069, ADR-070, ADR-071).** Opt-in: with no `-store-path` and no `-store` nothing changes.
  - **Store.** `-store-path` keeps notes maps, tenants and agents in one SQLite file (folder `0700`, file `0600`), one row per note, loaded at start without embedding again; `-store-import` copies an existing notes file in once. `-store cells` keeps the same records as `MemoryCell` objects in Kubernetes, notes as `private` cells.
  - **Tenants and agents.** `/mcp/t/<tenant>` serves a tenant, whose memory is the map `mem.<tenant>`, hidden from every other tenant. `/mcp/admin` creates tenants and agents while the server runs (`tenant_create`, `agent_create`, `agent_grant`, `agent_rotate`, `agent_set_ttl`, `agent_delete` and more). Only token hashes are stored; tokens expire (`-agent-token-ttl`, default 90d). A store with no working admin gets one at start, its token printed once.
  - **Claude Code memory.** On a tenant path `remember` with a project and a name saves a memory and replaces it on a second save; a tenant's flush directory gets Claude Code's Markdown file and its `MEMORY.md` line, and is read back every `-memory-sync-interval`. A free note (`title`, `attrs`, `ttl`) works on the same path, so agents written for the plain endpoint run unchanged.
  - **Local and cluster.** On loopback with no auth mode a client picks its tenant by path and needs no token. `-require-token` puts every route behind an agent token except `/healthz`; a browser signs in with a form at `/login` (the token in a POST body, a session id in the cookie). The UI and its live feed show each agent the shared maps and its own tenants' memory, and everything to an agent granted every tenant.
  - **Maps in a cluster.** With `-store cells`, `mental_map` cells add maps inline (`data.graph`) or by a digest-pinned OCI reference (`data.graphRef`), pulled with the workload's Google identity or `-registry-pull-secret`.
  - **Chart.** `extraVolumes`, `extraVolumeMounts` and `strategy`; `charts/xray/examples/values-snapshots-cells.yaml` runs the snapshot server in auth mode, internal only, with the embedder sidecar.

### Changed
- `-auth-token-file`: a browser signs in at `/login` instead of `/ui?token=`, and the cookie holds a session id, not the token.

## [2.11.0] - 2026-12-02

### Added
- **The maps loaded by `--mental-maps-dir` have a graph page at `/v1/maps/`.** The server gave them to voice and MCP only, and its graph page lived in `xray graph serve-snapshots`, so a map loaded this way could not be looked at. `/v1/maps/` serves the same page, with the map selector, and its `projects`, `graph`, `node`, `search`, `version` and `metrics` endpoints, for every map in the registry, including maps carried in `MemoryCell`s. It sits under `/v1/` behind the same sign-in as the rest of the API (an unsigned browser is sent to sign in, a script gets 401), follows a path in `--public-url`, and is read-only. The About link and the live `/ws` stream are left out. Without `--mental-maps-dir` nothing changes.

## [2.10.1] - 2026-11-21

### Added
- **`google:*@<domain>` in `--access-users` admits every Google account of `--google-domain` (ADR-066).** With `--access-admins` set only listed principals sign in, so a deployment could not admit its whole Workspace while naming the admins by address. The entry admits every account as a member and the admins stay named. It grants sign-in only: in `--access-admins`, or with a `*` anywhere else in an address, or for another domain, the server refuses to start with a message. It matches Google sessions only. Without it nothing changes.

### Fixed
- **The memory map no longer crashes the page when a recall lights cells.** The production build dropped `d3-transition`, so `selection.interrupt()` and `.transition()` did not exist and a hit threw `a.interrupt is not a function`. The map now imports `d3-transition` explicitly (`d3` is `sideEffects: false`), and it is a direct dependency of the UI.

## [2.10.0] - 2026-11-19

### Added
- **More than one replica: `--leader-elect` and `--mesh-tls-dir` (ADR-068).** With `--leader-elect`, one replica, elected with a Kubernetes Lease (`--leader-lease-name`), runs the retention sweep and the episodic reaper, deletes a cell at its deadline, writes stored embeddings and status back to cells, and writes the stats to the cell; every replica still serves and mirrors every cell. With `--mesh-tls-dir`, the replicas talk over mutual TLS (`--mesh-address`, `--mesh-port`, `--mesh-service`) and share their counters, each person's daily token spend (so a cap holds across replicas, not per replica), logins, OAuth client registrations and MCP authorization codes (so `/authorize` and `/token` may land on different replicas). The chart turns both on above one replica: a self-signed mesh certificate kept across upgrades, a headless Service, the `leases` permission. An authorization code is redeemed once across replicas even when the same code reaches two at once: the replica that issued it decides. The mesh accepts a connection only from a pod the Service resolves to, and an authorization code frame carries a MAC under the OAuth signing secret. The Lease, the counter exchange and the mesh are public packages: `pkg/leaderlease`, `pkg/meshsync`, `pkg/mesh`. A replica logs a mesh peer it loses, next to the one it connects to. A Google, GitHub or Entra sign-in started on one replica completes on another: the callback asks the replica that started it, and the state cookie is signed with a key derived from the OAuth secret.
- **`--mcp-member-access` (default off) lets a signed-in user who is not an admin use MCP (ADR-067).** MCP was admin-only because a token holder can read anyone's private notes by passing their hash as the subject. A member token gets `xray:memory.read` and the new `xray:memory.write.own` and is bound to its owner: a subject argument is replaced by the owner's hash (an empty subject still reads shared cells only), writes are private only, `consolidate_memory` stays admin-only, and MCP stops creating private cells for a member who holds 1000. With the flag off, `/authorize` and the discovery metadata are unchanged and member tokens already issued are refused.
- **A pre-registered public MCP client with fixed redirect URIs: `--mcp-static-client-id` and `--mcp-static-client-redirect-uris`, with `--mcp-oauth` (ADR-065).** Open registration accepts only loopback and custom-scheme redirect URIs, so a client that is given a client ID and posts the code to its own https callback could not connect. The pre-registered client must use one of its redirect URIs exactly (https, or http on loopback), and the user approves it on a consent page bound to the browser session and the request. Open registration is unchanged.
- **`--access-users` and `--access-admins` (or `ACCESS_USERS`, `ACCESS_ADMINS`) name who may sign in and who gets the admin interface, with any sign-in provider (ADR-066).** Sign-in admitted whoever a provider's gate admitted, and the admins were a hand-kept list of user hashes on the configuration cell. With either list set, only the listed principals sign in. A principal is `google:<address>` in `--google-domain`, `github:<numeric user id>` or `azure:<object id>`; ids rather than logins, because a login can be renamed and taken by someone else. The lists are checked at every sign-in callback, on every session use, at `/authorize` and for voice writes. A malformed principal, a principal for a provider that is not configured, a Google principal outside `--google-domain` or a list that parses to nothing stops the server at start. `writeAllowedUsers` still grants the admin interface to a user who signs in. With neither list set, sign-in and the admin interface work as before.
- **The server can run under a path of a shared host: a path in `--public-url` (`https://gw.example.com/path`) mounts it there (ADR-064, #68).** X-Ray assumed it owned the host root, so behind a proxy that routes one path to it, redirects, the PWA and the cookies went to the root, and the session cookie reached every other service on the host. With a path, the server serves under it, and the login and logout redirects, the session and state cookies, the PWA manifest and the service worker stay under it. The OAuth metadata is also served at the host root with the path inserted (RFC 8414, RFC 9728), where MCP clients look first; route those two paths to X-Ray as well. The proxy forwards the path unchanged. `make build BASE_PATH=/path` builds the UI for it, and an image is bound to the path it was built for (the server warns at startup if they differ). Without a path nothing changes.

### Changed
- `/token` rejects a `client_id` or `redirect_uri` that is sent and does not match the authorization code, for every client (RFC 6749, 4.1.3). PKCE still guards a request that omits them.
- A Google session is named by its full address, lower-cased, instead of the local part (a voice prompt still gets the local part), and an address that is not ASCII matches no access list (it signs in as before when no list is set). With an access list set, a Google session made before the upgrade matches no list and signs in again. Notes, quotas and the admin lists are keyed by the account id, so they are unaffected. The web UI's menu shows the full address, and panels pinned in the browser were stored under the old name, so they are pinned again once.
- The CORS and voice WebSocket origin check use the scheme and host of `--public-url`, which is all a browser sends as `Origin`, so a trailing slash or a path no longer breaks them. The service worker starts with an empty `BASE` constant at the host root.

## [2.9.0] - 2026-11-10

### Added
- **`--otel-service-name` sets the `service.name` of an instance's spans (#72).** Every instance sent its spans as `xray`, so a trace backend that routes by service name treated all instances alike, and `--otel-project` sets only the openinference project. The flag defaults to `xray`, so nothing changes unless it is set. Prometheus metrics are pulled per target and keep `xray`.
- **Voice sessions can compress their context, behind `--voice-context-trigger-tokens` (default 0, off; ADR-039).** Resumption keeps a session alive across the connection recycle, but Gemini Live also limits audio-only sessions to 15 minutes unless the context is compressed. With a trigger set (5000-128000 tokens), the server asks Gemini for a sliding window: once the context passes the trigger the oldest turns are dropped, never the system instruction. `--voice-context-target-tokens` (below the trigger; 0 leaves it to the server, half the trigger) is the size it is cut to. The pair can also be set per instance with `contextTriggerTokens` and `contextTargetTokens` in the configuration cell's `voiceConfig`, and the chart sets it with `voice.contextTriggerTokens` and `voice.contextTargetTokens`. A pair that fails the check stops the server at startup; one in the cell is logged and ignored. A resumed connection keeps the compression. The `MemoryCell` CRD gains two fields; Helm does not upgrade CRDs, so apply `charts/xray/crds/` before setting them.

### Fixed
- **A recall lights the tagged region it belongs to (#69).** When a kind is split into categories by tag (ADR-035), a hit lit only the kind's bare region. A hit event now carries the tags of shared items, re-read from the store (a private item carries none, and the query is still never sent), and the graph places a hit by its kind and tags. An older server sends no tags and hits are placed by kind alone.
- Synapse lines in the graph are thin and faint at rest and take the full style on hover, so a dense store does not bury the regions. The stats text in the graph's corner scales with the screen (11-20 px) instead of a fixed 10 px.

## [2.8.0] - 2026-11-09

### Added
- **`--embedding-max-input-tokens` cuts embedding input to the model's window (#61).** The input cap counts bytes and the model's limit is tokens; a dense policy section reached 607 tokens within 1800 bytes against nomic-embed-text-v2-moe's 512, and llama.cpp answered 400 instead of truncating, which failed `xray graph snapshot` and left such a cell unindexed. With the flag set (0, the default, is off), an input over the window is cut, when it is sent, to the longest prefix that fits, counted by the endpoint's own `POST /tokenize`; cache keys and fingerprints keep the byte-capped text. The graph snapshot fingerprint carries the window, so a map built without it is rebuilt.
- The window is set with the flag (the server and the `xray graph` commands), with `memory.WithMaxInputTokens` in `pkg/memory`, and with `(*codegraph.Embeddings).SetMaxInputTokens` in `pkg/codegraph`; the embedders take it through `SetMaxInputTokens`, next to `SetUsageSink`. No constructor signature changes.
- When the endpoint cannot count (an OpenAI-compatible gateway with no `/tokenize`, or a failing tokenizer), the byte-capped text is sent with a warning and the server's answer decides; a tokenizer error is not an embed error. A 404 or 405 from `/tokenize` is logged once and the embedder stops counting for the life of the process.
- **Voice sessions survive the Gemini Live connection recycle, behind `--voice-session-resumption` (default off, ADR-039).** Gemini Live closes a connection about every 10 minutes and warns with a GoAway 30–60 s before; X-Ray ignored it, so sessions ended at 9m31s–9m50s with `GoAway deadline exceeded`, and an upstream drop without a close frame (`1006 unexpected EOF`) ended them at any time. With the flag on, the session keeps the latest resumable handle and reconnects with it on a dropped connection, and after a GoAway at once when nobody is speaking, or, while the user or the model is speaking, once that turn has ended and the handle that covers it has arrived; the browser stays connected and the conversation continues from the server's state. On Vertex the session also asks for the index of the last client message each handle covers, keeps what it sent since (up to about 10 s of microphone audio), and sends the speech in it again on the new connection at the pace it was spoken (a burst gets the stream ended with 429), so what the user was saying is not lost in a reconnect. One attempt per drop: a rejected handle ends the session as before. The configuration cell's `voiceConfig.sessionResumption` overrides the flag per instance, and the chart's `voice.sessionResumption` adds the flag. The `MemoryCell` CRD gains the field; Helm does not upgrade CRDs, so apply `charts/xray/crds/` by hand before setting it.

### Fixed
- A Gemini Live GoAway is logged with the time left and recorded on the session span; it used to be invisible.
- When a voice session ends, the browser gets `done` and a WebSocket close frame at once, 1000 for a normal end and 1011 when the voice model connection failed. The server never closed the socket, so the browser learned of the end only after its next frame, 16–104 s late in production logs, and then saw 1006.

### Changed
- A graph map node (a code symbol, or a document cell in a document map) whose text is cut at the byte cap inside a multi-byte character now ends one character earlier, on the character boundary, so its vector is recomputed once after the upgrade.
- The released image is built for `linux/amd64` and `linux/arm64` (`make push` passes `--platform` to ko), so the chart runs on arm64 nodes.

## [2.7.0] - 2026-11-06

### Fixed
- **Cells whose vectors are stored on the cell are found by meaning again after a restart.** Since 2.3.0 the server left a cell out of the vector index when it already carried its embedding and an indexed status. The vector index lives in the process, so after every restart semantic search missed exactly the cells whose vectors had been stored, and found only those embedded since the start. Every public cell is now loaded at start and on every reconcile, from its stored vector, with no embedding call and, once the cell is marked indexed, no write to the cluster. Seeding an unchanged cell again adds nothing to the index, and a cell whose subject changed leaves its old place, so a cell never shows up twice in search results or makes the index grow.
- **A changed text is embedded again.** A cell kept the vector of its old text after its title or content changed (a GitOps apply, an MCP or voice upsert), so semantic search kept answering for the old text until someone removed `spec.embedding` by hand. A stored vector now carries the annotation `xray.triageagent.dev/embedding-fingerprint`, a SHA-256 of the embedding model, its dimension and the text sent to it, and a short hash of the vector itself, written in the same update as the vector. A cell whose text, model, dimension or vector no longer matches is embedded again, and an upsert that changes the text drops the old vector. While the embedder is down, such a cell stays searchable by the vector it carries and is embedded when the embedder answers. No CRD change.
- A cell written before this version has a stored vector but no fingerprint, so it is embedded once more after the upgrade, then not again. The first start can make a few more embedding calls than there are such cells: the startup pass and the controller's first reconciles run side by side, and a write that loses that race is dropped and the next reconcile finds the cell current.
- The ADK adapter module (`adapters/adk`) builds again: its go.mod and go.sum follow the root module they replace, after 2.6.0 and 2.6.1 moved the shared dependencies. `go mod tidy` only; no code change. The `adapters` CI job had failed on `main` with "updates to go.mod needed".

### Changed
- `cellsync.Decide` sets `Index` for every public cell this instance owns whose item is active (an empty or `indexed` status reads as active), unless it is a config or never-embed cell, whether or not it was indexed before. A cell of another instance, a retired cell kept by `KeepRetired` and any other inactive cell are not indexed.
- `index.CellStore.EmbeddingFingerprint(doc, embedding)` is the value of `index.FingerprintAnnotation`, and `SeedOrEmbed` seeds a stored embedding only when the annotation equals it. A host that persists the embedding `SeedOrEmbed` returns writes the annotation in the same update, or the cell is embedded again on every sync. When the embed fails, `SeedOrEmbed` seeds a stale stored vector of the index's dimension and still returns the error.

### Security
- **Every listener is plain TCP: `godebug multipathtcp=0` in the main module (CVE-2026-98432).** Go 1.24 and later ask the Linux kernel for a Multipath TCP socket on every `net.Listen`, and the kernel use-after-free in IPv4 TCP connection setup (CVE-2026-98432, CVSS 9.8, fixed in 5.10.272, 5.15.223, 6.1.190, 6.6.159, 6.12.113, 6.18.56) is reachable, as far as the published exploit goes, only through an MPTCP listener. No client of ours negotiates multipath, so the default is off at build time for every binary; a patched kernel stays the fix. The build is verified with `go version -m <binary>` showing `DefaultGODEBUG=multipathtcp=0`.

## [2.6.1] - 2026-10-30

### Fixed
- A kind-filtered search of the cell index no longer drops results when a cell has a zero-norm embedding. It scores NaN, and NaN at the root of the top-K heap was never displaced, so the search returned the first entries it visited instead of the best. This regressed in 2.6.0, from the top-K scan.
- The server does not set a Go memory limit for a container under 80 MiB, where the scaled limit was zero or too small to run in.
- A tree-sitter parser is closed when setting its language fails; it leaked before.

## [2.6.0] - 2026-10-30

### Added
- **Regions for voice.** The voice tool `get_memory` also returns the graph's regions, the display categories of ADR-035 in their configured order: per region its item count, and for cells carrying a `doc:<id>` tag (the sections of one source document) the number of documents and sections and up to 50 document titles. A voice agent can now say how many documents there are and what a region holds; it used to count cells by kind, sections included, or count a capped `list_memory` page.

### Fixed
- The server sets the Go memory limit to 80% of the container's memory limit at start (cgroup v2, then v1) unless `GOMEMLIMIT` is set. Without one the collector waits for the heap to double, which in a 256Mi pod can be past the limit, so the pod was killed before a collection ran.
- The tree-sitter parsers a code-graph parse, update or re-index creates are freed when it is done. They were never closed, so every one leaked a native parser per language it touched.
- The GitHub and Azure sign-in responses are read up to 1 MiB, as the Google one already was.

### Changed
- A kind-filtered search of the cell index keeps only the best `topK` results instead of scoring every entry into a slice and sorting all of it: 690 KB and 5 allocations a search over 2,000 entries down to 8 KB.
- Rebuilding the cell index's graph after a delete snapshots one embedding per id, not every entry.
- The controller cache drops `managedFields` from the MemoryCells and Secrets it holds.

## [2.5.0] - 2026-10-30

### Changed
- A memory store holds about half the heap per item after `Restore`: 48 KB down to 25 KB per item on a 2,000-item benchmark (`BenchmarkRestoreHeap`). The vocabulary index kept one Go map per word or adjacent-word join, nearly always for a single item; each entry is now a sorted `[]uint32` over interned item ids, and joins are held in one map instead of two. The lexical cache keeps each word as a 12-byte span into text it already retains, where a string header and an 8-byte length cost 24. Posting-list slack is released once `Restore` finishes. Search results and speed are unchanged.

## [2.4.4] - 2026-10-29

### Fixed
- A deployment that splits one kind into several `ui.categories` by tag (ADR-035) gets each of them capped and counted on its own in the graph. The categories shared the graph's per-kind cap, so the first tag in id order filled it and the others drew few or no nodes, and every such region was labelled with the whole kind's count. `/v1/memory/summary` now caps per category and also returns `totalsByCategory`, which the graph uses for the region labels.

## [2.4.3] - 2026-10-29

### Fixed
- Swiping between tabs on a phone no longer stutters. Every touchmove re-rendered every tab, the Home graph included, and moving the graph repainted its SVG, which draws a drop-shadow filter on every tag line. The drag is now written to the panels once per animation frame, each panel keeps its own compositor layer, and the tab sections are memoised.
- The item view on a phone slides in when opened and slides out when closed, by the swipe or the back button; it used to appear and vanish at once. Its swipe-to-close re-rendered the item, markdown included, on every touchmove and dropped frames; the drag is now written to its style once per animation frame.

## [2.4.2] - 2026-10-29

### Fixed
- The mobile graph draws at most 25 nodes in total. The limit was 25 per kind, so a store with many kinds put up to 425 animated SVG nodes on a phone. The graph's regions now show only the total count per kind, as a bare number. The desktop graph is unchanged.

## [2.4.1] - 2026-10-29

### Fixed
- A voice session now saves its episodic memory before it hangs up. The chart's prompt asked for one at the end of a session, but its goodbye rule and the `end_session` description only said to say goodbye and hang up, so the model skipped the save and the next session started with nothing to recall. Both now put `save_memory` (kind=episodic) first, then the goodbye, then `end_session`.
- A voice session no longer crashes the server with `panic: concurrent write to websocket connection` when the model asks for several tools at once. The tool calls of a turn run in parallel and each wrote to the browser connection while the model's audio was being written; every write now goes through one lock.

## [2.4.0] - 2026-10-29

### Added
- **Google sign-in.** `--google-client-id`, `--google-client-secret` and `--google-domain` (or `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, `GOOGLE_DOMAIN`, chart `google.secretName`). Only accounts of that Google Workspace domain get a session: the check is on the ID token's `hd` claim, not the email suffix. Without `--google-domain` the server refuses to start unless `--allow-any-user`. Existing deployments derive the same session and MCP signing keys.

### Fixed
- `/v1/categories` leaves out a category's unset `tier` and `angle`. They were sent as 0, which the UI keeps, so a deployment that only relabels its categories had every graph region drawn at the centre.

## [2.3.0] - 2026-10-27

### Added
- **The memory engine as a Go library.** `pkg/memstore` (items, store, hybrid search), `pkg/memstore/index` (HNSW index and embedder), `pkg/memstore/hub` (live events, with a transport between replicas), `pkg/memstore/cellsync` (the decision for a cell, and the private-owner migration) and `pkg/memstore/memtest`. The server and `pkg/memory` run on the same engine, with their options kept (`WithEmbeddings`, `WithWriteDedup`, `WithRecallShaping`, `WithOrigin`). See ADR-062.
- `memstore.Lexicon`: the store's vocabulary index on its own (`Index`, `Remove`, `Candidates`, `DocFreq`, `Len`), for a host that prefilters its own documents with the same substring and one-edit matching.
- Engine switches, each off or equal to the engine's behaviour by default: per-kind default deadlines and renewal on merge, `Vocabulary.FactConfidenceOptional`, `Config.SkipIDText`, `cellsync.Options.KeepRetired`, source collapse and link expansion on the searcher.

### Changed
- **A cell past its retention deadline is deleted when the deadline falls** (`cellsync.Decide`), not at the next periodic sweep. `--retention-sweep-interval` stays as a backstop. Additive: nothing is deleted that the sweep would have kept.
- **The owner of a private item is a `user:<hash>` tag**, and the cell's `subject` names the instance that holds it. A private cell written by an earlier release (the owner in `subject`) is converted on first sync, idempotently, and reads the same meanwhile. The MCP and REST `subject` argument means what it did. The library reads a person's private items with `Store.KeywordSearchForUser` and `VisibleToUser`.
- **The server keeps its store resident**, fed by the cell watch, and no longer reads the cluster for keyword search. A mirrored item carries no embedding.
- A retired cell (refuted, superseded, stale) reaches connected clients as a delete event, whether it was retired here or on another replica.

### Fixed
- **Search ranking** (`docs/analysis/memory-search-review.md`). Punctuation is stripped from query and document tokens, so `bigquery.` matches `bigquery`. Conversational filler (`what`, `is`, `with`) no longer counts as evidence. A lexical answer is confident only when the matched words carry 75% of the query's weight, which means the semantic search runs when it should. The semantic score gap is applied after visibility, not inside the vector store. Keyword, semantic and exact-title rankings are fused with a deterministic tie-break. Provenance (`human`, `verified`), confidence and, for events, the event date weigh in the rerank. A fact that is restated keeps the higher-confidence, higher-origin, newer item.
- **Equal traversal scores are ordered by id**, so a graph walk returns the same result twice.
- **A person's private notes are no longer crowded out of a search or a list.** `MemoryStore.Search` ranks them on their own (`Store.KeywordSearchOwn`) and alternates them with the shared hits, and a list with a subject and no scope orders shared and private items together, newest first.
- **A lazily expired item leaves the lexical indexes**, as one retired by `Expire` does, so it no longer counts in word frequencies. `Store.CloneInto` builds the copy's indexes and inherits the vocabulary when given none, so a clone is searchable. `Store.GetFold` passes its result through the `Read` hook like `Get`. Refuting an item no longer copies the whole store.
- A two-token query no longer drops the item that matches only one of the tokens when that token carries enough of the query's weight (the reviewer's coverage exemption); the item with both tokens still ranks first.

## [2.2.1] - 2026-10-25

First public release. It replaces v2.2.0, which was withdrawn.

### Added
- **Typed memory** on Kubernetes. Items are `MemoryCell` custom resources in the API group `xray.triageagent.dev/v1`, each with a kind, a scope (`public` or `private`), a subject, tags, a confidence, typed links and an optional expiry. etcd persists, replicates and audits them.
- **Recall.** Search fuses keyword and semantic ranking, collapses near-duplicate facts and weighs query words by how distinctive they are. With an embedding endpoint it builds an HNSW index per subject; without one it falls back to keyword search.
- **Provenance.** Every item records who wrote it. A write that names a person is `human`, anything else is `derived`, and a model's write never replaces a person's. A refuted item retires the items drawn from it.
- **Code graph** (`xray graph`). Go and ten other languages, Markdown and YAML become one graph per repository with resolved call and import edges, served as `search_graph`, `get_graph_node`, `get_graph_impact` and `get_graph_risk`. Snapshots can be age-encrypted. Tree-sitter grammars are C, so only the CGO build (`make graph-build`, `bin/xray-parser`) parses.
- **Mental maps from a registry.** A `mental_map` cell with `spec.data.graphRef` (a digest-pinned OCI reference) is pulled and registered, so one deployment answers `search_memory` and the code-graph tools. `--registry-pull-secret` names a private registry's credentials, and `--mental-maps-snapshot-key` opens an encrypted snapshot.
- **Web UI**, embedded in the binary and served at `/`: the memory graph, search, per-kind lists, voice and a live view of recalls, lit the way optogenetics lights a neuron.
- **Voice** over a Gemini Live WebSocket, default model `gemini-3.8-live` (on Vertex, in the `eu` and `us` multi-regions; set `--voice-location`). A session opens with the user's newest notes and session memories. Each answer is limited to 6 tool calls and each session to 40, and `end_session` hangs up after the goodbye.
- **Sign-in off** (`--dev`) runs as a built-in user, so voice, personal notes and the live stream work locally.
- **Interfaces.** MCP over streamable HTTP with OAuth 2.1 or a shared secret, a REST API, a server-sent event stream, and Go packages to embed the memory store and the code graph in an agent, with an adapter for Google ADK.
- **Access control.** GitHub or Microsoft Entra sign-in, an optional GitHub org and team restriction, and read and write scopes for MCP clients.
- **Traces.** OpenTelemetry export with `--otel-endpoint`, `--otel-project` and `--otel-token-secret` (a bearer token read from a Secret), second-sized latency buckets, and a `voice first audio` log line per turn.
- **One Helm chart**, `xray`, and a static `xray` image, published to `ghcr.io/triageagent-dev` and built with ko.

### Security
- **A persisted session hash no longer works as a session token.** Restored sessions sit in their own map and are matched only by the HMAC of the presented token. Before, presenting the HMAC stored in the system configuration cell's status as a bearer token or cookie authenticated as that user until the session expired. Sessions that were restored and never used are also written back unchanged instead of hashed a second time.
- **`--dev` cannot be combined with a sign-in provider.** The server refuses to start with `--dev` and `--github-client-id` or `--azure-client-id`, so MCP, CORS and the API can no longer follow different authorisation models. `--dev` listening beyond loopback logs a warning.
- **A sign-in provider needs an org or tenant.** GitHub sign-in without `--github-org` and Entra sign-in without `--azure-tenant-id` refuse to start; `--allow-any-user` admits every account of the provider on purpose. The chart's `github.org` and `github.team` values were never rendered and are removed; set the flags in `args`.
- **Voice spend limits default to a limit.** `--user-daily-audio-token-limit` defaults to 500000 and `--max-concurrent-voice` to 20 (the chart values with these names were never passed to the binary and are removed). A session over its daily cap is closed by the server 45 seconds after the model is asked to say goodbye, and a concurrency slot is reserved before the session starts so parallel starts cannot exceed the cap.
- **The live event stream no longer carries what was asked.** A voice or MCP recall publishes the ids and kinds of the shared items it returned, never the query text or a private note's id.
- **A private item cannot be overwritten by naming its id.** Upserting an id that belongs to another subject's private item is refused.
