# ADR-074: A Tenant's Maps Come From a Registry

**Status:** Phases 1 and 2 built, the rest proposed. For a server in a cluster (`-store cells`) it replaces the
uploads of ADR-072 (decisions 2 to 5) and fills in section 8 of ADR-073. A standalone server (SQLite) keeps ADR-072 as it is.

## Context

Since ADR-072 a tenant uploads a map without vectors and the server embeds it. That puts the cost of every tenant's
documents on the server: one large map keeps the embedder busy for minutes, and the map with its vectors takes up to
24 MB of etcd. With `-shards` the uploads are off (`-tenant-maps 0`).

A map changes rarely, and a registry is made for storing and handing out such files. If the vectors are computed once,
away from the replicas that answer searches, those need only a reference.

A reference from a tenant is an address the server calls and a file it unpacks. So it must be settled which addresses
a tenant may name, with whose credentials the server calls them, and what it accepts from there.

## Decision

### 1. Three ways to add a map

| | Standalone (SQLite) | Cluster, the default | Cluster with map embedding turned on |
|---|---|---|---|
| Who embeds | the server, in the background, searches first (ADR-072) | whoever prepares the map, an operator as a rule | a worker of its own (section 7) |
| How the map arrives | upload with `xray graph push` | reference to a registry, with vectors | reference to a registry, with or without vectors |
| Needs | an embeddings endpoint | a registry | a registry for the maps, one for the vectors, a key for each tenant |

In a cluster a map is a reference, `registry/repository@sha256:…`; a tag is refused, since it can move. The server keeps
one cell a map, with the tenant, the name, the reference and nothing of the map. The cell carries the shard label of its
tenant. `xray graph push -to <repository>` builds the map, embeds it unless told `-no-embed`, pushes it with the
person's own registry login and prints the reference; with `-tenant` it also gives it to the server.

**A replica that answers searches never embeds a map.** It embeds searches and notes only.

### 2. Who may do what

| | Admin | Tenant's agent | Anyone else |
|---|---|---|---|
| Set the repositories a tenant's maps may come from (its *map sources*) | yes | no | no |
| Add, replace or remove a map from one of these | yes | only where the source says `tenant_adds` | no |
| List a tenant's maps | yes | yes, its own tenant's | no |

A tenant starts with no source, and `tenant_adds` is off unless set. So by default admins prepare and add the maps,
and may let a tenant add its own. The sources are part of the tenant's record and are changed with the admin tool
`tenant_set_map_sources`. The routes stay `GET`, `PUT` and `DELETE` on `/mcp/t/<tenant>/maps[/<name>]`; in a cluster the body
of a `PUT` is the reference, at most 4 KB. An admin uses them for every tenant, without a grant of its memory. A tenant's agent
does not replace or remove a map that came from a source only admins may use.

### 3. A map source

| Field | Meaning |
|---|---|
| `repository` | Host and path, e.g. `ghcr.io/acme/maps`. It allows that repository and those below it (`ghcr.io/acme/maps/docs`), not `ghcr.io/acme/maps-old`. Compared after parsing, never as text, and by the strict names of the OCI specification: no `..`. A host alone is refused. Of several sources a reference lies in, the longest counts. |
| `credential` | A docker config in the folder `-map-credentials-dir`, mounted from a Secret: `acme` is `acme.json`. Only its login for the source's own registry is used. Empty: the server calls without a login. |
| `encrypted` | `true`: a map that is not encrypted for this tenant is refused. |
| `tenant_adds` | `true`: the tenant's agents may add maps from here. Otherwise only an admin. |

- **The server never lends its own identity.** Its workload identity, its docker config and `-registry-pull-secret`
  are not used for a tenant's reference, also not after a refused call. Otherwise a tenant could read, through the
  server, what only the server may read. A source that should use the workload identity says so: `credential: workload`.
- A refused call answers the same whether the repository is missing or closed.
- The registry is called directly: a proxy would make the call instead, and nothing below could be checked.
- Only HTTPS, checked on every request, that to a token service included. The registry library takes plain HTTP by itself
  for private addresses and for localhost. Loopback and link-local addresses are refused when the connection is made,
  after the name is resolved, also for a redirect. A login is sent to the source's host and to the token
  service that host names, and not to a host it redirects to. Private addresses are allowed, since a
  registry may run in the cluster.

### 4. A key for each tenant

A map may be encrypted with age, as snapshots are (`xray graph keygen`). The server reads the tenant's private key from
`-map-keys-dir/<tenant>.key`, mounted from a Secret, and the list of maps shows the public one, so `push` encrypts
without being told a key. The folder is followed: a key added for a new tenant works without a restart.

A tenant's map is opened **with that tenant's key only**, never with another tenant's or with `-snapshot-key`. So a
tenant that names an artifact of another one, in a repository both may name, cannot open it. Where tenants share a
repository, `encrypted: true` is what separates them; the documentation says so.

The key protects the map in the registry. The server can read every map it serves.

### 5. What is in the artifact

An OCI artifact with exactly one layer of type `application/vnd.triageagent.xray.map.v2`: the line format of
ADR-072 (gzip over one JSON record a line), in age when encrypted, with two additions:

- the head names the embedding fingerprint: model, dimensions and input caps;
- a node may carry its vector: all nodes do, or none.

It is **not** a snapshot file. A snapshot is gob, which is not made for hostile input, and this file comes from outside.
The operator's own `graphRef` cells stay as they are (ADR-056): snapshot files, shared with every tenant.

The reader refuses, before it holds the data: more bytes than `-tenant-map-mb` and the vectors of
`-tenant-map-nodes` nodes take (from the manifest, and again while reading), an unpacked size over 16 times
`-tenant-map-mb` and those vectors, a line over 1 MiB, more than `-tenant-map-nodes` nodes, as many files or ten
times as many edges, a manifest over 1 MiB, a digest that does not match, a node of kind `Memory`,
a vector of the wrong length or with a number that is not finite. The map's label and the owner come from the reference's
record, never from the file. It carries no path of the owner's machine.

### 6. The model must be the server's

Vectors of two models cannot be compared, and a name does not settle it: the same model is `nomic` on one machine and
`nomic-embed-text` on another. So `GET …/maps` gives the server's fingerprint and one probe, a fixed sentence with
the vector the server's model makes of it. `push` embeds that sentence with the local embedder **before** it builds, and
stops when the two vectors differ (cosine under 0.85). Two builds of one model are not equal: the Q4 and Q8 builds of
`nomic-embed-text-v1.5` give 0.93 to 0.96 for one sentence, while unlike sentences stay under 0.51. The file then
carries the server's fingerprint, and the server refuses a reference whose fingerprint is not its own. The probe guards
against a mistake, not against a lie: a tenant's own vectors may be wrong on purpose, and that spoils only searches in its
own map.

When the operator changes the server's model, the maps already there are found by their words only. With map embedding on, the
worker embeds them again. Without it the list shows `"rebuild": true` until they are pushed again.

### 7. Map embedding, an option

Off by default. While it is off, a `PUT` of a map without vectors is refused, and the answer says why. It needs
`-shards` and is turned on with `-map-embedding`; the server does not start with it when one of these is missing:

- `-map-vectors-repository`: a repository of the operator's, where the vectors are kept;
- a login for it that may read. One that may write is given to the worker only, which does not start without it;
- `-map-keys-dir`. **A tenant without a key gets no map embedded**, so vectors never lie in the shared repository
  unencrypted.

The work is done by `xray graph embed-worker`, a Deployment of its own with its own embedder, so that a large map takes
nothing from the searches. In the chart: `mapEmbedding.enabled`, `mapEmbedding.replicas`, `mapEmbedding.repository`.

1. A map without vectors is served at once and found by its words. The list shows `"embedding": true`.
2. The worker asks the replicas for work over the mesh, with a certificate of the mesh's authority that names it as a
   worker; the replicas take from it only the calls of this section. It has no rights in Kubernetes, since a right to
   change map cells would be one to change the notes. The primary of the tenant's shard hands out a map for ten minutes
   at a time, renewed while the worker reports progress. Tenants take turns, 256 texts each.
3. The worker pulls the map, embeds it, and pushes a **vectors file** to `<repository>/<tenant>`: the digest of the map, the
   fingerprint, and a vector for each text, named by the text's hash. It holds no text and is encrypted with the
   tenant's key.
4. It reports the digest. The primary pulls the file, checks it like any file from outside, and that it belongs to this map
   and to the server's model, and adds the digest to the cell, conditional on the version it read. A report for a map that
   was replaced or removed meanwhile changes nothing.
5. Every holder pulls that file once. For a new version of a map the worker takes the vectors of unchanged texts from the
   old file.
6. A worker that dies loses at most the map in hand; another one starts it again. Two workers on one map cost time and
   nothing else. When all are gone, searches go on and maps wait.
7. When a map is replaced or removed, the worker deletes its vectors file. A registry that does not allow this needs a
   clean-up rule of the operator's; a file removed too early is made again.

The worker can read every tenant's maps, as the server can. It answers no requests and has no port.

### 8. Adding, loading and withdrawing

1. The primary of the tenant's shard takes the `PUT`. It checks the source, pulls and reads the whole file, and only
   then writes the cell, conditional on the version it read. An error reaches the person who pushed, and a bad
   new version leaves the old one in place.
2. The other holders see the cell in the watch of their shard, and pull and check the file themselves. The digest
   makes it the same file. Two pulls a replica at a time, one a tenant.
3. `PUT` succeeds when the cell is written and the primary serves the map. It does not wait for the readers, as a note
   does: a pull may take a minute, and a map is not lost if one reader is late. A holder that has not loaded a map
   says so in the answer to a search that could have used it.
4. **The source is checked again after the pull, just before the map is served**, and whenever the tenant's record
   changes. A map whose source was withdrawn is dropped, also when the withdrawal came during the pull. A file that was
   pulled for a reference that has been replaced meanwhile is thrown away.
5. When a registry cannot be reached, a map already loaded stays. A replica that starts then is ready without it,
   says so in its answers, and tries again, at longer and longer intervals up to five minutes.
6. Deleting the tenant removes its references, its sources, the loaded maps and its vectors files. The map in the registry
   belongs to who pushed it and is not touched.
7. **The cell names the life of its tenant**, a random number made when the tenant is created, and a holder serves
   the map only to that life. The tenant's record and the cell are two objects: a `PUT` that was checking its file while the tenant was deleted
   can still write the cell afterwards, and a new tenant under the same key must not get that map.

### 9. What goes away

- In a cluster: the upload of map contents, its embedding by the server, and the maps stored in cells. **Breaking** for
  `-store cells` of 2.23.0 and 2.24.0. A standalone server is not affected.
- A map uploaded to a cluster with those versions is not served any more. The server logs its name at start and the list
  shows it as `"uploaded": true`; `DELETE` removes it, and a `PUT` of a reference under its name replaces it.
- `-tenant-maps`, `-tenant-map-mb` and `-tenant-map-nodes` keep their names and meaning. `-tenant-maps 0` is no longer
  needed with `-shards`.

## Phases

1. **The file.** The format with vectors, its reader and limits, encryption for a tenant, `push` to a registry. Built:
   `engine.EncodeMapArtifact`, `engine.DecodeMapArtifact`, `engine.MapModel`, `internal/mapregistry` (`TestMapArtifact_*`,
   `TestMapModel_*`, `TestPull_*`, `TestPushToARegistry_*`). No server reads such a file yet.
2. **The reference.** Sources, credentials, the pull, the cell, the routes. The uploads to a cluster are removed here.
   Built, for one replica: `internal/codegraph/tenantmaps`, `internal/mapregistry/source.go`, `cmd/xray/graph_maprefs.go`. A search
   that names a map which is not served says why.
3. **With shards.** The watch, the pull on each holder, withdrawal, and a search that names no map says which of the
   tenant's maps it could not look in.
4. **Map embedding.** The worker, the vectors file, the chart. Then a test on a cluster: a replica killed during a pull, a
   worker killed during a map, a registry away at a start, a source withdrawn during a pull, and the speed of searches
   while a large map is embedded, against the speed without.

Each is a pull request. No release has a part of it before phase 4 has passed.

## Consequences

- With map embedding off, who prepares a map needs an embedder with the server's model. llama.cpp or Ollama on a laptop is
  enough.
- With it on, the operator runs one more pod and one more repository, and keeps a key for each tenant.
- A standalone server needs neither a registry nor a worker.
- Every holder pulls, so a start costs one pull a map. There is no cache on disk.
- Memory, not etcd, now bounds the maps: a node costs its text and its vector on every holder.
- `docs/tla/TenantMaps.tla` models what `Shard.tla` leaves out: long pulls, late `PUT`s and worker reports, a source
  withdrawn meanwhile, a tenant deleted and created again. It asks for the rules 7.4, 8.4 and 8.7. An earlier draft of this
  record held that no model was needed; 8.7 came from the model.

## Alternatives

- **A replica that is idle embeds.** No extra pod, but it shares its processor with the searches, may get busy in the
  middle of a map, and would be a second way of embedding to test.
- **The vectors in cells.** Up to 24 MB of etcd a map.
- **The vectors in the worker's or a replica's memory.** Every restart would embed everything again.
- **The vectors in the tenant's own repository.** The server would need the right to write there.
- **A tenant writes the cell with `kubectl`.** It would need rights in the server's namespace, where the notes of all
  tenants are.
- **One allowed list for the whole server.** Tenants could then name each other's artifacts.
- **Signatures (cosign).** They say who built a file. The digest, the source and the tenant's key say what is needed
  here; a source may get a signer later.

## Tests

`TestFetch_*`, `TestForbiddenAddresses`, `TestWithin`, `TestParseReference_*` (addresses, logins, HTTPS, names),
`TestPut_*`, `TestKeys_*`, `TestWithdrawnSource_*`, `TestLife_*`, `TestSync_*`, `TestUploads_*` (what is served; no test there
lets the server embed a text), `TestMapRefs_*`, `TestSetMapSources_*` (over HTTP, one on a real API server).

To come: map embedding does not start without its repository and keys; a tenant without a key gets nothing embedded; a
worker's late report changes nothing; the worker's certificate opens no other call.
