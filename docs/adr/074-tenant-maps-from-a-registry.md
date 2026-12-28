# ADR-074: A Tenant's Maps Come From a Registry

**Status:** Proposed. Replaces the uploads of ADR-072 (decisions 2 to 5) and fills in section 8 of ADR-073.

## Context

Since ADR-072 a tenant uploads a map without vectors and the server embeds it. That puts the cost of every tenant's
documents on the server: one large map keeps the embedder busy for minutes, and the map with its vectors takes up to
24 MB of etcd. With `-shards` the uploads are off (`-tenant-maps 0`).

A map changes rarely and is built from files its owner has. The owner can compute the vectors once, on their own
machine, and a registry is made for storing and handing out such files. The server then needs only a reference.

A reference from a tenant is an address the server calls and a file it unpacks. So it must be settled which addresses
a tenant may name, with whose credentials the server calls them, and what it accepts from there.

## Decision

### 1. Built by the owner, stored in a registry, named by a cell

1. `xray graph push` parses the folder and embeds it **on the owner's machine**, and pushes the result to a registry
   with the owner's own registry login.
2. It then gives the server the reference, `registry/repository@sha256:…`. A tag is refused: it can move.
3. The server keeps the reference: one cell a map in a cluster, one row in SQLite. It holds the tenant, the name, the
   reference and nothing of the map. In a cluster it carries the shard label of its tenant.

The server never embeds a map. It embeds searches and notes only.

### 2. Who may do what

| | Admin | Tenant's agent | Anyone else |
|---|---|---|---|
| Set the repositories a tenant may name (its *map sources*) | yes | no | no |
| Add, replace or remove a map from one of these | yes | yes, its own tenant's | no |
| List a tenant's maps | yes | yes, its own tenant's | no |

A tenant starts with no source and can then add no map. The sources are part of the tenant's record and are changed
with the admin tool `tenant_set_map_sources`. The routes stay `GET`, `PUT` and `DELETE` on
`/mcp/t/<tenant>/maps[/<name>]`, behind the check of the tenant's MCP endpoint; the body of a `PUT` is now the
reference, at most 4 KB.

### 3. A map source

| Field | Meaning |
|---|---|
| `repository` | Host and path, e.g. `ghcr.io/acme/maps`. It allows that repository and those below it (`ghcr.io/acme/maps/docs`), not `ghcr.io/acme/maps-old`. Compared after parsing, never as text. A host alone is refused. |
| `credential` | Name of a docker config in the folder `-map-credentials-dir`, mounted from a Secret. Empty: the server calls without a login. |
| `encrypted` | `true`: a map that is not encrypted for this tenant is refused. |

- **The server never lends its own identity.** Its workload identity, its docker config and `-registry-pull-secret`
  are not used for a tenant's reference, also not after a refused call. Otherwise a tenant could read, through the
  server, what only the server may read. A source that should use the workload identity says so: `credential: workload`.
- A refused call answers the same whether the repository is missing or closed.
- Only HTTPS. Loopback and link-local addresses are refused when the connection is made, after the name is
  resolved, also for a redirect. A login is sent to the source's host and to the token service that host names, and
  not to a host it redirects to. Private addresses are allowed, since a registry may run in the cluster.

### 4. A key for each tenant

A map may be encrypted with age, as snapshots are (`xray graph keygen`). The server reads the tenant's private key from
`-map-keys-dir/<tenant>.key`, mounted from a Secret, and the list of maps shows the public one, so `push` encrypts
without being told a key.

A tenant's map is opened **with that tenant's key only**, never with another tenant's or with `-snapshot-key`. So a
tenant that names an artifact of another one, in a repository both may name, cannot open it. Where tenants share a
repository, `encrypted: true` is what separates them; the documentation says so.

The key protects the map in the registry. The server can read every map it serves.

### 5. What is in the artifact

An OCI artifact with exactly one layer of type `application/vnd.triageagent.xray.map.v2`: the line format of
ADR-072 (gzip over one JSON record a line), in age when encrypted, with two additions:

- the head names the embedding fingerprint: model, dimensions and input caps;
- a node carries its vector.

It is **not** a snapshot file. A snapshot is gob, which is not made for hostile input, and this file comes from outside.
The operator's own `graphRef` cells stay as they are (ADR-056): snapshot files, shared with every tenant.

The reader refuses, before it holds the data: more bytes than `-tenant-map-mb` (from the manifest, and again while
reading), an unpacked size over 16 times that, a line over 1 MiB, more than `-tenant-map-nodes` nodes or ten times
as many edges, a digest that does not match, a node of kind `Memory`, a vector of the wrong length or with a number
that is not finite. The map's label and the owner come from the reference's record, never from the file. It carries
no path of the owner's machine.

### 6. The model must be the server's

Vectors of two models cannot be compared, and a name does not settle it: the same model is `nomic` on one machine and
`nomic-embed-text` on another. So `GET …/maps` gives the server's fingerprint and one probe, a fixed sentence with
the vector the server's model makes of it. `push` embeds that sentence with the local embedder **before** it builds, and
stops when the two vectors differ (cosine under 0.98, a value to be measured in phase 1). The file then carries the server's
fingerprint, and the server refuses a reference whose fingerprint is not its own. The probe guards against a mistake, not
against a lie: a tenant's own vectors may be wrong on purpose, and that spoils only searches in its own map.

When the operator changes the server's model, the maps already there are found by their words only, and the list shows
`"rebuild": true` until their owner pushes them again. The server does not embed them.

### 7. Adding, loading and withdrawing

1. The primary of the tenant's shard takes the `PUT`. It checks the source, pulls and reads the whole file, and only
   then writes the cell, conditional on the version it read. An error reaches the person who pushed, and a bad
   new version leaves the old one in place.
2. The other holders see the cell in the watch of their shard, and pull and check the file themselves. The digest
   makes it the same file. Two pulls a replica at a time, one a tenant.
3. `PUT` succeeds when the cell is written and the primary serves the map. It does not wait for the readers, as a note
   does: a pull may take a minute, and a map is not lost if one reader is late. A holder that has not loaded a map
   says so in the answer to a search that could have used it.
4. **The source is checked again after the pull, just before the map is served**, and whenever the tenant's record
   changes. A map whose source was withdrawn is dropped, also when the withdrawal came during the pull.
5. When the registry cannot be reached, a map already loaded stays. A replica that starts then is ready without it,
   says so in its answers, and tries again, at longer and longer intervals up to five minutes.
6. Deleting the tenant removes its references, its sources and the loaded maps. The artifact in the registry is its
   owner's and is not touched.

### 8. What goes away

- The upload of map contents, its background embedding, and the stored maps in cells and in SQLite. **Breaking** for
  2.23.0 and 2.24.0.
- A map uploaded with those versions is not served any more. The server logs its name at start and the list shows it as
  `"uploaded": true`; `DELETE` removes it, and a `PUT` of a reference under its name replaces it.
- `-tenant-maps`, `-tenant-map-mb` and `-tenant-map-nodes` keep their names and meaning. `-tenant-maps 0` is no longer
  needed with `-shards`.

## Phases

1. **The file.** The format with vectors, its reader and limits, encryption for a tenant, `push` to a registry.
2. **The reference.** Sources, credentials, the pull, the record in both stores, the routes. The uploads are removed here.
3. **With shards.** The watch, the pull on each holder, withdrawal. Then a test on a cluster: a replica killed during a
   pull, the registry away at a start, a source withdrawn during a pull.

Each is a pull request. No release has a part of it before phase 3 has passed.

## Consequences

- A person who pushes a map needs an embedder with the server's model, and a registry. llama.cpp or Ollama
  on a laptop is enough.
- A single-user local server needs neither: its maps folder works as before, shared by the tenants of that server.
- Every holder pulls, so a start costs one pull a map. There is no cache on disk.
- Memory, not etcd, now bounds the maps: a node costs its text and its vector on every holder.
- No new TLA+ model: a map is one record with one writer, the shard's primary, and `Shard.tla` covers that. What is new is
  rule 7.4, which a test covers.

## Alternatives

- **Only an admin adds references.** Simpler to check, but then each new version of a tenant's documents needs an admin.
  The sources already bound what a tenant can do.
- **A tenant writes the cell with `kubectl`.** It would need rights in the server's namespace, where the notes of all
  tenants are.
- **One allowed list for the whole server.** Tenants could then name each other's artifacts.
- **Signatures (cosign).** They say who built a file. The digest, the source and the tenant's key say what is needed
  here; a source may get a signer later.
- **The server embeds when the model differs.** That is the cost this record removes.

## Tests to come

A reference outside the sources, with a look-alike name, a tag, or plain HTTP is refused; a redirect to a link-local
address is refused; the server's own identity is never sent; another tenant's key does not open a map; hostile files stay
within the limits; a source withdrawn during a pull leaves nothing served; a bad new version leaves the old one; the
embedder gets no text of a map.
