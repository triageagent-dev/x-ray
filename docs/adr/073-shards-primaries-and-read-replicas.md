# ADR-073: Shards, Primaries and Read Replicas

**Status:** Proposed. Nothing is built. The protocol is modelled in `docs/tla/Shard.tla`.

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

### 3. The path of a request

Any replica takes any request: it checks the token, finds the shard and answers, or passes the request to a replica that
holds it, over the mesh's mutual TLS. A search goes to the least busy holder, a write to the primary. The caller's token
goes with it and is checked again there. A replica that does not hold the shard refuses, and the first one reads
the map again.

### 4. Seven rules

Kubernetes cannot write a lease and a note in one transaction. A paused replica can wake up and finish a write
after another took its place, so "one primary holds the lease" is not enough. The model needs each of these: without any
one of them TLC finds a history that breaks a guarantee.

| Rule | Without it |
|---|---|
| A replica trusts its lease for 10 s after the last renewal was sent; the leader waits 15 s | two primaries |
| The leader ends the lease in the store first, by a conditional write, and gives the shard away after that | a late renewal revives the old primary: two primaries |
| A write is confirmed when every reader of the shard has it | a search misses a saved note |
| A new reader answers only after the primary counts it in | a search misses a note saved while it was joining |
| It then lists the shard from etcd, not from the API server's cache | a search misses older notes |
| A live replica is asked to give a shard up; it stops first and then takes itself out of the map | a search on the dropped reader misses new notes |
| A forgotten note leaves a mark for 10 minutes, longer than any request can live | a delayed write brings a forgotten note back |

Every write of a note is also conditional on the version it was based on. A replica that lost its lease comes
back under a new name, so nothing granted to its former life applies to it.

### 5. What a caller sees

| Event | Searches | Writes |
|---|---|---|
| A replica stops in order (update, scale down) | go on | wait for the hand-over |
| A reader dies | go on, on the other holders | its shards wait until its lease is ended, about 15 s |
| A primary dies | go on, on the readers | its shards wait about 15 s, until a reader has taken over |
| The leader dies | go on | go on; no shard moves until there is a new one, about 15 s |
| Every holder of a shard dies at once | wait until another replica has loaded it | the same; nothing confirmed is lost |
| The API server is away | go on, marked as possibly out of date after 10 s | refused |

A write whose primary died before it answered is reported as "may be saved". Sent again, it is the same note and not a
second one.

### 6. One tenant and the others

Limits are counted per tenant where the tenant lives: searches at once, writes a minute, notes, bytes. In the
embedder a search goes before a write, and a write before background work; tenants take turns. Each replica
has its own embedder, so its load is split as the shards are. Private data is in the memory of the holders only.

### 7. Maps

The server embeds no map. A person builds one locally, vectors included, and pushes it to an OCI registry; a cell
names it by digest. This replaces the uploads of ADR-072. Which registries a tenant may name, and with which key, has
its own record. Here it only matters that a tenant's maps load where its shard lives.

## Phases

1. **Hold a part.** Shard label on the cells, watch per shard, the mark of a forgotten note, the shard map, the leases.
2. **Share the work.** Primaries, readers, routing, confirmation. The chart allows more than one replica.
3. **What is still per pod.** UI sign-in, the live feed, the race for the first admin token, the limits of section 6.
4. **Prove it.** On a cluster: 3 replicas under load, killed and cut off at random, every confirmed note searched
   for on every holder; search speed with 1, 2 and 3 replicas.

No release has a part of this before phase 4 has passed.

## Consequences

- With one replica there are no readers to wait for, and it works as today. SQLite is one process and does not change.
- A tenant must fit in one replica. Splitting a tenant is not planned; a busy one gets more readers.
- A write waits for the watch of the readers. That is expected to be tens of milliseconds, and is measured in phase 2.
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
