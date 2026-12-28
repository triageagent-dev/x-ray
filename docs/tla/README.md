# TLA+ models

A model of a protocol, checked by TLC over every order of steps in a small setup. It checks the design and not
the Go code: the code needs its own tests. No build or CI step uses these files.

## NotesStore

Replicas of `xray graph serve-snapshots` keep a copy of the notes in memory and write to the same store
(`-store cells`; with one replica also `-store-path`). A replica can start before the map exists, and several
calls can write at once in one replica. The invariants: `UserWritesStand`, the store holds what users last wrote,
so no note is lost or comes back and no edit is undone; and `NothingForgotten`, a replica with nothing left to
write has written every change made on it.

| Constant | Rule |
|---|---|
| `OwnOnly` | A flush removes only notes this replica has read or written |
| `OneFlush` | One flush of a map at a time, and a change made meanwhile is left to the next one |
| `Reembed` | Notes with a vector of another embedding model are embedded again |
| `VecOnly` | Of a note whose text did not change on this replica, a flush writes only the vector |

| `OwnOnly` | `OneFlush` | `Reembed` | `VecOnly` | Result |
|---|---|---|---|---|
| false | false | false | false | violated, also with one replica |
| false | true | false | false | violated |
| true | false | false | false | violated |
| true | true | false | false | holds: the code |
| true | true | true | false | violated |
| true | true | true | true | holds |

Not modelled: a write that fails and is tried again, a removed map, expiry, and a replica that serves an outdated
copy. Until 2.20.2 the model took for granted that every replica had loaded the map and wrote it one flush at a
time; the code did neither, and lost notes. An assumption of a model has to be checked against the code.

## Shard

The protocol of [ADR-073](../adr/073-shards-primaries-and-read-replicas.md), before any code: one shard, its primary, its
readers and the leader, with replicas that crash, lose their lease, come back late, stall while their lease goes on, join, load
and leave, several writes at once, and writes that reach the store long after their sender is gone.

| Checked | Meaning |
|---|---|
| `SearchFindsConfirmed` | Every replica that answers a search has every confirmed change |
| `NothingUndone` | A write lands only on the state it was based on, so nothing confirmed is undone and nothing forgotten comes back |
| `OnePrimary` | Two replicas never act as primary at once |
| `Recovers`, `Answers` | When faults stop, a primary serves again and every write gets an answer (`ShardLive.cfg`) |

They hold with all rules on. With any one of them off TLC finds a violation (3 replicas, 3 writes, 2 faults):

| Rule off | Violated |
|---|---|
| `SelfStop`, `EvictFirst` | `OnePrimary` |
| `WaitReaders`, `AskFirst`, `FreshList`, `AskLeave`, `Owes` | `SearchFindsConfirmed` |
| `Tombstone` | `NothingUndone` |
| `EndStuck` | `Answers` (2 replicas, 1 write, 1 fault) |

`NoTakeover`, `NoLateWrite` and `NoTwoWrites` check the model itself: TLC must find them violated, which shows that a takeover, a
late write and two writes at once do occur in it.

| Checked to the end, all rules on | Replicas | Notes | Writes | Faults |
|---|---|---|---|---|
| The three invariants (`Shard.cfg`) | 2 | 1 | 3 | 2 |
| The three invariants | 2 | 2 | 2 | 2 |
| The three invariants | 3 | 1 | 2 | 2 |
| `Recovers`, `Answers` (`ShardLive.cfg`) | 2 | 1 | 2 | 1 |
| `Recovers`, `Answers` | 3 | 1 | 1 | 1 |

In the code a replica the leader has chosen is first *joining*, and the primary makes it a reader when it counts it in. In the
model `AddReader` is that write of the primary, together with its `Learn`; the model also allows it at any other time.

Taken for granted: the leader sees a lease as expired only after its owner stopped trusting it, and a request does not
live longer than the mark of a forgotten note. Not modelled: a search marked as possibly out of date, passing a request on (see PassedOn),
the embedder, limits, and how shards are spread.

## PassedOn

A save that one replica passes on to the primary, after the code was written ([ADR-073](../adr/073-shards-primaries-and-read-replicas.md),
section 4): the connection breaks, the caller is told "maybe saved" and goes on, and the request arrives much later. On a
cluster such a save undid a newer one before the rule `Ask` existed.

| Checked | Meaning |
|---|---|
| `ConfirmedStands` | No save that is older than a confirmed one is in its place |

| Rule off | Result |
|---|---|
| `Ask`: before it writes, the primary asks the sender whether it still waits | violated |
| `AskAfterRead`: it asks after it has read the version its write is based on | violated |
| none | holds; checked to the end with 2 replicas and 3 saves (`PassedOn.cfg`), and with 3 and 4 |

`NoUnknownStored` and `NoConflict` check the model itself and must be found violated. Not modelled: how a replica becomes
primary (Shard), several notes, readers.

## TenantMaps

The maps of a tenant from a registry ([ADR-074](../adr/074-tenant-maps-from-a-registry.md)), before any code of the server: one map
name, the tenant's record and the map's cell as two objects that each replica sees in its own time, pulls and embeddings
that take long, and a tenant that is deleted and created again under its key.

| Checked | Meaning |
|---|---|
| `OnlyAllowed` | A replica serves only a map whose source is allowed, as far as it knows, and that was given to this tenant, not to an earlier one of its key |
| `NeverBack` | A replica never goes from a newer version of a map to an older one |
| `OwnVectors` | A cell never names vectors of another version of its map |

| Rule off | Violated |
|---|---|
| `Recheck`: after a pull the replica looks again at what it should serve | `OnlyAllowed`, `NeverBack` |
| `DropOnChange`: a change of the tenant's record drops a map it no longer allows | `OnlyAllowed` |
| `Life`: the cell names the life of its tenant, and replicas compare it | `OnlyAllowed` |
| `SameMap`: a worker's vectors are taken only for the map the cell still names | `OwnVectors` |

They hold with all rules on, checked to the end with 2 replicas, 2 references and 2 changes by admins (`TenantMaps.cfg`),
and with 1, 3 and 3. `NoLatePut`, `NoPullDuringWithdrawal` and `NoLateReport` check the model itself and must be found violated.
Taken for granted: a deleted tenant's cell goes at the same moment. Not modelled: how soon a replica learns of a
withdrawal, a registry that is away, several maps, the limits.

## Running

Run them with Java and `tla2tools.jar` from <https://github.com/tlaplus/tlaplus/releases>, a few seconds each:

```
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/NotesStore.cfg docs/tla/NotesStore.tla
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/Shard.cfg docs/tla/Shard.tla
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/ShardLive.cfg docs/tla/Shard.tla
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/PassedOn.cfg docs/tla/PassedOn.tla
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/TenantMaps.cfg docs/tla/TenantMaps.tla
```

Change the constants in a `.cfg` to check another variant or size.
