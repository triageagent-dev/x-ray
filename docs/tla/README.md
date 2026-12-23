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

Run it with Java and `tla2tools.jar` from <https://github.com/tlaplus/tlaplus/releases>, a few seconds:

```
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/NotesStore.cfg docs/tla/NotesStore.tla
```

Change the constants in `NotesStore.cfg` to check another variant or size.
