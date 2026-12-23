# TLA+ models

A model of a protocol, checked by TLC over every order of steps in a small setup. It checks the design and not
the Go code: the code needs its own tests. No build or CI step uses these files.

## NotesStore

Replicas of `xray graph serve-snapshots -store cells` keep a copy of the notes in memory and write to the same
cells. The invariant `UserWritesStand`: the store holds what users last wrote, so no forgotten note comes back
and no edit is undone, also while a replica embeds its notes again for another embedding model.

| `Variant` | Rule | Two replicas |
|---|---|---|
| `no-reembed` | Notes are not embedded again (2.20.0) | holds |
| `unguarded` | A flush writes every note that changed in memory, new vectors included | violated |
| `guard-pass` | The background write-back changes only the vector, of a cell that still holds the same text | violated |
| `guard-every-flush` | The same in every flush, for each note the user's call did not change itself | holds |

Not modelled: a write that fails and is tried again, and a replica that serves an outdated copy.

Run it with Java and `tla2tools.jar` from <https://github.com/tlaplus/tlaplus/releases>, about a minute:

```
java -cp tla2tools.jar tlc2.TLC -metadir /tmp/tlc -config docs/tla/NotesStore.cfg docs/tla/NotesStore.tla
```

Change the constants in `NotesStore.cfg` to check another variant or size.
