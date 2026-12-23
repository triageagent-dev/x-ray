---------------------------- MODULE NotesStore ----------------------------
(* Replicas of `xray graph serve-snapshots` that keep one notes map in the same
   store (internal/codegraph/engine: Remember, Forget, flush, flushToStore; cellstore: Sync). A note is [t |-> text, f |-> 0 | 1]: f = 1
   when its vector was made by the current embedding model. A write of one cell
   is atomic: a Get and an Update with the resource version that was read. *)
EXTENDS Naturals, FiniteSets
CONSTANTS R, N, F, MaxOps, \* replicas, notes, flushes at once in a replica, user writes
          OwnOnly,    \* a flush removes only notes this replica has read or written
          OneFlush,   \* one flush of a map at a time, and a change made meanwhile needs the next
          Reembed,    \* notes with a vector of another model are embedded again
          VecOnly     \* a flush writes just the vector of a note whose text it did not change
None == [t |-> 99, f |-> 0]
VARIABLES store, truth, ops,         \* cells; what users last wrote; user writes so far
          up, seen,                  \* per replica: runs, has read or written the stored map
          mem, kn, own, dirty,       \* its copy, what it last saw stored, changes not written
          emb, fl                    \* texts being embedded; the flushes under way
vars == <<store, truth, ops, up, seen, mem, kn, own, dirty, emb, fl>>
Nothing == [n \in N |-> None]
NoEmb == [on |-> FALSE, txt |-> Nothing]
NoFl == [on |-> "no", snap |-> Nothing, k |-> Nothing, todo |-> {}]
Init == /\ store \in {Nothing, [n \in N |-> [t |-> 0, f |-> 0]]}
        /\ truth = [n \in N |-> store[n].t] /\ ops = 0
        /\ up = [r \in R |-> FALSE] /\ seen = up
        /\ mem = [r \in R |-> Nothing] /\ kn = mem /\ own = [r \in R |-> {}] /\ dirty = up
        /\ emb = [r \in R |-> NoEmb] /\ fl = [r \in R |-> [i \in F |-> NoFl]]
Start(r) == /\ ~up[r] /\ up' = [up EXCEPT ![r] = TRUE]
            /\ seen' = [seen EXCEPT ![r] = store # Nothing]
            /\ mem' = [mem EXCEPT ![r] = store] /\ kn' = [kn EXCEPT ![r] = store]
            /\ UNCHANGED <<store, truth, ops, own, dirty, emb, fl>>
Put(r, n, c) == /\ up[r] /\ ops < MaxOps /\ ops' = ops + 1
    /\ mem' = [mem EXCEPT ![r][n] = c] /\ own' = [own EXCEPT ![r] = @ \cup {n}]
    /\ dirty' = [dirty EXCEPT ![r] = TRUE] /\ UNCHANGED <<store, truth, up, seen, kn, emb, fl>>
Remember(r, n) == Put(r, n, [t |-> ops + 1, f |-> 1])
Forget(r, n) == mem[r][n] # None /\ Put(r, n, None)
EmbedRead(r) == /\ Reembed /\ up[r] /\ ~emb[r].on /\ \E n \in N : mem[r][n] # None /\ mem[r][n].f = 0
                /\ emb' = [emb EXCEPT ![r] = [on |-> TRUE, txt |-> mem[r]]]
                /\ UNCHANGED <<store, truth, ops, up, seen, mem, kn, own, dirty, fl>>
EmbedApply(r) == /\ emb[r].on /\ emb' = [emb EXCEPT ![r] = NoEmb] /\ dirty' = [dirty EXCEPT ![r] = TRUE]
                 /\ mem' = [mem EXCEPT ![r] = [n \in N |->
                       IF @[n] # None /\ @[n].t = emb[r].txt[n].t THEN [@[n] EXCEPT !.f = 1] ELSE @[n]]]
                 /\ UNCHANGED <<store, truth, ops, up, seen, kn, own, fl>>
\* NotesState: the copy a flush writes
FlushCopy(r, i) == /\ dirty[r] /\ fl[r][i].on = "no" /\ (OneFlush => \A j \in F : fl[r][j].on = "no")
                   /\ fl' = [fl EXCEPT ![r][i] = [NoFl EXCEPT !.on = "copied", !.snap = mem[r]]]
                   /\ dirty' = IF OneFlush THEN [dirty EXCEPT ![r] = FALSE] ELSE dirty
                   /\ UNCHANGED <<store, truth, ops, up, seen, mem, kn, own, emb>>
\* Sync begins: the copy is compared with what the replica last saw stored
FlushDiff(r, i) == /\ fl[r][i].on = "copied"
    /\ LET k == IF seen[r] THEN kn[r] ELSE IF OwnOnly THEN Nothing ELSE store IN
       /\ fl' = [fl EXCEPT ![r][i].on = "writes", ![r][i].k = k, ![r][i].todo = {n \in N : fl[r][i].snap[n] # k[n]}]
       /\ kn' = [kn EXCEPT ![r] = k]
    /\ seen' = [seen EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<store, truth, ops, up, mem, own, dirty, emb>>
FlushCell(r, i, n) == /\ fl[r][i].on = "writes" /\ n \in fl[r][i].todo
    /\ LET c == fl[r][i].snap[n]  same == c.t = fl[r][i].k[n].t IN
       /\ store' = IF VecOnly /\ same /\ store[n].t # c.t THEN store ELSE [store EXCEPT ![n] = c]
       /\ truth' = IF n \in own[r] /\ ~same THEN [truth EXCEPT ![n] = c.t] ELSE truth
       /\ own' = IF ~same /\ c.t = mem[r][n].t THEN [own EXCEPT ![r] = @ \ {n}] ELSE own
    /\ fl' = [fl EXCEPT ![r][i].todo = @ \ {n}]
    /\ UNCHANGED <<ops, up, seen, mem, kn, dirty, emb>>
FlushEnd(r, i) == /\ fl[r][i].on = "writes" /\ fl[r][i].todo = {}
                  /\ kn' = [kn EXCEPT ![r] = fl[r][i].snap] /\ fl' = [fl EXCEPT ![r][i] = NoFl]
                  /\ dirty' = IF OneFlush THEN dirty ELSE [dirty EXCEPT ![r] = FALSE]
                  /\ UNCHANGED <<store, truth, ops, up, seen, mem, own, emb>>
Next == \E r \in R : \/ Start(r) \/ EmbedRead(r) \/ EmbedApply(r)
                     \/ \E n \in N : Remember(r, n) \/ Forget(r, n)
                     \/ \E i \in F : FlushCopy(r, i) \/ FlushDiff(r, i) \/ FlushEnd(r, i) \/ \E n \in N : FlushCell(r, i, n)
Spec == Init /\ [][Next]_vars
(* The store holds what users last wrote: no note is lost or comes back, no edit
   is undone. *)
UserWritesStand == \A n \in N : store[n].t = truth[n]
(* A replica with nothing left to write has written every change made on it. *)
NothingForgotten == \A r \in R : ~dirty[r] /\ (\A i \in F : fl[r][i].on = "no")
                                => \A n \in own[r] : mem[r][n].t = kn[r][n].t
(* A check of the model itself: TLC must find this one violated. *)
NeverReembedded == \A n \in N : ~(store[n].f = 1 /\ store[n].t = 0)
=============================================================================
