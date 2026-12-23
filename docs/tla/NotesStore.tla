---------------------------- MODULE NotesStore ----------------------------
(* Replicas of `xray graph serve-snapshots -store cells` that share the note
   cells (internal/codegraph/cellstore, engine/notesregistry.go).
   A cell is [t |-> text, f |-> 0 | 1]: f = 1 when the vector was made by the
   current embedding model. A write of one cell is atomic: a Get and an Update
   with the resource version that was read. *)
EXTENDS Naturals, FiniteSets
CONSTANTS R, N, MaxOps, \* replicas, notes, how many writes users make
          Variant       \* which rule the replicas follow, see README.md
None == [t |-> 99, f |-> 0]
VARIABLES store, truth, ops,      \* cells; what users last wrote; user writes so far
          up, mem, known,         \* per replica: loaded, its copy, what it last saw stored
          touched, dirty,         \* notes a user changed here; anything to flush
          emb,                    \* texts being embedded by the background pass
          fl                      \* flush under way: snap, todo, user notes, background?
vars == <<store, truth, ops, up, mem, known, touched, dirty, emb, fl>>
NoEmb == [on |-> FALSE, txt |-> [n \in N |-> None]]
NoFl  == [on |-> FALSE, snap |-> [n \in N |-> None], todo |-> {}, user |-> {}, bg |-> FALSE]
Init == /\ store = [n \in N |-> [t |-> 0, f |-> 0]] /\ truth = [n \in N |-> 0] /\ ops = 0
        /\ up = [r \in R |-> FALSE]
        /\ mem = [r \in R |-> [n \in N |-> None]] /\ known = mem
        /\ touched = [r \in R |-> {}] /\ dirty = [r \in R |-> "no"]
        /\ emb = [r \in R |-> NoEmb] /\ fl = [r \in R |-> NoFl]
Load(r) == /\ ~up[r] /\ up' = [up EXCEPT ![r] = TRUE]
           /\ mem' = [mem EXCEPT ![r] = store] /\ known' = [known EXCEPT ![r] = store]
           /\ UNCHANGED <<store, truth, ops, touched, dirty, emb, fl>>
UserPut(r, n, c) == /\ up[r] /\ ops < MaxOps /\ ops' = ops + 1
                    /\ mem' = [mem EXCEPT ![r][n] = c]
                    /\ touched' = [touched EXCEPT ![r] = @ \cup {n}]
                    /\ dirty' = [dirty EXCEPT ![r] = "user"]
                    /\ UNCHANGED <<store, truth, up, known, emb, fl>>
Remember(r, n) == UserPut(r, n, [t |-> ops + 1, f |-> 1])
Forget(r, n) == mem[r][n] # None /\ UserPut(r, n, None)
EmbedRead(r) == /\ Variant # "no-reembed" /\ up[r] /\ ~emb[r].on
                /\ \E n \in N : mem[r][n] # None /\ mem[r][n].f = 0
                /\ emb' = [emb EXCEPT ![r] = [on |-> TRUE, txt |-> mem[r]]]
                /\ UNCHANGED <<store, truth, ops, up, mem, known, touched, dirty, fl>>
EmbedApply(r) == /\ emb[r].on /\ emb' = [emb EXCEPT ![r] = NoEmb]
                 /\ mem' = [mem EXCEPT ![r] = [n \in N |->
                       IF @[n] # None /\ @[n].t = emb[r].txt[n].t THEN [@[n] EXCEPT !.f = 1] ELSE @[n]]]
                 /\ dirty' = [dirty EXCEPT ![r] = IF @ = "no" THEN "bg" ELSE @]
                 /\ UNCHANGED <<store, truth, ops, up, known, touched, fl>>
FlushStart(r) == /\ dirty[r] # "no" /\ ~fl[r].on
                 /\ fl' = [fl EXCEPT ![r] = [on |-> TRUE, snap |-> mem[r],
                       todo |-> {n \in N : mem[r][n] # known[r][n]},
                       user |-> touched[r], bg |-> dirty[r] = "bg"]]
                 /\ touched' = [touched EXCEPT ![r] = {}] /\ dirty' = [dirty EXCEPT ![r] = "no"]
                 /\ UNCHANGED <<store, truth, ops, up, mem, known, emb>>
Guarded(r, n) == \/ Variant = "guard-pass" /\ fl[r].bg
                 \/ Variant = "guard-every-flush" /\ n \notin fl[r].user
FlushCell(r, n) == /\ fl[r].on /\ n \in fl[r].todo
    /\ LET c == fl[r].snap[n] IN
       /\ store' = IF Guarded(r, n) /\ (store[n] = None \/ store[n].t # c.t)
                   THEN store ELSE [store EXCEPT ![n] = c]
       /\ truth' = IF n \in fl[r].user THEN [truth EXCEPT ![n] = c.t] ELSE truth
    /\ fl' = [fl EXCEPT ![r].todo = @ \ {n}]
    /\ UNCHANGED <<ops, up, mem, known, touched, dirty, emb>>
FlushEnd(r) == /\ fl[r].on /\ fl[r].todo = {}
               /\ known' = [known EXCEPT ![r] = fl[r].snap] /\ fl' = [fl EXCEPT ![r] = NoFl]
               /\ UNCHANGED <<store, truth, ops, up, mem, touched, dirty, emb>>
Next == \E r \in R : \/ Load(r) \/ EmbedRead(r) \/ EmbedApply(r) \/ FlushStart(r) \/ FlushEnd(r)
                     \/ \E n \in N : Remember(r, n) \/ Forget(r, n) \/ FlushCell(r, n)
Spec == Init /\ [][Next]_vars
(* The store holds what users last wrote: no note comes back, no edit is undone. *)
UserWritesStand == \A n \in N : store[n].t = truth[n]
(* A check of the model itself: TLC must find this one violated, or no note is
   ever embedded again. *)
NeverReembedded == \A n \in N : ~(store[n].f = 1 /\ store[n].t = 0)
=============================================================================
