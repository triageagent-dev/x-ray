------------------------------ MODULE Shard ------------------------------
(* One shard of ADR-073: its primary, its readers and the leader. Shards share
   nothing but the leader, so one is enough. A replica here is one life of a pod:
   a replica that lost its lease comes back under a new name.

   The cluster store holds the notes (cell) and the shard map (map). A write of one
   object is atomic and conditional on the version that was read; two objects are
   never written together. A request that was sent can land at any later time, also
   after its sender died. *)
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS R, N, MaxOps, MaxFaults, \* replicas, notes, user writes, faults and moves
          SelfStop,    \* a replica whose lease ran out answers nothing
          EvictFirst,  \* the leader ends a lease in the store before it gives the shard away
          WaitReaders, \* a write is confirmed when every reader of the shard has it
          AskFirst,    \* a new reader answers only after the primary counts it in
          FreshList,   \* it then reads the shard from the store, not from a cache
          AskLeave,    \* a live replica is asked to give a shard up, never just dropped
          Tombstone    \* a forgotten note leaves a mark, so its name is not free at once
VARIABLES
  cell,   \* note -> [rv, seq, live]: the stored version (0: no object); seq counts changes, for the proof only
  map,    \* [prim, rd]: the shard's primary and readers
  gone,   \* replicas whose lease the leader has ended
  up, valid, \* per replica: its process runs; by its own clock its lease holds
  view,   \* the shard map as it last saw it
  mode,   \* "off", "joining", "counted" (the primary knows it), "serving"
  cache,  \* the notes in its memory
  pend,   \* the write it is working on
  wire,   \* writes on their way to the store
  acked,  \* note -> seq of the newest confirmed change
  undone, \* a write landed on a state it was not based on
  ops, faults
vars == <<cell, map, gone, up, valid, view, mode, cache, pend, wire, acked, undone, ops, faults>>
NoOne == "none"
Absent == [rv |-> 0, seq |-> 0, live |-> FALSE]
NoWrite == [on |-> "no", n |-> CHOOSE n \in N : TRUE, seq |-> 0]
Sym == Permutations(R) \* for a safety check only: SYMMETRY Sym
Max(a, b) == IF a > b THEN a ELSE b

Init == /\ cell = [n \in N |-> Absent] /\ acked = [n \in N |-> 0]
        /\ \E p \in R : map = [prim |-> p, rd |-> {}]
        /\ gone = {} /\ up = [r \in R |-> TRUE] /\ valid = up
        /\ view = [r \in R |-> [prim |-> NoOne, rd |-> {}]]
        /\ mode = [r \in R |-> "off"] /\ cache = [r \in R |-> cell]
        /\ pend = [r \in R |-> NoWrite] /\ wire = {} /\ undone = FALSE /\ ops = 0 /\ faults = 0

Trusts(r) == up[r] /\ (SelfStop => valid[r])
Primary(r) == Trusts(r) /\ view[r].prim = r /\ mode[r] # "off"
Serves(r) == Trusts(r) /\ mode[r] = "serving"

----------------------------------------------------------------------------
(* Faults *)
Crash(r) == /\ up[r] /\ faults < MaxFaults /\ faults' = faults + 1
            /\ up' = [up EXCEPT ![r] = FALSE] /\ valid' = [valid EXCEPT ![r] = FALSE]
            /\ mode' = [mode EXCEPT ![r] = "off"] /\ pend' = [pend EXCEPT ![r] = NoWrite]
            /\ UNCHANGED <<cell, map, gone, view, cache, wire, acked, undone, ops>>
\* The lease was not renewed in time: a pause, or no way to the API server.
Lapse(r) == /\ up[r] /\ valid[r] /\ faults < MaxFaults /\ faults' = faults + 1
            /\ valid' = [valid EXCEPT ![r] = FALSE]
            /\ UNCHANGED <<cell, map, gone, up, view, mode, cache, pend, wire, acked, undone, ops>>
\* A renewal lands after all. It is conditional, so it fails on a lease that was ended.
Renew(r) == /\ up[r] /\ ~valid[r] /\ (EvictFirst => r \notin gone)
            /\ valid' = [valid EXCEPT ![r] = TRUE]
            /\ UNCHANGED <<cell, map, gone, up, view, mode, cache, pend, wire, acked, undone, ops, faults>>

----------------------------------------------------------------------------
(* The leader. Its writes are conditional on the map it read, so two leaders at once
   do no harm, and it keeps nothing in memory that the next one would need. *)
\* The time assumption: a lease looks expired to the leader only after its owner stopped trusting it.
Evict(r) == /\ ~valid[r] /\ r \notin gone /\ gone' = gone \cup {r}
            /\ UNCHANGED <<cell, map, up, valid, view, mode, cache, pend, wire, acked, undone, ops, faults>>
Assign == /\ (map.prim \in gone \cup {NoOne} \/ map.rd \cap gone # {})
          /\ LET rd == map.rd \ gone IN
             IF map.prim \notin gone \cup {NoOne} THEN map' = [map EXCEPT !.rd = rd]
             ELSE \E p \in (IF rd # {} THEN rd ELSE R \ gone) : map' = [prim |-> p, rd |-> rd \ {p}]
          /\ UNCHANGED <<cell, gone, up, valid, view, mode, cache, pend, wire, acked, undone, ops, faults>>
AddReader(r) == /\ r \notin gone \cup map.rd \cup {map.prim} /\ mode[r] = "off" /\ map' = [map EXCEPT !.rd = @ \cup {r}]
                /\ UNCHANGED <<cell, gone, up, valid, view, mode, cache, pend, wire, acked, undone, ops, faults>>
Drop(r) == /\ ~AskLeave /\ r \in map.rd /\ faults < MaxFaults /\ faults' = faults + 1
           /\ map' = [map EXCEPT !.rd = @ \ {r}]
           /\ UNCHANGED <<cell, gone, up, valid, view, mode, cache, pend, wire, acked, undone, ops>>

----------------------------------------------------------------------------
(* A replica takes, serves and gives up the shard *)
Learn(r) == /\ up[r] /\ view[r] # map /\ view' = [view EXCEPT ![r] = map]
            /\ mode' = [mode EXCEPT ![r] = IF @ = "off" /\ r \in map.rd \cup {map.prim} THEN "joining" ELSE @]
            /\ UNCHANGED <<cell, map, gone, up, valid, cache, pend, wire, acked, undone, ops, faults>>
CountedIn(r) == /\ mode[r] = "joining" /\ Trusts(r)
                /\ \/ view[r].prim = r \/ ~AskFirst
                   \/ \E p \in R : p # r /\ Primary(p) /\ r \in view[p].rd
                /\ mode' = [mode EXCEPT ![r] = "counted"]
                /\ UNCHANGED <<cell, map, gone, up, valid, view, cache, pend, wire, acked, undone, ops, faults>>
CatchUp(r) == /\ mode[r] = "counted" /\ mode' = [mode EXCEPT ![r] = "serving"]
              /\ cache' = IF FreshList THEN [cache EXCEPT ![r] = cell] ELSE cache
              /\ UNCHANGED <<cell, map, gone, up, valid, view, pend, wire, acked, undone, ops, faults>>
\* The watch brings a change, at any delay.
Watch(r, n) == /\ up[r] /\ mode[r] # "off" /\ cache[r][n] # cell[n]
               /\ cache' = [cache EXCEPT ![r][n] = cell[n]]
               /\ UNCHANGED <<cell, map, gone, up, valid, view, mode, pend, wire, acked, undone, ops, faults>>
\* A planned move: it stops answering first, and takes itself out of the map after that.
Stop(r) == /\ mode[r] = "serving" /\ up[r] /\ faults < MaxFaults /\ faults' = faults + 1
           /\ (map.prim = r => map.rd # {}) /\ view[r] = map
           /\ mode' = [mode EXCEPT ![r] = "off"] /\ pend' = [pend EXCEPT ![r] = NoWrite]
           /\ UNCHANGED <<cell, map, gone, up, valid, view, cache, wire, acked, undone, ops>>
Leave(r) == /\ up[r] /\ mode[r] = "off" /\ r \notin gone
            /\ \/ r \in map.rd /\ r \in view[r].rd /\ map' = [map EXCEPT !.rd = @ \ {r}]
               \/ map.prim = r /\ view[r].prim = r
                  /\ IF map.rd = {} THEN map' = [map EXCEPT !.prim = NoOne]
                     ELSE \E p \in map.rd : map' = [prim |-> p, rd |-> map.rd \ {p}]
            /\ view' = [view EXCEPT ![r] = map']
            /\ UNCHANGED <<cell, gone, up, valid, mode, cache, pend, wire, acked, undone, ops, faults>>

----------------------------------------------------------------------------
(* Writes: remember (live) and forget *)
Send(r, n, live) == /\ Primary(r) /\ Serves(r) /\ pend[r].on = "no" /\ ops < MaxOps /\ ops' = ops + 1
    /\ (~live => cache[r][n].live)
    /\ wire' = wire \cup {[k |-> ops, by |-> r, n |-> n, base |-> cache[r][n], live |-> live]}
    /\ pend' = [pend EXCEPT ![r] = [on |-> "sent", n |-> n, seq |-> 0]]
    /\ UNCHANGED <<cell, map, gone, up, valid, view, mode, cache, acked, undone, faults>>
Land(q) == /\ q \in wire /\ wire' = wire \ {q}
    /\ LET c == cell[q.n]  ok == c.rv = q.base.rv  mine == pend[q.by].on = "sent"  s == c.seq + 1 IN
       /\ cell' = IF ok THEN [cell EXCEPT ![q.n] = [rv |-> IF q.live \/ Tombstone THEN s ELSE 0, seq |-> s, live |-> q.live]] ELSE cell
       /\ undone' = (undone \/ (ok /\ c.seq # q.base.seq))
       /\ pend' = IF ~mine THEN pend
                  ELSE [pend EXCEPT ![q.by] = IF ok THEN [on |-> "stored", n |-> q.n, seq |-> s] ELSE NoWrite]
    /\ UNCHANGED <<map, gone, up, valid, view, mode, cache, acked, ops, faults>>
\* A reader has the change, or does not answer searches for this shard, or its lease was ended.
Has(h, n, s) == \/ h \in gone
                \/ up[h] /\ (cache[h][n].seq >= s \/ mode[h] \in {"off", "joining"})
Confirm(r) == LET w == pend[r] IN
    /\ w.on = "stored" /\ Primary(r) /\ cache[r][w.n].seq >= w.seq
    /\ (WaitReaders => \A h \in view[r].rd \ {r} : Has(h, w.n, w.seq))
    /\ acked' = [acked EXCEPT ![w.n] = Max(@, w.seq)] /\ pend' = [pend EXCEPT ![r] = NoWrite]
    /\ UNCHANGED <<cell, map, gone, up, valid, view, mode, cache, wire, undone, ops, faults>>
\* The caller is told that the note may or may not be saved.
GiveUp(r) == /\ pend[r].on # "no" /\ ~Primary(r) /\ pend' = [pend EXCEPT ![r] = NoWrite]
             /\ UNCHANGED <<cell, map, gone, up, valid, view, mode, cache, wire, acked, undone, ops, faults>>
\* A mark is removed after longer than any request can stay on its way.
Sweep(n) == /\ cell[n].rv # 0 /\ ~cell[n].live /\ (\A q \in wire : q.n # n)
            /\ cell' = [cell EXCEPT ![n].rv = 0]
            /\ UNCHANGED <<map, gone, up, valid, view, mode, cache, pend, wire, acked, undone, ops, faults>>

Steps(r) == Renew(r) \/ Evict(r) \/ Learn(r) \/ CountedIn(r) \/ CatchUp(r) \/ Leave(r) \/ Confirm(r) \/ GiveUp(r)
            \/ \E n \in N : Watch(r, n)
Next == \/ \E r \in R : Steps(r) \/ Crash(r) \/ Lapse(r) \/ Stop(r) \/ AddReader(r) \/ Drop(r)
                        \/ \E n \in N, live \in BOOLEAN : Send(r, n, live)
        \/ Assign \/ \E q \in wire : Land(q) \/ \E n \in N : Sweep(n)
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Assign) /\ WF_vars(\E q \in wire : Land(q))
                 /\ \A r \in R : /\ WF_vars(Renew(r)) /\ WF_vars(~up[r] /\ Evict(r)) /\ WF_vars(Learn(r))
                                 /\ WF_vars(CountedIn(r)) /\ WF_vars(CatchUp(r)) /\ WF_vars(Leave(r))
                                 /\ WF_vars(Confirm(r)) /\ WF_vars(GiveUp(r)) /\ \A n \in N : WF_vars(Watch(r, n))

----------------------------------------------------------------------------
(* A search on any replica that answers finds every confirmed change. *)
SearchFindsConfirmed == \A r \in R : Serves(r) => \A n \in N : cache[r][n].seq >= acked[n]
(* A write lands only on the state it was based on: nothing confirmed is undone, and
   nothing forgotten comes back. *)
NothingUndone == ~undone
OnePrimary == \A a, b \in R : Primary(a) /\ Primary(b) => a = b
(* When faults stop, the shard has a primary that serves, and every write gets an answer. *)
Recovers == <>[](\E r \in R : Primary(r) /\ Serves(r) /\ map.prim = r)
Answers == \A r \in R : pend[r].on # "no" ~> pend[r].on = "no"
(* Checks of the model itself: TLC must find each of these violated. *)
NoTakeover == ~(\E r \in gone : \E p \in R : Primary(p) /\ \E n \in N : acked[n] >= 2 /\ \E h \in map.rd : Serves(h))
NoLateWrite == ~(\E q \in wire : q.by \in gone)
=============================================================================
