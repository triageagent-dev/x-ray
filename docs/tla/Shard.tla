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
          Tombstone,   \* a forgotten note leaves a mark, so its name is not free at once
          EndStuck,    \* a replica that renews its lease but does not follow or answer loses it
          Owes         \* a reader that let writes go on while it loaded has them before it answers
VARIABLES
  cell,   \* note -> [rv, seq, live]: the stored version (0: no object); seq counts changes, for the proof only
  map,    \* [prim, rd]: the shard's primary and readers
  ended,  \* replicas whose lease the leader has ended in the store
  gone,   \* of those, the ones it has waited out: their shards may be given away
  stuck,  \* replicas that only renew their lease and answer searches from what they have
  up, valid, \* per replica: its process runs; by its own clock its lease holds
  view,   \* the shard map as it last saw it
  mode,   \* "off", "joining", "counted" (the primary knows it), "loaded", "serving"
  cache,  \* the notes in its memory
  owe,    \* the changes it let the primary confirm without having them
  pend,   \* the writes it is working on, one at a time for a note
  wire,   \* writes on their way to the store
  acked,  \* note -> seq of the newest confirmed change
  undone, \* a write landed on a state it was not based on
  ops, faults
vars == <<cell, map, ended, gone, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>
NoOne == "none"
Absent == [rv |-> 0, seq |-> 0, live |-> FALSE]
NoWrite == [on |-> "no", seq |-> 0]
NoWrites == [n \in N |-> NoWrite]
Sym == Permutations(R) \cup Permutations(N) \* for a safety check only: SYMMETRY Sym
Max(a, b) == IF a > b THEN a ELSE b

Init == /\ cell = [n \in N |-> Absent] /\ acked = [n \in N |-> 0]
        /\ \E p \in R : map = [prim |-> p, rd |-> {}]
        /\ ended = {} /\ gone = {} /\ stuck = {} /\ up = [r \in R |-> TRUE] /\ valid = up
        /\ view = [r \in R |-> [prim |-> NoOne, rd |-> {}]]
        /\ mode = [r \in R |-> "off"] /\ cache = [r \in R |-> cell]
        /\ owe = [r \in R |-> [n \in N |-> 0]] /\ pend = [r \in R |-> NoWrites] /\ wire = {} /\ undone = FALSE /\ ops = 0 /\ faults = 0

Trusts(r) == up[r] /\ (SelfStop => valid[r])
Primary(r) == Trusts(r) /\ view[r].prim = r /\ mode[r] # "off"
Serves(r) == Trusts(r) /\ mode[r] = "serving"

----------------------------------------------------------------------------
(* Faults *)
Crash(r) == /\ up[r] /\ faults < MaxFaults /\ faults' = faults + 1
            /\ up' = [up EXCEPT ![r] = FALSE] /\ valid' = [valid EXCEPT ![r] = FALSE]
            /\ mode' = [mode EXCEPT ![r] = "off"] /\ pend' = [pend EXCEPT ![r] = NoWrites]
            /\ UNCHANGED <<cell, map, ended, gone, stuck, view, cache, owe, wire, acked, undone, ops>>
\* The lease was not renewed in time: a pause, or no way to the API server.
Lapse(r) == /\ up[r] /\ valid[r] /\ faults < MaxFaults /\ faults' = faults + 1
            /\ valid' = [valid EXCEPT ![r] = FALSE]
            /\ UNCHANGED <<cell, map, ended, gone, stuck, up, view, mode, cache, owe, pend, wire, acked, undone, ops>>
\* No renewal can succeed any more, so its time runs out.
Expire(r) == /\ r \in ended /\ valid[r] /\ valid' = [valid EXCEPT ![r] = FALSE]
             /\ UNCHANGED <<cell, map, ended, gone, stuck, up, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>
\* Its watch or its way to the other replicas breaks for good, and its lease goes on.
Stick(r) == /\ up[r] /\ r \notin stuck /\ faults < MaxFaults /\ faults' = faults + 1 /\ stuck' = stuck \cup {r}
            /\ UNCHANGED <<cell, map, ended, gone, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops>>
\* A renewal lands after all. It is conditional, so it fails on a lease that was ended.
Renew(r) == /\ up[r] /\ ~valid[r] /\ r \notin ended
            /\ valid' = [valid EXCEPT ![r] = TRUE]
            /\ UNCHANGED <<cell, map, ended, gone, stuck, up, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>

----------------------------------------------------------------------------
(* The leader. Its writes are conditional on the map it read, so two leaders at once
   do no harm, and it keeps nothing in memory that the next one would need. *)
\* A lease is ended when it was not renewed, or when others report that its owner does not
\* answer them. Ending any other one does no harm either.
End(r) == /\ r \notin ended /\ ended' = ended \cup {r}
          /\ \/ ~valid[r] /\ faults' = faults
             \/ EndStuck /\ r \in stuck /\ faults' = faults
             \/ EndStuck /\ valid[r] /\ r \notin stuck /\ faults < MaxFaults /\ faults' = faults + 1
          /\ UNCHANGED <<cell, map, gone, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops>>
\* The time assumption: the leader has waited longer than the owner can go on trusting the lease.
Evict(r) == /\ ~valid[r] /\ r \notin gone /\ (EvictFirst => r \in ended) /\ gone' = gone \cup {r}
            /\ UNCHANGED <<cell, map, ended, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>
Assign == /\ (map.prim \in gone \cup {NoOne} \/ map.rd \cap gone # {})
          /\ LET rd == map.rd \ gone IN
             IF map.prim \notin gone \cup {NoOne} THEN map' = [map EXCEPT !.rd = rd]
             ELSE \E p \in (IF rd # {} THEN rd ELSE R \ gone) : map' = [prim |-> p, rd |-> rd \ {p}]
          /\ UNCHANGED <<cell, ended, gone, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>
AddReader(r) == /\ r \notin ended \cup gone \cup map.rd \cup {map.prim} /\ mode[r] = "off" /\ map' = [map EXCEPT !.rd = @ \cup {r}]
                /\ UNCHANGED <<cell, ended, gone, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>
Drop(r) == /\ ~AskLeave /\ r \in map.rd /\ faults < MaxFaults /\ faults' = faults + 1
           /\ map' = [map EXCEPT !.rd = @ \ {r}]
           /\ UNCHANGED <<cell, ended, gone, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops>>

----------------------------------------------------------------------------
(* A replica takes, serves and gives up the shard *)
Learn(r) == /\ up[r] /\ r \notin stuck /\ view[r] # map /\ view' = [view EXCEPT ![r] = map]
            /\ mode' = [mode EXCEPT ![r] = IF @ = "off" /\ r \in map.rd \cup {map.prim} THEN "joining" ELSE @]
            /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, cache, owe, pend, wire, acked, undone, ops, faults>>
CountedIn(r) == /\ mode[r] = "joining" /\ Trusts(r) /\ r \notin stuck
                /\ \/ view[r].prim = r \/ ~AskFirst
                   \/ \E p \in R : p # r /\ Primary(p) /\ p \notin stuck /\ r \in view[p].rd
                /\ mode' = [mode EXCEPT ![r] = "counted"]
                /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, cache, owe, pend, wire, acked, undone, ops, faults>>
Load(r) == /\ mode[r] = "counted" /\ r \notin stuck /\ mode' = [mode EXCEPT ![r] = "loaded"]
           /\ cache' = IF FreshList THEN [cache EXCEPT ![r] = cell] ELSE cache
           /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, owe, pend, wire, acked, undone, ops, faults>>
Open(r) == /\ mode[r] = "loaded" /\ r \notin stuck /\ (Owes => \A n \in N : cache[r][n].seq >= owe[r][n])
           /\ mode' = [mode EXCEPT ![r] = "serving"]
           /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, cache, owe, pend, wire, acked, undone, ops, faults>>
\* The watch brings a change, at any delay.
Watch(r, n) == /\ up[r] /\ r \notin stuck /\ mode[r] # "off" /\ cache[r][n] # cell[n]
               /\ cache' = [cache EXCEPT ![r][n] = cell[n]]
               /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, mode, owe, pend, wire, acked, undone, ops, faults>>
\* A planned move: it stops answering first, and takes itself out of the map after that.
Stop(r) == /\ mode[r] = "serving" /\ up[r] /\ r \notin stuck /\ faults < MaxFaults /\ faults' = faults + 1
           /\ (map.prim = r => map.rd # {}) /\ view[r] = map
           /\ mode' = [mode EXCEPT ![r] = "off"] /\ pend' = [pend EXCEPT ![r] = NoWrites]
           /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, cache, owe, wire, acked, undone, ops>>
\* A reader that cannot follow the store stops answering and starts again, still in the map.
Restart(r) == /\ mode[r] = "serving" /\ up[r] /\ r \notin stuck /\ view[r].prim # r /\ faults < MaxFaults
              /\ faults' = faults + 1 /\ mode' = [mode EXCEPT ![r] = "joining"]
              /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, cache, owe, pend, wire, acked, undone, ops>>
Leave(r) == /\ up[r] /\ r \notin stuck /\ mode[r] = "off" /\ r \notin gone
            /\ \/ r \in map.rd /\ r \in view[r].rd /\ map' = [map EXCEPT !.rd = @ \ {r}]
               \/ map.prim = r /\ view[r].prim = r
                  /\ IF map.rd = {} THEN map' = [map EXCEPT !.prim = NoOne]
                     ELSE \E p \in map.rd : map' = [prim |-> p, rd |-> map.rd \ {p}]
            /\ view' = [view EXCEPT ![r] = map']
            /\ UNCHANGED <<cell, ended, gone, stuck, up, valid, mode, cache, owe, pend, wire, acked, undone, ops, faults>>

----------------------------------------------------------------------------
(* Writes: remember (live) and forget *)
Send(r, n, live) == /\ Primary(r) /\ Serves(r) /\ r \notin stuck /\ pend[r][n].on = "no" /\ ops < MaxOps /\ ops' = ops + 1
    /\ (~live => cache[r][n].live)
    /\ wire' = wire \cup {[k |-> ops, by |-> r, n |-> n, base |-> cache[r][n], live |-> live]}
    /\ pend' = [pend EXCEPT ![r][n] = [on |-> "sent", seq |-> 0]]
    /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, mode, cache, owe, acked, undone, faults>>
\* A write that finds another version than its base changes nothing. The primary reads the
\* note again and tries once more, which is a new Send.
Land(q) == /\ q \in wire /\ wire' = wire \ {q}
    /\ LET c == cell[q.n]  ok == c.rv = q.base.rv  mine == pend[q.by][q.n].on = "sent"  s == c.seq + 1 IN
       /\ cell' = IF ok THEN [cell EXCEPT ![q.n] = [rv |-> IF q.live \/ Tombstone THEN s ELSE 0, seq |-> s, live |-> q.live]] ELSE cell
       /\ undone' = (undone \/ (ok /\ c.seq # q.base.seq))
       /\ pend' = IF ~mine THEN pend
                  ELSE [pend EXCEPT ![q.by][q.n] = IF ok THEN [on |-> "stored", seq |-> s] ELSE NoWrite]
    /\ UNCHANGED <<map, ended, gone, stuck, up, valid, view, mode, cache, owe, acked, ops, faults>>
\* A reader answers that it has the change, or that it does not answer searches yet or any more.
Quiet(h) == up[h] /\ h \notin stuck /\ mode[h] # "serving"
Has(h, n, s) == h \in gone \/ (up[h] /\ h \notin stuck /\ cache[h][n].seq >= s) \/ Quiet(h)
Confirm(r, n) == LET w == pend[r][n]  rd == view[r].rd \ {r} IN
    /\ w.on = "stored" /\ Primary(r) /\ r \notin stuck /\ cache[r][n].seq >= w.seq
    /\ (WaitReaders => \A h \in rd : Has(h, n, w.seq))
    /\ owe' = [h \in R |-> IF h \in rd /\ Quiet(h) THEN [owe[h] EXCEPT ![n] = Max(@, w.seq)] ELSE owe[h]]
    /\ acked' = [acked EXCEPT ![n] = Max(@, w.seq)] /\ pend' = [pend EXCEPT ![r][n] = NoWrite]
    /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, mode, cache, wire, undone, ops, faults>>
\* The caller is told that the note may or may not be saved.
GiveUp(r) == /\ pend[r] # NoWrites /\ ~Primary(r) /\ pend' = [pend EXCEPT ![r] = NoWrites]
             /\ UNCHANGED <<cell, map, ended, gone, stuck, up, valid, view, mode, cache, owe, wire, acked, undone, ops, faults>>
\* A mark is removed after longer than any request can stay on its way.
Sweep(n) == /\ cell[n].rv # 0 /\ ~cell[n].live /\ (\A q \in wire : q.n # n)
            /\ cell' = [cell EXCEPT ![n].rv = 0]
            /\ UNCHANGED <<map, ended, gone, stuck, up, valid, view, mode, cache, owe, pend, wire, acked, undone, ops, faults>>

Steps(r) == Renew(r) \/ Expire(r) \/ End(r) \/ Evict(r) \/ Learn(r) \/ CountedIn(r) \/ Load(r) \/ Open(r)
            \/ Leave(r) \/ GiveUp(r) \/ \E n \in N : Watch(r, n) \/ Confirm(r, n)
Next == \/ \E r \in R : Steps(r) \/ Crash(r) \/ Lapse(r) \/ Stick(r) \/ Stop(r) \/ Restart(r) \/ AddReader(r) \/ Drop(r)
                        \/ \E n \in N, live \in BOOLEAN : Send(r, n, live)
        \/ Assign \/ \E q \in wire : Land(q) \/ \E n \in N : Sweep(n)
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Assign) /\ WF_vars(\E q \in wire : Land(q))
                 /\ \A r \in R : /\ WF_vars(Renew(r)) /\ WF_vars(Expire(r)) /\ WF_vars((~up[r] \/ r \in stuck) /\ End(r))
                                 /\ WF_vars(r \in ended /\ Evict(r)) /\ WF_vars(Learn(r)) /\ WF_vars(CountedIn(r))
                                 /\ WF_vars(Load(r)) /\ WF_vars(Open(r)) /\ WF_vars(Leave(r)) /\ WF_vars(GiveUp(r))
                                 /\ \A n \in N : WF_vars(Watch(r, n)) /\ WF_vars(Confirm(r, n))

----------------------------------------------------------------------------
(* A search on any replica that answers finds every confirmed change. *)
SearchFindsConfirmed == \A r \in R : Serves(r) => \A n \in N : cache[r][n].seq >= acked[n]
(* A write lands only on the state it was based on: nothing confirmed is undone, and
   nothing forgotten comes back. *)
NothingUndone == ~undone
OnePrimary == \A a, b \in R : Primary(a) /\ Primary(b) => a = b
(* When faults stop, the shard has a primary that serves, and every write gets an answer. *)
Recovers == <>[](\E r \in R : Primary(r) /\ Serves(r) /\ r \notin stuck /\ map.prim = r)
Answers == \A r \in R, n \in N : pend[r][n].on # "no" ~> pend[r][n].on = "no"
(* Checks of the model itself: TLC must find each of these violated. *)
NoTakeover == ~(\E r \in gone : \E p \in R : Primary(p) /\ \E n \in N : acked[n] >= 2 /\ \E h \in map.rd : Serves(h))
NoTwoWrites == ~(\E r \in R : \A n \in N : pend[r][n].on = "stored")
NoLateWrite == ~(\E q \in wire : q.by \in gone)
=============================================================================
