----------------------------- MODULE PassedOn -----------------------------
(* A save that one replica passes on to the primary of the note (ADR-073, section 4).
   The replica that was asked waits for the answer. When the connection breaks it
   tells its caller that the save may or may not be stored, and the caller goes on.
   The request may still be on its way, and may arrive at a primary much later, also
   after a newer save of the same note was confirmed. There may be two replicas that
   take themselves for the primary; the store takes a write only on the version it
   was based on. One note, one caller, saves numbered in the caller's order. *)
EXTENDS Naturals
CONSTANTS P, MaxOps,  \* replicas that act as primary, saves
          Ask,        \* before it writes, the primary asks the sender whether it still waits
          AskAfterRead \* and it asks after it has read the version its write is based on
VARIABLES
  cell,  \* [rv, op]: the stored version and the save it is from
  st,    \* save -> "new", "waits", "confirmed", "unknown" (the caller was told: maybe)
  wire,  \* saves on their way to a primary
  work,  \* primary -> [at, op, rv]: the save it has in hand; the note's lock lets it have one
  acked  \* the newest confirmed save
vars == <<cell, st, wire, work, acked>>
O == 1..MaxOps
Idle == [at |-> "idle", op |-> 0, rv |-> 0]
Init == /\ cell = [rv |-> 0, op |-> 0] /\ st = [o \in O |-> "new"] /\ wire = {}
        /\ work = [p \in P |-> Idle] /\ acked = 0

Send(o) == /\ st[o] = "new" /\ \A q \in 1..(o-1) : st[q] \in {"confirmed", "unknown"}
           /\ st' = [st EXCEPT ![o] = "waits"] /\ wire' = wire \cup {o}
           /\ UNCHANGED <<cell, work, acked>>
Break(o) == /\ st[o] = "waits" /\ st' = [st EXCEPT ![o] = "unknown"]
            /\ UNCHANGED <<cell, wire, work, acked>>
Arrive(p, o) == /\ o \in wire /\ work[p] = Idle /\ wire' = wire \ {o}
                /\ work' = [work EXCEPT ![p] = [at |-> IF AskAfterRead THEN "read" ELSE "ask", op |-> o, rv |-> 0]]
                /\ UNCHANGED <<cell, st, acked>>
Read(p) == /\ work[p].at = "read"
           /\ work' = [work EXCEPT ![p].rv = cell.rv, ![p].at = IF AskAfterRead THEN "ask" ELSE "write"]
           /\ UNCHANGED <<cell, st, wire, acked>>
\* The answer is given at one moment; the write lands at a later one.
Question(p) == /\ work[p].at = "ask"
               /\ work' = IF Ask /\ st[work[p].op] # "waits" THEN [work EXCEPT ![p] = Idle]
                          ELSE [work EXCEPT ![p].at = IF AskAfterRead THEN "write" ELSE "read"]
               /\ UNCHANGED <<cell, st, wire, acked>>
Write(p) == /\ work[p].at = "write"
            /\ IF cell.rv = work[p].rv
               THEN /\ cell' = [rv |-> cell.rv + 1, op |-> work[p].op]
                    /\ work' = [work EXCEPT ![p].at = "stored"]
               ELSE /\ work' = [work EXCEPT ![p].at = IF AskAfterRead THEN "read" ELSE "ask"] /\ UNCHANGED cell
            /\ UNCHANGED <<st, wire, acked>>
Answer(p) == /\ work[p].at = "stored" /\ work' = [work EXCEPT ![p] = Idle]
             /\ IF st[work[p].op] = "waits"
                THEN st' = [st EXCEPT ![work[p].op] = "confirmed"] /\ acked' = work[p].op
                ELSE UNCHANGED <<st, acked>>
             /\ UNCHANGED <<cell, wire>>
Lose(p) == /\ work[p] # Idle /\ work' = [work EXCEPT ![p] = Idle] /\ UNCHANGED <<cell, st, wire, acked>>

Next == \/ \E o \in O : Send(o) \/ Break(o) \/ \E p \in P : Arrive(p, o)
        \/ \E p \in P : Read(p) \/ Question(p) \/ Write(p) \/ Answer(p) \/ Lose(p)
Spec == Init /\ [][Next]_vars

\* No save that is older than a confirmed one is in its place.
ConfirmedStands == cell.op >= acked
\* Checks of the model itself: both must be found violated.
NoUnknownStored == ~(cell.op # 0 /\ st[cell.op] = "unknown")
NoConflict == \A p, q \in P : ~(p # q /\ work[p].at = "write" /\ work[q].at = "write")
=============================================================================
