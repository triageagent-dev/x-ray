---------------------------- MODULE TenantMaps ----------------------------
(* One map name of one tenant key, whose file lies in a registry (ADR-074). The
   tenant's record says whether the map's source is allowed. The record and the map's
   cell are two objects: never written together, and each replica learns of each in
   its own time. A pull takes long, and so does the embedding of a map by the worker.
   A tenant can be deleted, and another one created under its key. *)
EXTENDS Naturals
CONSTANTS R, MaxPuts, MaxAdmin, \* replicas, references given, changes by admins
          Recheck,   \* after a pull the replica looks again at what it should serve
          DropOnChange, \* a change of the tenant's record drops a map it no longer allows
          Life,      \* the cell names the life of the tenant it was given to, and replicas compare it
          SameMap    \* vectors go into the cell only if it still names the map they were made for
VARIABLES
  tn,     \* the tenant's record: [life, ok]
  cell,   \* [rv, ref, life, vec, at]; rv 0: there is none. at: when the reference was written
  clock,  \* the store's versions
  puts,   \* references being checked: [ref, life, rv]
  jobs,   \* maps the worker has in hand
  seenT, seenC, \* the record and the cell as each replica last saw them
  pulls,  \* replica -> files on their way
  srv,    \* replica -> the map it answers from
  back,   \* a replica went from a newer map to an older one
  nput, nadm
vars == <<tn, cell, clock, puts, jobs, seenT, seenC, pulls, srv, back, nput, nadm>>
NoCell == [rv |-> 0, ref |-> 0, life |-> 0, vec |-> 0, at |-> 0]
None == [ref |-> 0, life |-> 0, at |-> 0]
Init == /\ tn = [life |-> 1, ok |-> TRUE] /\ cell = NoCell /\ clock = 0 /\ puts = {} /\ jobs = {}
        /\ seenT = [r \in R |-> tn] /\ seenC = [r \in R |-> cell] /\ pulls = [r \in R |-> {}]
        /\ srv = [r \in R |-> None] /\ back = FALSE /\ nput = 0 /\ nadm = 0

(* The admin *)
Toggle == /\ nadm < MaxAdmin /\ nadm' = nadm + 1 /\ tn' = [tn EXCEPT !.ok = ~tn.ok]
          /\ UNCHANGED <<cell, clock, puts, jobs, seenT, seenC, pulls, srv, back, nput>>
\* The best case for the store: the cell goes at the same moment.
Recreate == /\ nadm < MaxAdmin /\ nadm' = nadm + 1 /\ tn' = [life |-> tn.life + 1, ok |-> FALSE] /\ cell' = NoCell
            /\ UNCHANGED <<clock, puts, jobs, seenT, seenC, pulls, srv, back, nput>>
(* A reference is given: read the cell, pull and check the file, write the cell. *)
Put(r) == /\ nput < MaxPuts /\ seenT[r].ok /\ nput' = nput + 1
          /\ puts' = puts \cup {[ref |-> nput + 1, life |-> seenT[r].life, rv |-> cell.rv]}
          /\ UNCHANGED <<tn, cell, clock, jobs, seenT, seenC, pulls, srv, back, nadm>>
Land(p) == /\ p \in puts /\ puts' = puts \ {p}
           /\ IF cell.rv = p.rv
              THEN /\ clock' = clock + 1
                   /\ cell' = [rv |-> clock + 1, ref |-> p.ref, life |-> p.life, vec |-> 0, at |-> clock + 1]
              ELSE UNCHANGED <<cell, clock>>
           /\ UNCHANGED <<tn, jobs, seenT, seenC, pulls, srv, back, nput, nadm>>
(* The worker *)
Take == /\ cell.ref # 0 /\ cell.vec = 0 /\ cell.ref \notin jobs /\ jobs' = jobs \cup {cell.ref}
        /\ UNCHANGED <<tn, cell, clock, puts, seenT, seenC, pulls, srv, back, nput, nadm>>
Report(j) == /\ j \in jobs /\ jobs' = jobs \ {j}
             /\ IF cell.ref # 0 /\ (SameMap => cell.ref = j)
                THEN clock' = clock + 1 /\ cell' = [cell EXCEPT !.rv = clock + 1, !.vec = j]
                ELSE UNCHANGED <<cell, clock>>
             /\ UNCHANGED <<tn, puts, seenT, seenC, pulls, srv, back, nput, nadm>>
(* A replica that holds the tenant *)
Allowed(t, m) == t.ok /\ (Life => m.life = t.life)
Want(t, c) == IF c.ref # 0 /\ Allowed(t, c) THEN [ref |-> c.ref, life |-> c.life, at |-> c.at] ELSE None
LearnT(r) == /\ seenT[r] # tn /\ seenT' = [seenT EXCEPT ![r] = tn]
             /\ srv' = IF DropOnChange /\ ~Allowed(tn, srv[r]) THEN [srv EXCEPT ![r] = None] ELSE srv
             /\ UNCHANGED <<tn, cell, clock, puts, jobs, seenC, pulls, back, nput, nadm>>
LearnC(r) == /\ seenC[r] # cell /\ seenC' = [seenC EXCEPT ![r] = cell]
             /\ srv' = IF cell.ref = 0 THEN [srv EXCEPT ![r] = None] ELSE srv
             /\ UNCHANGED <<tn, cell, clock, puts, jobs, seenT, pulls, back, nput, nadm>>
Pull(r) == LET w == Want(seenT[r], seenC[r]) IN
           /\ w # None /\ w # srv[r] /\ w \notin pulls[r] /\ pulls' = [pulls EXCEPT ![r] = @ \cup {w}]
           /\ UNCHANGED <<tn, cell, clock, puts, jobs, seenT, seenC, srv, back, nput, nadm>>
Loaded(r, m) == /\ m \in pulls[r] /\ pulls' = [pulls EXCEPT ![r] = @ \ {m}]
                /\ IF Recheck => m = Want(seenT[r], seenC[r])
                   THEN srv' = [srv EXCEPT ![r] = m] /\ back' = (back \/ m.at < srv[r].at)
                   ELSE UNCHANGED <<srv, back>>
                /\ UNCHANGED <<tn, cell, clock, puts, jobs, seenT, seenC, nput, nadm>>

Next == \/ Toggle \/ Recreate \/ Take
        \/ \E p \in puts : Land(p)
        \/ \E j \in jobs : Report(j)
        \/ \E r \in R : Put(r) \/ LearnT(r) \/ LearnC(r) \/ Pull(r) \/ \E m \in pulls[r] : Loaded(r, m)
Spec == Init /\ [][Next]_vars

\* What a replica answers from is allowed by the record as it knows it, and was given
\* to this tenant, not to an earlier one of the same key.
OnlyAllowed == \A r \in R : srv[r] # None => seenT[r].ok /\ srv[r].life = seenT[r].life
NeverBack == ~back
OwnVectors == cell.vec \in {0, cell.ref}
\* Checks of the model itself: each must be found violated.
NoLatePut == ~(cell.ref # 0 /\ cell.life < tn.life)
NoPullDuringWithdrawal == \A r \in R : ~(pulls[r] # {} /\ ~seenT[r].ok)
NoLateReport == \A j \in jobs : cell.ref = j
=============================================================================
