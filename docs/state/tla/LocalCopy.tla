----------------------------- MODULE LocalCopy -----------------------------
EXTENDS Naturals
CONSTANTS Windows, Changes, MaxTurns, MaxClears, Late

VARIABLES log, turn, disk, made, bad, at, cur, met, knows, owes, done, op, way,
          dropped, excused, clears
vars == <<log, turn, disk, made, bad, at, cur, met, knows, owes, done, op, way,
          dropped, excused, clears>>

\* log: the changes the service has. turn: how often access changed. A person may
\*   read at an even turn.
\* disk: what is on disk for one place. unsent: changes that wait to be sent. has:
\*   there is a copy. pieces: what it is made of, each with the turn at which a window
\*   was let in to get it.
\* made: how many changes were typed. bad: those the service refused for good.
\* at: a window is "off", has "read" the copy's number, or is "in" the document. cur:
\*   the number it read is still the copy's, since every drop changes it. met: the turn
\*   at which it was let in.
\* knows: what the service has, as far as the window heard. owes: the part of it that it
\*   still has to write. done: it wrote the document whole once.
\* op: the copy's one write on the way. way: an answered change that its outbox clears.
\*   Both may land after the window died.
\* dropped: the newest turn of a refusal that dropped the copy. excused: answered
\*   changes that were cleared while there was no copy, or dropped with one.
\* clears: how often a copy went to make room, or was started over.

Own == MaxTurns + 1
None == [do |-> "none", ids |-> {}, cur |-> FALSE, met |-> 0, from |-> {}]
IsOpen == turn % 2 = 0
Union(pieces) == UNION {p.ids : p \in pieces}
Copy == Union(disk.pieces)
Least(s) == CHOOSE x \in s : \A y \in s : x <= y
Max(a, b) == IF a > b THEN a ELSE b

\* What each side checks. The controls take one away.
IsCurrent(o) == o.cur
Settled(id) == IF disk.has THEN {[ids |-> {id}, met |-> Own]} ELSE {}
NumberBeforeAsking(w) == cur[w]
Given(w) == log
Answers(w, id) == IF done[w] /\ id \in disk.unsent THEN {} ELSE {id}

Init ==
  /\ log = {} /\ turn = 0 /\ made = 0 /\ bad = {} /\ dropped = 0 /\ excused = {}
  /\ clears = 0 /\ disk = [unsent |-> {}, has |-> FALSE, pieces |-> {}]
  /\ at = [w \in Windows |-> "off"] /\ cur = [w \in Windows |-> FALSE]
  /\ met = [w \in Windows |-> 0] /\ done = [w \in Windows |-> FALSE]
  /\ knows = [w \in Windows |-> {}] /\ owes = [w \in Windows |-> {}]
  /\ way = [w \in Windows |-> 0] /\ op = [w \in Windows |-> None]

Leave(w) ==
  /\ at' = [at EXCEPT ![w] = "off"] /\ done' = [done EXCEPT ![w] = FALSE]
  /\ knows' = [knows EXCEPT ![w] = {}] /\ owes' = [owes EXCEPT ![w] = {}]

\* Also with no connection: shows the copy and all that is unsent.
Read(w) ==
  /\ at[w] = "off" /\ at' = [at EXCEPT ![w] = "read"]
  /\ cur' = [cur EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<log, turn, disk, made, bad, met, knows, owes, done, op, way, dropped,
                 excused, clears>>

LetIn(w) ==
  /\ at[w] = "read" /\ IsOpen /\ at' = [at EXCEPT ![w] = "in"]
  /\ met' = [met EXCEPT ![w] = turn] /\ done' = [done EXCEPT ![w] = FALSE]
  /\ knows' = [knows EXCEPT ![w] = log] /\ owes' = [owes EXCEPT ![w] = Given(w)]
  /\ UNCHANGED <<log, turn, disk, made, bad, cur, op, way, dropped, excused, clears>>

Refused(w) ==
  /\ at[w] \in {"read", "in"} /\ ~IsOpen /\ op[w] = None
  /\ op' = [op EXCEPT ![w] = [None EXCEPT !.do = "drop", !.met = turn]]
  /\ Leave(w)
  /\ UNCHANGED <<log, turn, disk, made, bad, cur, met, way, dropped, excused, clears>>

\* The outbox's own model has the way of a change to the disk. Here it is one step.
Type(w) ==
  /\ at[w] # "off" /\ made < Changes /\ made' = made + 1
  /\ disk' = [disk EXCEPT !.unsent = @ \cup {made'}]
  /\ UNCHANGED <<log, turn, bad, at, cur, met, knows, owes, done, op, way, dropped,
                 excused, clears>>

Arrive(w) ==
  /\ at[w] = "in" /\ IsOpen
  /\ \E id \in disk.unsent \ log : log' = log \cup {id}
  /\ UNCHANGED <<turn, disk, made, bad, at, cur, met, knows, owes, done, op, way, dropped,
                 excused, clears>>

\* Refused for good, and the person has seen it.
Bad(w) ==
  /\ at[w] = "in" /\ \E id \in disk.unsent \ log :
       /\ disk' = [disk EXCEPT !.unsent = @ \ {id}] /\ bad' = bad \cup {id}
  /\ UNCHANGED <<log, turn, made, at, cur, met, knows, owes, done, op, way, dropped,
                 excused, clears>>

Answered(w) ==
  /\ at[w] = "in" /\ way[w] = 0
  /\ \E id \in disk.unsent \cap log :
       /\ way' = [way EXCEPT ![w] = id] /\ knows' = [knows EXCEPT ![w] = @ \cup {id}]
       /\ owes' = [owes EXCEPT ![w] = @ \cup Answers(w, id)]
  /\ UNCHANGED <<log, turn, disk, made, bad, at, cur, met, done, op, dropped, excused,
                 clears>>

\* One transaction: the change becomes a piece if there is a copy, and is deleted if not.
Clear(w) ==
  /\ way[w] # 0 /\ way' = [way EXCEPT ![w] = 0]
  /\ disk' = [disk EXCEPT !.unsent = @ \ {way[w]},
       !.pieces = IF way[w] \in disk.unsent THEN @ \cup Settled(way[w]) ELSE @]
  /\ excused' = IF disk.has THEN excused ELSE excused \cup {way[w]}
  /\ UNCHANGED <<log, turn, made, bad, at, cur, met, knows, owes, done, op, dropped,
                 clears>>

Hear(w) ==
  /\ at[w] = "in" /\ IsOpen /\ log \ knows[w] # {}
  /\ owes' = [owes EXCEPT ![w] = @ \cup (log \ knows[w])]
  /\ knows' = [knows EXCEPT ![w] = log]
  /\ UNCHANGED <<log, turn, disk, made, bad, at, cur, met, done, op, way, dropped,
                 excused, clears>>

\* The first write has the whole document and makes the copy, or, with "over", puts it in
\* place of one that is wrong.
Write(w) ==
  /\ at[w] = "in" /\ op[w] = None /\ (~done[w] \/ owes[w] # {})
  /\ \E do \in IF done[w] THEN {"add"}
               ELSE {"whole"} \cup (IF clears < MaxClears THEN {"over"} ELSE {}) :
       /\ op' = [op EXCEPT ![w] = [do |-> do, ids |-> owes[w], met |-> met[w],
                                   cur |-> NumberBeforeAsking(w), from |-> {}]]
       /\ clears' = IF do = "over" THEN clears + 1 ELSE clears
  /\ UNCHANGED <<log, turn, disk, made, bad, at, cur, met, knows, owes, done, way,
                 dropped, excused>>

Merge(w) ==
  /\ at[w] = "in" /\ op[w] = None /\ cur[w] /\ done[w]
  /\ \E p, q \in disk.pieces : p # q
  /\ op' = [op EXCEPT ![w] = [do |-> "merge", ids |-> Copy, cur |-> cur[w],
       met |-> Least({p.met : p \in disk.pieces}), from |-> disk.pieces]]
  /\ UNCHANGED <<log, turn, disk, made, bad, at, cur, met, knows, owes, done, way,
                 dropped, excused, clears>>

Others(w) == [v \in Windows |-> IF v = w THEN None ELSE [op[v] EXCEPT !.cur = FALSE]]
Lost(pieces) == excused \cup ((1..made) \ (disk.unsent \cup Union(pieces)))

\* Each is one transaction. A refused one sends the window back to ask again.
Land(w) ==
  /\ op[w] # None
  /\ LET o == op[w]
         piece == [ids |-> o.ids, met |-> o.met]
         stay == UNCHANGED <<at, knows, owes, done>>
         mine == [op EXCEPT ![w] = None]
         wrote == IF at[w] # "in" THEN stay ELSE
                    /\ owes' = [owes EXCEPT ![w] = @ \ o.ids]
                    /\ done' = [done EXCEPT ![w] = TRUE] /\ UNCHANGED <<at, knows>>
     IN CASE o.do = "drop" ->
               /\ disk' = [disk EXCEPT !.has = FALSE, !.pieces = {}]
               /\ cur' = [v \in Windows |-> FALSE] /\ op' = Others(w)
               /\ dropped' = Max(dropped, o.met) /\ excused' = Lost({}) /\ stay
          [] o.do # "drop" /\ ~IsCurrent(o) ->
               /\ op' = mine /\ UNCHANGED <<disk, cur, dropped, excused>>
               /\ IF at[w] = "in" THEN Leave(w) ELSE stay
          [] o.do = "merge" /\ IsCurrent(o) ->
               /\ disk' = [disk EXCEPT !.pieces = (@ \ o.from) \cup {piece}]
               /\ op' = mine /\ stay /\ UNCHANGED <<cur, dropped, excused>>
          [] o.do = "over" /\ IsCurrent(o) ->
               /\ disk' = [disk EXCEPT !.has = TRUE, !.pieces = {piece}]
               /\ cur' = [v \in Windows |-> v = w /\ at[w] = "in"] /\ op' = Others(w)
               /\ excused' = Lost({piece}) /\ wrote /\ UNCHANGED dropped
          [] o.do \in {"whole", "add"} /\ IsCurrent(o) ->
               /\ disk' = [disk EXCEPT !.has = TRUE, !.pieces = @ \cup {piece}]
               /\ op' = mine /\ wrote /\ UNCHANGED <<cur, dropped, excused>>
  /\ UNCHANGED <<log, turn, made, bad, met, way, clears>>

\* Another place needs the room.
Evict ==
  /\ clears < MaxClears /\ disk.has /\ clears' = clears + 1
  /\ disk' = [disk EXCEPT !.has = FALSE, !.pieces = {}] /\ excused' = Lost({})
  /\ cur' = [v \in Windows |-> FALSE]
  /\ op' = [v \in Windows |-> [op[v] EXCEPT !.cur = FALSE]]
  /\ UNCHANGED <<log, turn, made, bad, at, met, knows, owes, done, way, dropped>>

Die(w) ==
  /\ at[w] # "off" /\ Leave(w)
  /\ IF Late THEN UNCHANGED <<op, way>>
     ELSE op' = [op EXCEPT ![w] = None] /\ way' = [way EXCEPT ![w] = 0]
  /\ UNCHANGED <<log, turn, disk, made, bad, cur, met, dropped, excused, clears>>

Turn ==
  /\ turn < MaxTurns /\ turn' = turn + 1
  /\ UNCHANGED <<log, disk, made, bad, at, cur, met, knows, owes, done, op, way, dropped,
                 excused, clears>>

Next == Turn \/ Evict \/ \E w \in Windows :
  \/ Read(w) \/ LetIn(w) \/ Refused(w) \/ Type(w) \/ Arrive(w) \/ Bad(w)
  \/ Answered(w) \/ Clear(w) \/ Hear(w) \/ Write(w) \/ Merge(w) \/ Land(w) \/ Die(w)

Spec == Init /\ [][Next]_vars

\* ---- Rules ----

\* While there is a copy, what somebody typed here can be opened with no connection,
\* before it was sent, after, and in between.
TypedStays == disk.has => (1..made) \ (excused \cup bad) \subseteq Copy \cup disk.unsent

\* The copy never has what the service doesn't, such as a change that it refused.
OnlyWhatTheServiceHas == Copy \subseteq log

\* Nothing that was read before a refusal is there after that refusal dropped the copy.
RefusedStaysGone == \A p \in disk.pieces : p.met = Own \/ p.met > dropped \/ dropped = 0

NoCopyNoPieces == ~disk.has => disk.pieces = {}

\* A window that is in and has nothing left to write leaves all it knows on disk.
CopyIsWhole == \A w \in Windows :
  at[w] = "in" /\ done[w] /\ owes[w] = {} /\ op[w] = None /\ cur[w]
  => disk.has /\ knows[w] \subseteq Copy \cup disk.unsent
=============================================================================
