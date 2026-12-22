---- MODULE SharedLogCarry ----
\* One shared log and a remote room that holds the same text for people the log's
\* own session can't reach. The room numbers its changes and can't read them. The
\* carrier joins the room and carries changes both ways. What a room is replaced
\* for, and who may be in it, is the host's.
\*
\* The text is the set of changes merged so far: a CRDT gives every holder of
\* the same set the same text. Here are the ones made at the log, Outside the
\* ones made in the room. "bad" is one from outside the log cannot take.
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Here, Outside, MaxLost, MaxGen, OutsideSaves

None == [id |-> 0, adds |-> {}]

VARIABLES doc, room, gen, copy, linked, seen, held, mirror, unfit, sent, ids,
          lost, dropped
vars == <<doc, room, gen, copy, linked, seen, held, mirror, unfit, sent, ids,
          lost, dropped>>
roomVars == <<room, gen, copy, dropped>>

\* doc: the log's saved text. room: the room's changes in order, each
\*   [id, adds]. gen: the room's generation. copy: the room's last saved copy,
\*   [through, adds]. dropped: changes that a replacement lost.
\* linked: the carrier is connected. seen: the generation it joined. held: the
\*   last change it has dealt with. mirror: what it knows the room holds.
\*   unfit: the room holds something the log cannot take: "no", a "change", or
\*   its saved "copy" as a whole. sent: the change
\*   that has no answer yet. These are memory, lost when the carrier stops.

AddsOf(s) == UNION {s[i].adds : i \in 1..Len(s)}
InRoom == AddsOf(room)
UpTo(n) == UNION {room[i].adds : i \in {j \in 1..Len(room) : j <= n}}
Fits(change) == change.adds \cap {"bad"} = {}
LogTakes(c) == Fits(c)
NoCopy == [through |-> 0, adds |-> {}]

Init ==
  /\ doc = {} /\ room = <<>> /\ gen = 1 /\ copy = NoCopy
  /\ linked = FALSE /\ seen = 1 /\ held = 0 /\ mirror = {} /\ unfit = "no"
  /\ sent = None /\ ids = 0 /\ lost = 0 /\ dropped = {}

\* ---- People ----

TypeHere(a) ==
  /\ a \notin doc /\ doc' = doc \cup {a}
  /\ UNCHANGED <<roomVars, linked, seen, held, mirror, unfit, sent, ids, lost>>

\* The room never reads a change, so it takes a bad one too.
TypeOutside(x) ==
  /\ x \notin InRoom /\ x \notin doc
  /\ room' = Append(room, [id |-> 0, adds |-> {x}])
  /\ UNCHANGED <<doc, gen, copy, dropped, linked, seen, held, mirror, unfit, sent, ids, lost>>

\* ---- The carrier ----

\* The room gives its saved copy first and then the changes after it. The log
\* takes a copy whole or not at all. One that can't be opened counts as not taken.
Load ==
  /\ held' = copy.through
  /\ \/ /\ LogTakes(copy) /\ mirror' = copy.adds /\ doc' = doc \cup copy.adds
        /\ unfit' = "no"
     \/ copy.through > 0 /\ mirror' = {} /\ unfit' = "copy" /\ UNCHANGED doc

\* A generation the carrier did not hold starts it over. What waits for an
\* answer belonged to the old one.
Join ==
  /\ ~linked /\ linked' = TRUE /\ seen' = gen
  /\ IF seen = gen
     THEN UNCHANGED <<doc, held, mirror, unfit, sent>>
     ELSE sent' = None /\ Load
  /\ UNCHANGED <<roomVars, ids, lost>>

CaughtUp == linked /\ held = Len(room)

\* The next change in order. It counts as held only once the log has it.
Take ==
  /\ linked /\ held < Len(room)
  /\ LET next == room[held + 1]
     IN /\ held' = held + 1
        /\ IF Fits(next)
           THEN /\ doc' = doc \cup next.adds
                /\ mirror' = mirror \cup next.adds
                /\ UNCHANGED unfit
           ELSE /\ unfit' = (IF unfit = "copy" THEN "copy" ELSE "change")
                /\ UNCHANGED <<doc, mirror>>
        /\ sent' = IF sent # None /\ next.id = sent.id THEN None ELSE sent
  /\ UNCHANGED <<roomVars, linked, seen, ids, lost>>

\* What the room lacks, as one change.
Send ==
  /\ CaughtUp /\ unfit = "no" /\ sent = None /\ doc \ mirror # {}
  /\ ids' = ids + 1
  /\ sent' = [id |-> ids + 1, adds |-> doc \ mirror]
  /\ UNCHANGED <<doc, roomVars, linked, seen, held, mirror, unfit, lost>>

\* The room keeps a change once for each id, whenever it arrives.
Arrive ==
  /\ linked /\ sent # None /\ \A i \in 1..Len(room) : room[i].id # sent.id
  /\ room' = Append(room, sent)
  /\ UNCHANGED <<doc, gen, copy, dropped, linked, seen, held, mirror, unfit, sent, ids, lost>>

Save ==
  /\ linked /\ unfit = "no" /\ held > copy.through
  /\ copy' = [through |-> held, adds |-> mirror]
  /\ UNCHANGED <<doc, room, gen, dropped, linked, seen, held, mirror, unfit, sent, ids, lost>>

\* While the carrier is away someone else saves the copy, which can hold what the
\* log won't take.
SaveOutside ==
  /\ OutsideSaves /\ ~linked /\ Len(room) > copy.through
  /\ copy' = [through |-> Len(room), adds |-> InRoom]
  /\ UNCHANGED <<doc, room, gen, dropped, linked, seen, held, mirror, unfit, sent, ids, lost>>

\* The room swaps its whole content only when the carrier has dealt with its
\* last change. Everyone joins again.
Replace ==
  /\ linked /\ unfit # "no" /\ gen < MaxGen
  /\ held = Len(room)
  /\ dropped' = ((InRoom \ {"bad"}) \ doc) \ (IF unfit = "copy" THEN copy.adds ELSE {})
  /\ room' = <<[id |-> 0, adds |-> doc]>> /\ gen' = gen + 1
  /\ copy' = [through |-> 1, adds |-> doc] /\ linked' = FALSE
  /\ UNCHANGED <<doc, seen, held, mirror, unfit, sent, ids, lost>>

\* The connection breaks at any moment, answers included.
Lose ==
  /\ linked /\ lost < MaxLost /\ linked' = FALSE /\ lost' = lost + 1
  /\ UNCHANGED <<doc, roomVars, seen, held, mirror, unfit, sent, ids>>

\* The carrier stops. Only the log and the room are left.
Stop ==
  /\ lost < MaxLost /\ lost' = lost + 1
  /\ linked' = FALSE /\ held' = 0 /\ mirror' = {} /\ unfit' = "no"
  /\ sent' = None /\ seen' = 0
  /\ UNCHANGED <<doc, roomVars, ids>>

Next ==
  \/ Join \/ Take \/ Send \/ Arrive \/ Save \/ SaveOutside \/ Replace \/ Lose \/ Stop
  \/ \E a \in Here : TypeHere(a)
  \/ \E x \in Outside \cup {"bad"} : TypeOutside(x)

Spec == Init /\ [][Next]_vars

\* ---- Rules ----

Idle == CaughtUp /\ sent = None /\ unfit = "no"

\* With nothing on its way, the log has all of the room, and the carrier knows
\* exactly what the room still lacks. So with nothing to send both are the same.
NothingForgotten == Idle => InRoom \subseteq doc /\ mirror = InRoom

\* A change the room kept is in the log, or still in the room for it, unless it
\* was only in a copy the log could not take.
OutsideIsKept ==
  \A i \in 1..Len(room) :
    i <= held /\ seen = gen /\ Fits(room[i]) /\ ~(unfit = "copy" /\ i <= copy.through)
      => room[i].adds \subseteq doc

\* A saved copy is exactly the changes it stands for.
CopyIsExact == copy.adds = UpTo(copy.through)

\* People outside never get their own changes sent back to them.
NoEcho == seen = gen => sent.adds \cap Outside \cap UpTo(held) = {}

\* Replacing the content loses no change that fits, except what was only in a copy
\* the log could not take.
ReplacedKeepsAll == dropped = {}
====
