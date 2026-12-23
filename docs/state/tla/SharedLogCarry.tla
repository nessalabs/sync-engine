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

CONSTANTS Here, Outside, MaxLost, MaxGen, OutsideSaves, Unsaved, TooLarge, SlowSwap,
          LogGoesBack

None == [id |-> 0, adds |-> {}]

VARIABLES doc, room, gen, copy, linked, seen, held, mirror, unfit, sent, ids,
          lost, dropped, swap
vars == <<doc, room, gen, copy, linked, seen, held, mirror, unfit, sent, ids,
          lost, dropped, swap>>
roomVars == <<room, gen, copy, dropped>>

\* doc: the log's saved text. room: the room's changes in order, each
\*   [id, adds]. gen: the room's generation. copy: the room's last saved copy,
\*   [through, adds]. dropped: changes that a replacement lost.
\* linked: the carrier is connected. seen: the generation it joined. held: the
\*   last change it has dealt with. mirror: what it knows the room holds.
\*   unfit: the room holds something the log cannot take: "no", a "change", or
\*   its saved "copy" as a whole. Or a change of ours is too "large" for the
\*   room. sent: the change that has no answer yet. These are memory, lost when
\*   the carrier stops.
\* swap: a replacement on its way to the room: the generation and the end it was
\*   made for, its content, and what only an unreadable copy held.

AddsOf(s) == UNION {s[i].adds : i \in 1..Len(s)}
InRoom == AddsOf(room)
UpTo(n) == UNION {room[i].adds : i \in {j \in 1..Len(room) : j <= n}}
\* What the log sent there itself fits, also when it has forgotten that it did.
TakesItsOwn(change) == TRUE
Fits(change) == change.adds \cap {"bad"} = {} /\ TakesItsOwn(change)
LogTakes(c) == Fits(c)
NoCopy == [through |-> 0, adds |-> {}]
NoSwap == [gen |-> 0, through |-> 0, adds |-> {}, lost |-> {}]

Init ==
  /\ doc = {} /\ room = <<>> /\ gen = 1 /\ copy = NoCopy
  /\ linked = FALSE /\ seen = 1 /\ held = 0 /\ mirror = {} /\ unfit = "no"
  /\ sent = None /\ ids = 0 /\ lost = 0 /\ dropped = {} /\ swap = NoSwap

\* ---- People ----

TypeHere(a) ==
  /\ a \notin doc /\ a \notin InRoom /\ doc' = doc \cup {a}
  /\ UNCHANGED <<roomVars, linked, seen, held, mirror, unfit, sent, ids, lost, swap>>

\* The room never reads a change, so it takes a bad one too.
TypeOutside(x) ==
  /\ x \notin InRoom /\ x \notin doc
  /\ room' = Append(room, [id |-> 0, adds |-> {x}])
  /\ UNCHANGED <<doc, gen, copy, dropped, linked, seen, held, mirror, unfit, sent, ids, lost, swap>>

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
  /\ UNCHANGED <<roomVars, ids, lost, swap>>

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
  /\ UNCHANGED <<roomVars, linked, seen, ids, lost, swap>>

\* What the room lacks, as one change.
Send ==
  /\ CaughtUp /\ unfit = "no" /\ sent = None /\ doc \ mirror # {}
  /\ ids' = ids + 1
  /\ sent' = [id |-> ids + 1, adds |-> doc \ mirror]
  /\ UNCHANGED <<doc, roomVars, linked, seen, held, mirror, unfit, lost, swap>>

\* The room keeps a change once for each id, whenever it arrives.
Arrive ==
  /\ linked /\ sent # None /\ \A i \in 1..Len(room) : room[i].id # sent.id
  /\ room' = Append(room, sent)
  /\ UNCHANGED <<doc, gen, copy, dropped, linked, seen, held, mirror, unfit, sent, ids, lost, swap>>

\* The room won't take a change this large. Its whole content goes another way.
Refuse ==
  /\ TooLarge /\ linked /\ sent # None /\ \A i \in 1..Len(room) : room[i].id # sent.id
  /\ sent' = None /\ unfit' = (IF unfit = "no" THEN "large" ELSE unfit)
  /\ UNCHANGED <<doc, roomVars, linked, seen, held, mirror, ids, lost, swap>>

Save ==
  /\ linked /\ unfit \in {"no", "large"} /\ held > copy.through
  /\ copy' = [through |-> held, adds |-> mirror]
  /\ UNCHANGED <<doc, room, gen, dropped, linked, seen, held, mirror, unfit, sent, ids, lost, swap>>

\* While the carrier is away someone else saves the copy, which can hold what the
\* log won't take.
SaveOutside ==
  /\ OutsideSaves /\ ~linked /\ Len(room) > copy.through
  /\ copy' = [through |-> Len(room), adds |-> InRoom]
  /\ UNCHANGED <<doc, room, gen, dropped, linked, seen, held, mirror, unfit, sent, ids, lost, swap>>

\* A room that lost what it hadn't saved starts over with nothing. People who had
\* typed there send it again, as TypeOutside.
PutBack ==
  /\ Unsaved /\ copy = NoCopy /\ room # <<>> /\ gen < MaxGen /\ lost < MaxLost
  /\ room' = <<>> /\ gen' = gen + 1 /\ linked' = FALSE /\ lost' = lost + 1
  /\ UNCHANGED <<doc, copy, dropped, seen, held, mirror, unfit, sent, ids, swap>>

OnlyInTheCopy == IF unfit = "copy" THEN copy.adds ELSE {}
MayReplace == linked /\ unfit # "no" /\ gen < MaxGen /\ held = Len(room)

\* The room's whole content becomes the log's. Everyone joins again.
Swapped(adds, only) ==
  /\ dropped' = ((InRoom \ {"bad"}) \ adds) \ only
  /\ room' = <<[id |-> 0, adds |-> adds]>> /\ gen' = gen + 1
  /\ copy' = [through |-> 1, adds |-> adds] /\ linked' = FALSE

\* The room swaps its whole content only when the carrier has dealt with its
\* last change.
Replace ==
  /\ ~SlowSwap /\ MayReplace /\ Swapped(doc, OnlyInTheCopy)
  /\ UNCHANGED <<doc, seen, held, mirror, unfit, sent, ids, lost, swap>>

\* The same, when it takes a while to get there. The room takes it only while it
\* is still where the carrier read it.
AskReplace ==
  /\ SlowSwap /\ MayReplace /\ swap = NoSwap
  /\ swap' = [gen |-> seen, through |-> held, adds |-> doc, lost |-> OnlyInTheCopy]
  /\ UNCHANGED <<doc, roomVars, linked, seen, held, mirror, unfit, sent, ids, lost>>

StillThere == swap.gen = gen /\ swap.through = Len(room)

ReplaceArrives ==
  /\ swap # NoSwap /\ swap' = NoSwap
  /\ IF StillThere THEN Swapped(swap.adds, swap.lost)
     ELSE UNCHANGED <<roomVars, linked>>
  /\ UNCHANGED <<doc, seen, held, mirror, unfit, sent, ids, lost>>

\* The connection breaks at any moment, answers included.
Lose ==
  /\ linked /\ lost < MaxLost /\ linked' = FALSE /\ lost' = lost + 1
  /\ UNCHANGED <<doc, roomVars, seen, held, mirror, unfit, sent, ids, swap>>

\* The carrier stops. Only the log and the room are left.
Forget ==
  /\ lost < MaxLost /\ lost' = lost + 1
  /\ linked' = FALSE /\ held' = 0 /\ mirror' = {} /\ unfit' = "no"
  /\ sent' = None /\ seen' = 0
  /\ UNCHANGED <<roomVars, ids, swap>>

Stop == Forget /\ UNCHANGED doc

\* The log is put back to an earlier moment, after a power cut or from a backup. The
\* room can have what it lost, and it never gives out a writer number twice.
GoBack == LogGoesBack /\ Forget /\ \E earlier \in SUBSET doc : doc' = earlier

Next ==
  \/ Join \/ Take \/ Send \/ Arrive \/ Save \/ SaveOutside \/ Refuse \/ Replace \/ AskReplace \/ ReplaceArrives
  \/ PutBack \/ Lose \/ Stop \/ GoBack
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
