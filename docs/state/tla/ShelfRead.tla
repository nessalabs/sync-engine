------------------------------ MODULE ShelfRead ------------------------------
EXTENDS Naturals
CONSTANTS Reads, MaxSpans, MaxRevisions, MaxForgets
VARIABLES span, spans, newest, shelf, seen, forgets, held, reads, shown, taken

vars == <<span, spans, newest, shelf, seen, forgets, held, reads, shown, taken>>

None == [span |-> 0, forgets |-> 0, revision |-> 0]
Idle == [at |-> "idle", span |-> 0, forgets |-> 0, revision |-> 0, from |-> 0]

\* What each side checks. The controls take one away.
MayUse(h) == h.span = span
MayTake(r) == r >= seen
MayHold(i) == reads[i].forgets = forgets
MayShow(i) == reads[i].span = span

Init ==
    /\ span = 1 /\ spans = 1
    /\ newest = 1 /\ shelf = 1 /\ seen = 0
    /\ forgets = 0 /\ held = None
    /\ reads = [i \in Reads |-> Idle]
    /\ shown = [asked |-> 0, now |-> 0, from |-> 0]
    /\ taken = [revision |-> 0, seen |-> 0]

\* Another sign-in, or the vault was opened again, is a new span also for the same account.
SignIn ==
    /\ span = 0 /\ spans < MaxSpans
    /\ spans' = spans + 1 /\ span' = spans'
    /\ UNCHANGED <<newest, shelf, seen, forgets, held, reads, shown, taken>>
SignOut ==
    /\ span # 0 /\ span' = 0
    /\ UNCHANGED <<spans, newest, shelf, seen, forgets, held, reads, shown, taken>>
Forget ==
    /\ forgets < MaxForgets
    /\ forgets' = forgets + 1 /\ held' = None
    /\ UNCHANGED <<span, spans, newest, shelf, seen, reads, shown, taken>>

Publish ==
    /\ newest < MaxRevisions
    /\ newest' = newest + 1 /\ shelf' = newest'
    /\ UNCHANGED <<span, spans, seen, forgets, held, reads, shown, taken>>
\* The shelf may show an entry it should have dropped.
ShowOlder ==
    /\ \E r \in 1..newest : shelf' = r
    /\ UNCHANGED <<span, spans, newest, seen, forgets, held, reads, shown, taken>>

Begin(i) ==
    /\ reads[i].at = "idle" /\ span # 0
    /\ reads' = [reads EXCEPT ![i] =
         [at |-> "begun", span |-> span, forgets |-> forgets, revision |-> 0, from |-> 0]]
    /\ UNCHANGED <<span, spans, newest, shelf, seen, forgets, held, shown, taken>>
UseHeld(i) ==
    /\ reads[i].at = "begun" /\ held # None /\ MayUse(held)
    /\ reads' = [reads EXCEPT ![i].at = "opened", ![i].revision = held.revision, ![i].from = held.span]
    /\ UNCHANGED <<span, spans, newest, shelf, seen, forgets, held, shown, taken>>
Fetch(i) ==
    /\ reads[i].at = "begun"
    /\ IF MayTake(shelf)
       THEN /\ seen' = IF shelf > seen THEN shelf ELSE seen
            /\ taken' = [revision |-> shelf, seen |-> seen']
            /\ held' = IF MayHold(i)
                       THEN [span |-> reads[i].span, forgets |-> reads[i].forgets, revision |-> shelf]
                       ELSE held
            /\ reads' = [reads EXCEPT ![i].at = "opened", ![i].revision = shelf, ![i].from = reads[i].span]
       ELSE /\ reads' = [reads EXCEPT ![i] = Idle]
            /\ UNCHANGED <<seen, taken, held>>
    /\ UNCHANGED <<span, spans, newest, shelf, forgets, shown>>
\* A part went with its entry. The read begins again without what is held.
PartIsGone(i) ==
    /\ reads[i].at = "opened" /\ shelf # reads[i].revision
    /\ held' = None
    /\ reads' = [reads EXCEPT ![i].at = "begun"]
    /\ UNCHANGED <<span, spans, newest, shelf, seen, forgets, shown, taken>>
End(i) ==
    /\ reads[i].at = "opened"
    /\ shown' = IF MayShow(i)
                THEN [asked |-> reads[i].span, now |-> span, from |-> reads[i].from]
                ELSE shown
    /\ reads' = [reads EXCEPT ![i] = Idle]
    /\ UNCHANGED <<span, spans, newest, shelf, seen, forgets, held, taken>>

Next ==
    \/ SignIn \/ SignOut \/ Forget \/ Publish \/ ShowOlder
    \/ \E i \in Reads : Begin(i) \/ UseHeld(i) \/ Fetch(i) \/ PartIsGone(i) \/ End(i)
Spec == Init /\ [][Next]_vars

ShownOnlyInItsSpan == shown.asked = shown.now
OpenedInTheSameSpan == shown.from = shown.asked
NothingStaysAfterForgetting == held # None => held.forgets = forgets
NeverOlderThanSeen == taken.revision = taken.seen
=============================================================================
