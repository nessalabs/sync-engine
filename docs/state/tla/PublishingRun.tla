---- MODULE PublishingRun ----
\* Whether this device publishes to a remote shelf, for each account that was
\* signed in here. Turning off and signing out stop the run the shelf named. A
\* sign-out finishes even when the shelf can't be reached, and what is left to
\* stop waits for that account. Publishing is one request here;
\* PublishedItem.tla follows an item through it.
EXTENDS Naturals

CONSTANTS Accounts, SignIns, TurnsOn, TurnsOff, Failures, Stops, Unwritten, LateWrites

None == "none"

VARIABLES who, leaving, phase, run, ask, job, shelf, net, other, left, owed,
          wants, slow, back
vars == <<who, leaving, phase, run, ask, job, shelf, net, other, left, owed,
          wants, slow, back>>

\* who: the account signed in, on disk with phase (off, starting, on,
\* stopping), run and ask of each account. ask: the request id of its newest
\* start, whether that start's answer is known, and whether it is too old to
\* repeat, because the shelf forgets a request after a while.
\* leaving: a sign-out is under way.
\* job: the request the publisher waits for, and its answer.
\* shelf: each account's run there, whether it is open and holds an entry,
\* and the newest start it answered. Repeating that start changes nothing.
\* net: requests on their way; the publisher waits for a live one.
\* other: another device stopped this run and nobody turned them on again. A start
\* that is still to come opens another run.
\* left: how often each thing may still happen.
\* owed: accounts that left while the store could not be written. Memory only: a
\* restart before it is written forgets it, which this model leaves out.
\* wants: somebody turned it on, and nothing that may end it happened since: they, a
\* sign-out, another device, or a start that nobody asked again until it was too old.
\* Asking again for a start that is on its way doesn't undo that another device
\* already stopped it.
\* slow: a turning on whose write to disk was given up on. fits: the standing it was
\* made from is still the one on disk. after: the account signed out since.
\* back: an account that one of those turned on after its sign-out.

Idle == [kind |-> "none", ans |-> None]

NoWrite == [who |-> None, fits |-> FALSE, after |-> FALSE]

Init ==
  /\ who = None /\ leaving = FALSE
  /\ phase = [a \in Accounts |-> "off"] /\ run = [a \in Accounts |-> 0]
  /\ ask = [a \in Accounts |-> [id |-> 0, known |-> TRUE, old |-> FALSE]]
  /\ job = Idle
  /\ shelf = [a \in Accounts |-> [run |-> 0, open |-> FALSE, copy |-> FALSE, start |-> 0]]
  /\ net = {} /\ other = [a \in Accounts |-> FALSE] /\ owed = {}
  /\ wants = [a \in Accounts |-> FALSE] /\ slow = NoWrite /\ back = {}
  /\ left = [signIn |-> SignIns, on |-> TurnsOn, off |-> TurnsOff,
              fail |-> Failures, stop |-> Stops, write |-> Unwritten,
              late |-> LateWrites]

Spend(what) == left[what] > 0 /\ left' = [left EXCEPT ![what] = @ - 1]

\* Controls replace these.
AfterOff(p) == IF p = "off" THEN "off" ELSE "stopping"
AfterRefusal(a) == IF shelf[a].open THEN "starting" ELSE "off"
RunFits(m) == shelf[m.who].open /\ m.run = shelf[m.who].run
RunToStop(a) == shelf[a].run
WritesFirst(a) == a \notin owed
WorksFor(a) == who = a /\ WritesFirst(a)
AnsweredBefore(m) == m.run <= shelf[m.who].start
MustLearnStart(a) == ~ask[a].known
MayRepeat(a) == ~ask[a].old
MayDecide == ~leaving /\ who \notin owed
StartsAnew(a) == phase[a] = "off" \/ ask[a].old
WritesWhatIsOff == TRUE

NewStart(a) == [ask EXCEPT ![a] = [id |-> @.id + 1, known |-> FALSE, old |-> FALSE]]

LetGo == job' = Idle /\ net' = {[m EXCEPT !.live = FALSE] : m \in net}

SignIn(a) ==
  /\ who = None /\ Spend("signIn") /\ who' = a
  /\ UNCHANGED <<leaving, phase, run, ask, job, shelf, net, other>>

\* Another account signs in over this one. Nothing departs, so what the first one
\* had on is turned to stopping when the publisher next looks.
Switch(a) ==
  /\ who # None /\ who # a /\ ~leaving /\ Spend("signIn") /\ who' = a /\ LetGo
  /\ UNCHANGED <<leaving, phase, run, ask, shelf, other>>

Notice(a) ==
  /\ who # None /\ who # a /\ a \notin owed /\ phase[a] \in {"starting", "on"}
  /\ phase' = [phase EXCEPT ![a] = "stopping"]
  /\ UNCHANGED <<who, leaving, run, ask, job, shelf, net, other, left>>

\* The shelf forgets the request. Nothing sent before is still on its way.
GrowOld(a) ==
  /\ ~ask[a].known /\ ~ask[a].old /\ job = Idle
  /\ \A m \in net : m.who # a
  /\ ask' = [ask EXCEPT ![a].old = TRUE]
  /\ shelf' = [shelf EXCEPT ![a].start = 0]
  /\ UNCHANGED <<who, leaving, phase, run, job, net, other, left>>

\* Also while it starts. A start that is too old to be asked again is made anew.
TurnOn ==
  /\ who # None /\ MayDecide /\ phase[who] \in {"off", "starting"} /\ Spend("on")
  /\ phase' = [phase EXCEPT ![who] = "starting"]
  /\ other' = [other EXCEPT ![who] = @ /\ ~StartsAnew(who)]
  /\ ask' = IF StartsAnew(who) THEN NewStart(who) ELSE ask
  /\ UNCHANGED <<who, leaving, run, job, shelf, net>>

TurnOff ==
  /\ who # None /\ MayDecide /\ phase[who] \in {"starting", "on"} /\ Spend("off")
  /\ phase' = [phase EXCEPT ![who] = AfterOff(@)] /\ LetGo
  /\ UNCHANGED <<who, leaving, run, ask, shelf, other>>

SignOut ==
  /\ who # None /\ ~leaving /\ who \notin owed /\ leaving' = TRUE
  /\ phase' = [phase EXCEPT ![who] = AfterOff(@)] /\ LetGo
  /\ UNCHANGED <<who, run, ask, shelf, other, left>>

\* The store can't be written. The sign-out finishes, and the whole stop is owed.
SignOutUnwritten ==
  /\ who # None /\ ~leaving /\ Spend("write")
  /\ phase[who] \in {"starting", "on"} \/ slow.who = who
  /\ owed' = owed \cup {who} /\ who' = None /\ LetGo
  /\ UNCHANGED <<leaving, phase, run, ask, shelf, other>>

\* Written before any other work of that account.
WriteOwed(a) ==
  /\ a \in owed /\ owed' = owed \ {a}
  /\ phase' = [phase EXCEPT ![a] = AfterOff(@)]
  /\ UNCHANGED <<who, leaving, run, ask, job, shelf, net, other, left>>

\* The sign-out waits for the stop a short while and then finishes anyway.
SignedOut ==
  /\ leaving /\ leaving' = FALSE /\ who' = None /\ LetGo
  /\ UNCHANGED <<phase, run, ask, shelf, other, left>>

\* Signing out can still fail after that, and then the account stays signed in.
\* It uses up a sign-in, so that failing for ever isn't a behavior.
StaysSignedIn ==
  /\ leaving /\ leaving' = FALSE /\ Spend("signIn") /\ LetGo
  /\ UNCHANGED <<who, phase, run, ask, shelf, other>>

\* The open run is of an earlier start than the one that somebody asked for since.
IsStillToCome(a) == ~ask[a].known /\ ~ask[a].old /\ shelf[a].start < ask[a].id

StopElsewhere(a) ==
  /\ phase[a] \in {"starting", "on"} /\ shelf[a].open /\ Spend("stop")
  /\ shelf' = [shelf EXCEPT ![a].open = FALSE, ![a].copy = FALSE]
  /\ other' = [other EXCEPT ![a] = @ \/ ~IsStillToCome(a)]
  /\ UNCHANGED <<who, leaving, phase, run, ask, job, net>>

\* The publisher stopped, or stopped waiting. The request may still arrive.
Fail ==
  /\ job # Idle /\ Spend("fail") /\ LetGo
  /\ UNCHANGED <<who, leaving, phase, run, ask, shelf, other>>

Send(a, kind, r) ==
  /\ job' = [kind |-> kind, ans |-> None]
  /\ net' = net \cup {[live |-> TRUE, who |-> a, kind |-> kind, run |-> r]}
  /\ UNCHANGED <<who, leaving, run, ask, shelf, other, left>>

Start(a) ==
  /\ WorksFor(a) /\ job = Idle /\ MayRepeat(a)
  /\ phase[a] = "starting" \/ (phase[a] = "stopping" /\ MustLearnStart(a))
  /\ Send(a, "start", ask[a].id) /\ UNCHANGED phase

\* A start too old to repeat is learned from the list of open shelves. A closed
\* one may have been stopped from another device, so publishing turns off.
LearnFromShelf(a) ==
  /\ WorksFor(a) /\ job = Idle /\ MustLearnStart(a) /\ ~MayRepeat(a)
  /\ ask' = [ask EXCEPT ![a].known = TRUE]
  /\ run' = [run EXCEPT ![a] = shelf[a].run]
  /\ phase' = [phase EXCEPT ![a] =
       IF ~shelf[a].open THEN "off" ELSE IF @ = "starting" THEN "on" ELSE @]
  /\ UNCHANGED <<who, leaving, job, shelf, net, other, left>>

Copy(a) ==
  /\ WorksFor(a) /\ job = Idle /\ phase[a] = "on"
  /\ ~(shelf[a].copy /\ RunFits([who |-> a, run |-> run[a]]))
  /\ Send(a, "save", run[a]) /\ UNCHANGED phase

\* Asking which shelves are open changes nothing, so it is one step with this.
Stop(a) ==
  /\ WorksFor(a) /\ job = Idle /\ phase[a] = "stopping" /\ ~MustLearnStart(a)
  /\ IF shelf[a].open
     THEN Send(a, "stop", RunToStop(a)) /\ UNCHANGED phase
     ELSE /\ phase' = [phase EXCEPT ![a] = "off"]
          /\ UNCHANGED <<who, leaving, run, ask, job, shelf, net, other, left>>

After(m) ==
  LET s == shelf[m.who] IN
  CASE m.kind = "start" ->
         IF AnsweredBefore(m) THEN s
         ELSE [s EXCEPT !.run = @ + 1, !.open = TRUE, !.start = m.run]
    [] m.kind = "save" -> IF RunFits(m) THEN [s EXCEPT !.copy = TRUE] ELSE s
    [] m.kind = "stop" ->
         IF m.run = s.run THEN [s EXCEPT !.open = FALSE, !.copy = FALSE] ELSE s

Deliver(m) ==
  /\ shelf' = [shelf EXCEPT ![m.who] = After(m)] /\ net' = net \ {m}
  /\ job' = IF ~m.live THEN job
            ELSE [job EXCEPT !.ans = IF m.kind = "save" /\ ~RunFits(m)
                                     THEN "refused" ELSE "done"]
  /\ UNCHANGED <<who, leaving, phase, run, ask, other, left>>

\* A stop is over only when the shelf is seen closed, by the next Stop.
Answered ==
  /\ job.ans # None /\ job' = Idle
  /\ phase' = [phase EXCEPT ![who] =
       IF job.kind = "start" /\ @ = "starting" THEN "on"
       ELSE IF job.ans = "refused" THEN AfterRefusal(who) ELSE @]
  /\ run' = IF job.kind = "start" THEN [run EXCEPT ![who] = shelf[who].run] ELSE run
  /\ ask' = IF job.kind = "start" THEN [ask EXCEPT ![who].known = TRUE]
            ELSE IF job.ans = "refused" /\ AfterRefusal(who) = "starting"
            THEN NewStart(who) ELSE ask
  /\ UNCHANGED <<who, leaving, shelf, net, other, left>>

Work ==
  \/ \E a \in Accounts : Start(a) \/ LearnFromShelf(a) \/ Notice(a) \/ Copy(a) \/ Stop(a)
  \/ Answered
Arrive == \E m \in net : Deliver(m)

Kept ==
  \/ \E a \in Accounts : SignIn(a) \/ Switch(a) \/ GrowOld(a) \/ StopElsewhere(a)
  \/ TurnOn \/ TurnOff \/ SignOut \/ SignedOut \/ StaysSignedIn
  \/ Fail \/ Work \/ Arrive

Leaves(a) ==
  /\ who = a
  /\ who' # a \/ (leaving' /\ ~leaving)

\* Which steps write an account's standing. Every sign-out does, also of what is off.
Writes(a) ==
  \/ phase'[a] # phase[a] \/ run'[a] # run[a]
  \/ <<ask'[a].id, ask'[a].known>> # <<ask[a].id, ask[a].known>>
  \/ /\ WritesWhatIsOff
     /\ (who = a /\ leaving' /\ ~leaving) \/ (a \in owed /\ a \notin owed')

Follows ==
  /\ wants' = [a \in Accounts |->
       IF left'.on < left.on /\ who = a THEN StartsAnew(a) \/ ~other[a]
       ELSE wants[a] /\ ~Leaves(a) /\ phase'[a] # "stopping"
            /\ (other'[a] => other[a]) /\ (ask'[a].old => ask[a].old)]
  /\ slow' = IF slow.who = None THEN slow
             ELSE [slow EXCEPT !.fits = @ /\ ~Writes(slow.who),
                               !.after = @ \/ (Leaves(slow.who) /\ who' \in {None, who})]
  /\ back' = {a \in back : ~(left'.on < left.on /\ who = a)}

\* The person is told that it failed.
TurnOnSlowly ==
  /\ who # None /\ MayDecide /\ phase[who] = "off" /\ slow.who = None /\ Spend("late")
  /\ slow' = [who |-> who, fits |-> TRUE, after |-> FALSE]
  /\ UNCHANGED <<who, leaving, phase, run, ask, job, shelf, net, other, owed, wants, back>>

SlowLands ==
  /\ slow.who # None /\ slow' = NoWrite
  /\ IF slow.fits
     THEN /\ phase' = [phase EXCEPT ![slow.who] = "starting"]
          /\ ask' = NewStart(slow.who)
          /\ other' = [other EXCEPT ![slow.who] = FALSE]
          /\ back' = IF slow.after THEN back \cup {slow.who} ELSE back
     ELSE UNCHANGED <<phase, ask, other, back>>
  /\ UNCHANGED <<who, leaving, run, job, shelf, net, left, owed, wants>>

Next ==
  \/ /\ \/ Kept /\ UNCHANGED owed
        \/ SignOutUnwritten \/ \E a \in Accounts : WriteOwed(a)
     /\ Follows
  \/ TurnOnSlowly \/ SlowLands

Spec ==
  /\ Init /\ [][Next]_vars /\ WF_vars(Work /\ UNCHANGED owed /\ Follows)
  /\ WF_vars(Arrive /\ UNCHANGED owed /\ Follows)
  /\ WF_vars(SignedOut /\ UNCHANGED owed /\ Follows)
  /\ WF_vars((\E a \in Accounts : WriteOwed(a)) /\ Follows)

\* Once publishing is off, there is no entry, whatever arrives late.
NothingAfterOff ==
  \A a \in Accounts : phase[a] = "off" => ~shelf[a].copy

\* A sign-out never leaves a run that nobody will stop.
SignedOutIsOwed ==
  \A a \in Accounts : (who # a /\ shelf[a].open) => phase[a] # "off"

\* While signing out, the only work left is the stop.
LeavingOnlyStops == leaving => phase[who] \in {"stopping", "off"}

\* Who left stays off, also when the store couldn't be written at that moment.
LeftIsLeft == who \in owed => ~\E m \in net : m.live

\* A run stopped from another device doesn't come back by itself.
StoppedElsewhereStays == \A a \in Accounts : other[a] => ~shelf[a].copy

\* Turned on is only ended by a person, a sign-out or another device.
TurnedOnStays == \A a \in Accounts : wants[a] => phase[a] # "off"

\* Turning on that failed doesn't work after all once the account has signed out.
\* An owed sign-out is written before anything is sent, and stops it again.
FailedStaysOff ==
  \A a \in back : a \in owed \/ phase[a] \in {"stopping", "off"}

\* The publisher waits only for requests of the account that is signed in.
OnlyTheSignedIn == \A m \in net : m.live => m.who = who

\* While the account stays signed in, a stop that is owed gets done, and what is
\* on for another account becomes owed. A broken rule above is left to its own
\* name, since TLC reports this one without one.
OwedStopsEnd ==
  \A a \in Accounts :
    /\ (who = a /\ phase[a] = "stopping")
         ~> (phase[a] = "off" \/ who # a \/ ~OnlyTheSignedIn)
    /\ (who \notin {a, None} /\ phase[a] # "off")
         ~> (phase[a] = "stopping" \/ who \in {a, None} \/ ~OnlyTheSignedIn)
====
