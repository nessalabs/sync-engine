---- MODULE PublishedItem ----
\* One item and its entry on a remote shelf. The publisher follows its source
\* and makes the entry say the same. It can stop at any step, a request can be
\* lost or arrive after the publisher gave up on it, and publishing can be
\* turned off here or stopped from another device.
\* The shelf fences what arrives late with a run, an attempt and a revision.
\* PublishingRun.tla follows turning on, turning off and leaving by account.
EXTENDS Naturals, TLC

\* How often each thing may happen, and whether publishing is on to begin with.
CONSTANTS TurnsOn, TurnsOff, Changes, Failures, Stops, Fades, Restores,
          LateWrites, StartsOn

VARIABLES src, keep, phase, run, ask, there, at, seen, job, shelf, net, other,
          left, ver, slow
vars == <<src, keep, phase, run, ask, there, at, seen, job, shelf, net, other,
          left, ver, slow>>

\* src: the item's change number. keep: whether it is wanted now;
\* deleting it, leaving it out and giving it away all end that.
\* On disk: phase (off, starting, on, stopping), run, ask (the request id of the
\* newest start and whether its answer is known), there (no, maybe, leaving) and
\* at, the change the entry is known to say, 0 when not known.
\* Also on disk: seen, the newest revision known here. It is never forgotten, and
\* it is counted only where a shelf can go back.
\* In memory: job, the one thing the publisher does: st, the change it read,
\* whether it waits for an answer, and the answer.
\* shelf: the shelf's run, whether it is open and the newest start it answered,
\* the item's attempt and revision, the change its entry says, 0 for none, isOld
\* when it shows an entry from before the newest revision, and faded, the newest
\* change the shelf had and lost.
\* net: requests on their way; a live one is the one job waits for.
\* other: another device stopped this run and nobody turned them on again.
\* left: how often each thing may still happen.
\* ver: how often the item was written. It never starts over, also when the item
\* is gone. It is counted only where a write to disk can be late.
\* slow: a write whose answer the publisher gave up on: the change c it says, 0
\* for none, and the version it was made from. The store takes it only for that one.

Idle == [st |-> "idle", c |-> 0, waits |-> FALSE, ans |-> <<>>]

Init ==
  /\ src = 1 /\ keep = TRUE
  /\ phase = (IF StartsOn THEN "on" ELSE "off")
  /\ run = (IF StartsOn THEN 1 ELSE 0) /\ there = "no" /\ at = 0
  /\ ask = [id |-> 0, known |-> TRUE] /\ job = Idle
  /\ shelf = [run |-> run, open |-> StartsOn, start |-> 0, att |-> 0, rev |-> 0, copy |-> 0, isOld |-> FALSE, faded |-> 0]
  /\ net = {} /\ other = FALSE /\ seen = 0 /\ ver = 0 /\ slow = [c |-> 0, ver |-> 0]
  /\ left = [on |-> TurnsOn, off |-> TurnsOff, change |-> Changes,
              fail |-> Failures, stop |-> Stops, fade |-> Fades, restore |-> Restores,
              late |-> LateWrites]

Spend(what) == left[what] > 0 /\ left' = [left EXCEPT ![what] = @ - 1]

disk == <<phase, run, ask, there, at>>
source == <<src, keep>>

\* Controls replace these.
Recorded(c) == c
BeforeSending == IF there = "leaving" THEN "leaving" ELSE "maybe"
AlreadySays(c) == there # "leaving" /\ shelf.copy = c
NotOlder == ~shelf.isOld /\ shelf.rev >= seen
FencesRemoval == TRUE
AfterOff(kept) == IF shelf.open THEN "stopping" ELSE "off"
SaveFits(m) == shelf.open /\ m.run = shelf.run /\ m.rev = shelf.rev /\ m.att = shelf.att
EndsAttempt == TRUE
AfterRefusal == IF shelf.open THEN "starting" ELSE "off"
StoreTakes(w) == w.ver = ver
AfterGone(v) == v
MissingOrOld == at # 0 /\ (shelf.copy = 0 \/ ~NotOlder)
RestoredRun == shelf.run + 1
NotKnown == there = "no" /\ shelf.copy # 0

NewStart == ask' = [id |-> ask.id + 1, known |-> FALSE]

\* What was sent stays on its way.
LetGo == job' = Idle /\ net' = {[m EXCEPT !.live = FALSE] : m \in net}

Revise ==
  /\ Spend("change") /\ src' = src + 1
  /\ UNCHANGED <<keep, disk, job, shelf, net, other>>

Toggle ==
  /\ Spend("change") /\ keep' = ~keep
  /\ UNCHANGED <<src, disk, job, shelf, net, other>>

TurnOn ==
  /\ phase = "off" /\ Spend("on")
  /\ phase' = "starting" /\ run' = 0 /\ NewStart /\ other' = FALSE
  /\ UNCHANGED <<source, there, at, job, shelf, net>>

\* Turning off and leaving: whatever was being done is dropped,
\* and what it had sent may still arrive.
TurnOff ==
  /\ phase \in {"starting", "on"} /\ Spend("off")
  /\ phase' = "stopping" /\ LetGo
  /\ UNCHANGED <<source, run, ask, there, at, shelf, other>>

StopElsewhere ==
  /\ phase = "on" /\ shelf.open /\ Spend("stop")
  /\ shelf' = [shelf EXCEPT !.open = FALSE, !.copy = 0] /\ other' = TRUE
  /\ UNCHANGED <<source, disk, job, net>>

\* Another device seals the entry again, for a new key: it starts an attempt,
\* and saves what the entry says after the revision it was answered. It counts as
\* one of the failures. An entry from before the newest revision isn't sealed.
SealAgain ==
  /\ shelf.open /\ shelf.copy # 0 /\ ~shelf.isOld /\ Spend("fail")
  /\ shelf' = [shelf EXCEPT !.att = @ + 1]
  /\ net' = net \cup {[live |-> FALSE, kind |-> "save", run |-> shelf.run,
                       att |-> shelf.att + 1, rev |-> shelf.rev, past |-> 0,
                       c |-> shelf.copy]}
  /\ UNCHANGED <<source, disk, job, other>>

Newer(a, b) == IF a > b THEN a ELSE b

\* The shelf loses an entry, or shows one it had before. It still counts on.
Fade ==
  /\ shelf.open /\ Spend("fade")
  /\ \E c \in 0..(shelf.copy - 1) : shelf' =
       [shelf EXCEPT !.copy = c, !.isOld = (c # 0), !.faded = shelf.copy]
  /\ UNCHANGED <<source, disk, job, net, other>>

\* The whole shelf is put back from a backup, and counts on from there. It has an
\* entry it had then, also one that was removed since.
Restore ==
  /\ shelf.open /\ shelf.rev > 0 /\ Spend("restore")
  /\ \E c \in 0..src, r \in 0..(shelf.rev - 1) :
       shelf' = [shelf EXCEPT !.copy = c, !.rev = r, !.isOld = FALSE,
                              !.run = RestoredRun, !.faded = Newer(shelf.copy, c)]
  /\ UNCHANGED <<source, disk, job, net, other>>

Crash ==
  /\ job # Idle /\ Spend("fail") /\ LetGo
  /\ UNCHANGED <<source, disk, shelf, other>>

GiveUp ==
  /\ job.waits
  /\ IF \E m \in net : m.live THEN Spend("fail") ELSE UNCHANGED left
  /\ LetGo
  /\ UNCHANGED <<source, disk, shelf, other>>

Lose(m) ==
  /\ Spend("fail") /\ net' = net \ {m}
  /\ UNCHANGED <<source, disk, job, shelf, other>>

\* past: a save is repeated until its revision is above this one. That is one step.
Request(kind, r, a, v, c) ==
  [live |-> TRUE, kind |-> kind, run |-> r, att |-> a, rev |-> v,
   past |-> IF kind = "save" THEN seen ELSE 0, c |-> c]

Send(st, kind, r, a, v, c) ==
  /\ net' = net \cup {Request(kind, r, a, v, c)}
  /\ job' = [st |-> st, c |-> c, waits |-> TRUE, ans |-> <<>>]

After(m) ==
  CASE m.kind = "start" ->
         IF m.rev <= shelf.start THEN shelf
         ELSE [shelf EXCEPT !.run = @ + 1, !.open = TRUE, !.start = m.rev]
    [] m.kind = "stop" ->
         IF m.run = shelf.run
         THEN [shelf EXCEPT !.open = FALSE, !.copy = 0, !.isOld = FALSE] ELSE shelf
    [] m.kind = "begin" ->
         IF shelf.open /\ m.run = shelf.run THEN [shelf EXCEPT !.att = @ + 1] ELSE shelf
    [] m.kind = "save" ->
         IF SaveFits(m) 
         THEN [shelf EXCEPT !.copy = m.c, !.rev = Newer(@, m.past) + 1, !.isOld = FALSE]
         ELSE shelf
    [] m.kind = "remove" ->
         IF shelf.copy # 0 /\ m.rev = shelf.rev
         THEN [shelf EXCEPT !.copy = 0, !.isOld = FALSE, !.att = IF EndsAttempt THEN @ + 1 ELSE @]
         ELSE shelf

\* The shelf answers that there is nothing to remove; that is as good as done.
AnswerTo(m) ==
  CASE m.kind = "start" -> <<"done", After(m).run, 0>>
    [] m.kind = "stop" -> <<IF m.run = shelf.run THEN "done" ELSE "changed", 0, 0>>
    [] m.kind \in {"begin", "save"} /\ (~shelf.open \/ m.run # shelf.run) ->
         <<"stopped", 0, 0>>
    [] m.kind = "begin" -> <<"done", shelf.att + 1, shelf.rev>>
    [] m.kind = "save" -> <<IF SaveFits(m) THEN "done" ELSE "changed", 0, After(m).rev>>
    [] m.kind = "remove" ->
         <<IF shelf.copy = 0 \/ m.rev = shelf.rev THEN "done" ELSE "changed", 0, 0>>

Deliver(m) ==
  /\ shelf' = After(m) /\ net' = net \ {m}
  /\ job' = IF m.live THEN [job EXCEPT !.waits = FALSE, !.ans = AnswerTo(m)] ELSE job
  /\ UNCHANGED <<source, disk, other, left>>

\* Asking which shelves are open changes nothing, so it is one step here.
Nothing == <<net, shelf, source, other, left>>
Forget == there' = "no" /\ at' = 0 /\ run' = 0 /\ UNCHANGED ask
StartOver(state) ==
  /\ phase' = state
  /\ IF state = "off" THEN Forget ELSE NewStart /\ UNCHANGED <<run, there, at>>
Settle == job' = Idle /\ UNCHANGED Nothing
Answered(st) == job.st = st /\ job.ans # <<>>

Start ==
  /\ phase \in {"starting", "stopping"} /\ ~ask.known /\ job = Idle
  /\ Send("starting", "start", 0, 0, ask.id, 0)
  /\ UNCHANGED <<disk, shelf, source, other, left>>

Started ==
  /\ Answered("starting") /\ Settle
  /\ phase' = IF phase = "starting" THEN "on" ELSE phase
  /\ run' = job.ans[2] /\ ask' = [ask EXCEPT !.known = TRUE] /\ at' = 0
  /\ UNCHANGED there

Stop ==
  /\ phase = "stopping" /\ ask.known /\ job = Idle
  /\ phase' = AfterOff(shelf)
  /\ IF phase' = "off"
     THEN Forget /\ UNCHANGED <<job, Nothing>>
     ELSE /\ Send("stopping", "stop", shelf.run, 0, 0, 0)
          /\ UNCHANGED <<run, ask, there, at, shelf, source, other, left>>

Stopped ==
  /\ Answered("stopping") /\ Settle
  /\ IF job.ans[1] = "done" THEN phase' = "off" /\ Forget ELSE UNCHANGED disk

Refused ==
  /\ job.ans # <<>> /\ job.ans[1] = "stopped" /\ Settle
  /\ StartOver(AfterRefusal)

Copy ==
  /\ phase = "on" /\ job = Idle /\ keep /\ at # src
  /\ there' = BeforeSending
  /\ Send("copying", "begin", run, 0, 0, src)
  /\ UNCHANGED <<phase, run, ask, at, shelf, source, other, left>>

Save ==
  /\ Answered("copying") /\ job.ans[1] = "done"
  /\ IF AlreadySays(job.c) /\ NotOlder
     THEN Settle /\ at' = job.c /\ UNCHANGED <<phase, run, ask, there>>
     ELSE /\ Send("saving", "save", run, job.ans[2], job.ans[3], job.c)
          /\ UNCHANGED <<disk, shelf, source, other, left>>

Saved ==
  /\ Answered("saving") /\ job.ans[1] # "stopped" /\ Settle
  /\ IF job.ans[1] = "done"
     THEN at' = Recorded(job.c) /\ there' = "maybe" /\ UNCHANGED <<phase, run, ask>>
     ELSE UNCHANGED disk

\* The shelf saved it, and the write that says so gets no answer.
SavedSlowly ==
  /\ Answered("saving") /\ job.ans[1] = "done" /\ slow.c = 0 /\ Spend("late")
  /\ slow' = [c |-> job.c, ver |-> ver] /\ job' = Idle
  /\ UNCHANGED <<source, disk, seen, shelf, net, other, ver>>

SlowLands ==
  /\ slow.c # 0 /\ slow' = [c |-> 0, ver |-> 0]
  /\ IF phase = "on" /\ StoreTakes(slow)
     THEN at' = slow.c /\ there' = "maybe" /\ ver' = ver + 1
     ELSE UNCHANGED <<at, there, ver>>
  /\ UNCHANGED <<phase, run, ask, seen, source, job, shelf, net, other, left>>

Remove ==
  /\ phase = "on" /\ job = Idle /\ ~keep /\ there # "no"
  /\ there' = "leaving" /\ at' = 0
  /\ IF FencesRemoval
     THEN Send("leaving", "begin", run, 0, 0, 0)
     ELSE Send("removing", "remove", run, 0, shelf.rev, 0)
  /\ UNCHANGED <<phase, run, ask, shelf, source, other, left>>

Fenced ==
  /\ Answered("leaving") /\ job.ans[1] = "done"
  /\ Send("removing", "remove", run, job.ans[2], job.ans[3], 0)
  /\ UNCHANGED <<disk, shelf, source, other, left>>

Removed ==
  /\ Answered("removing") /\ Settle
  /\ IF job.ans[1] = "done" THEN there' = "no" ELSE UNCHANGED there
  /\ UNCHANGED <<phase, run, ask, at>>

\* At start and now and then: is the shelf still open, and is the entry there?
Compare ==
  /\ phase = "on" /\ job = Idle /\ (~shelf.open \/ shelf.run # run \/ MissingOrOld \/ NotKnown)
  /\ IF shelf.open /\ shelf.run = run
     THEN at' = 0 /\ there' = (IF NotKnown THEN "maybe" ELSE there)
          /\ UNCHANGED <<phase, run, ask>>
     ELSE StartOver(AfterRefusal)
  /\ UNCHANGED <<job, Nothing>>

Work ==
  Start \/ Started \/ Stop \/ Stopped \/ Refused \/ Copy \/ Save \/ Saved
  \/ Remove \/ Fenced \/ Removed \/ Compare

World ==
  Revise \/ Toggle \/ TurnOn \/ TurnOff \/ StopElsewhere \/ SealAgain \/ Fade
  \/ Restore \/ Crash
  \/ \E m \in net : Lose(m)

\* Each beginning writes the item, also when it says the same as before.
WrittenAgain ==
  \/ <<run', there', at'>> # <<run, there, at>>
  \/ job = Idle /\ job'.st \in {"copying", "leaving"}
\* What the publisher saved, or found on the shelf when it began.
Sees == IF Fades + Restores = 0 THEN seen
        ELSE IF job.st \in {"copying", "saving"} /\ job.ans # <<>> /\ job.ans[1] = "done"
                /\ job'.st \in {"idle", "saving"}
        THEN Newer(seen, job.ans[3]) ELSE seen
Others == Work \/ World \/ GiveUp \/ \E m \in net : Deliver(m)

Next ==
  \/ /\ Others /\ UNCHANGED slow /\ seen' = Sees
     /\ ver' = IF LateWrites = 0 \/ ~WrittenAgain THEN ver
               ELSE IF there' = "no" THEN AfterGone(ver + 1) ELSE ver + 1
  \/ SavedSlowly \/ SlowLands

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Work /\ Next) /\ WF_vars(GiveUp /\ Next)
  /\ WF_vars((\E m \in net : Deliver(m)) /\ Next)

\* Once publishing is off, there is no entry, whatever arrives late.
NothingAfterOff == phase = "off" => shelf.copy = 0

\* What the publisher calls published is what the shelf holds, unless the shelf
\* itself lost it. Then the next comparison finds that out.
PublishedIsThere ==
  (phase = "on" /\ at = src /\ ~other /\ shelf.faded <= shelf.copy) => shelf.copy = src

\* The publisher never loses sight of an entry it may have made. After the shelf
\* lost one, a late save may still bring it back, and a comparison finds it.
NoneForgotten ==
  (phase = "on" /\ there = "no" /\ shelf.faded = 0) => shelf.copy = 0

\* A run stopped from another device doesn't come back by itself.
StoppedElsewhereStays == other => shelf.copy = 0

Settled ==
  \/ phase = "off" /\ shelf.copy = 0
  \/ phase = "on" /\ keep /\ at = src /\ shelf.copy = src
  \/ phase = "on" /\ ~keep /\ there = "no" /\ shelf.copy = 0

\* When changes and failures end, the entry says what the source says. A broken
\* rule above is left to its own name, since TLC reports this one without one.
CatchesUp == <>[](Settled \/ ~PublishedIsThere \/ ~NoneForgotten)
====
