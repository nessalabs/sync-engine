---- MODULE SharedLog ----
\* One shared log. Many people change it at once through one session, the only
\* writer. The host adds facts of its own to a write: here that a saved version
\* is owed at that place. An agent's edit is asked under one request id and may
\* be asked again after its answer was lost.
\*
\* The text is the set of changes merged so far: a merge that commutes gives
\* every holder of the same set the same text. "seed" is the first text.
\*
\* The session's memory is lost on a crash. Each write to the log is saved or
\* not, as a whole. One the session gave up on may still land later: `flight`
\* holds every write not yet landed or dropped, whichever session sent it.
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANT MaxGen

People == {"p1", "p2"}
Typed(p) == IF p = "p1" THEN "t1" ELSE "t2"
None == [kind |-> "none"]
NoCopy == [through |-> 0, adds |-> {}]

VARIABLES log, copy, receipt, owed, made, dropped, owner, flight,
          gen, open, mem, texts, write, agent, conn, have, acked, access, asked,
          told, late
vars == <<log, copy, receipt, owed, made, dropped, owner, flight, gen, open, mem,
          texts, write, agent, conn, have, acked, access, asked, told, late>>

\* log: every change in saved order; the store keeps only those after
\*   copy.through, and copy.adds for the ones before.
\* receipt: the place the agent's request was saved at, 0 for none.
\* owed: places of versions the host still has to make. made: those it made,
\*   each [at, text]. dropped: the tombstone of a removed log.
\* owner: the session that claimed the log last.
\* gen, open, mem, write: the session: its number, whether it is open, what it
\*   merged, its one write on the way. texts: the text at each place still owed,
\*   [at, text], which the host took while the session read the log or saved.
\* agent: idle, asked, answered.
\* conn[p]: the session p is connected to, 0 for none. have[p]: the changes in
\*   p's window. acked[p]: those p was told are saved.
\* asked: people whose access was asked for a change, with the answer yes.
\* told: the session was told that p2's access ended.
\* late: a change was taken from a person without a yes for it.
stored == <<log, copy, receipt, owed, dropped, owner>>
session == <<gen, open, mem, texts, write>>
members == <<conn, have, acked, access, asked, told, late>>

Range(s) == {s[i] : i \in 1..Len(s)}
Logged == Range(log)
\* What the store can still say about a place, or about the end.
Kept(n) == copy.adds \cup {log[i] : i \in {j \in 1..Len(log) : copy.through < j /\ j <= n}}
Text(n) == {log[i] : i \in 1..n}

Init ==
  /\ log = <<>> /\ copy = NoCopy /\ receipt = 0 /\ owed = {} /\ made = {}
  /\ dropped = FALSE /\ owner = 0 /\ flight = {}
  /\ gen = 0 /\ open = FALSE /\ mem = {} /\ write = None /\ agent = "idle"
  /\ texts = {} /\ asked = {}
  /\ conn = [p \in People |-> 0] /\ have = [p \in People |-> {}]
  /\ acked = [p \in People |-> {}] /\ access = [p \in People |-> TRUE]
  /\ told = FALSE /\ late = FALSE

\* Everyone connected is told to join again; what they typed stays with them.
Close ==
  /\ open' = FALSE /\ mem' = {} /\ write' = None /\ texts' = {} /\ asked' = {}
  /\ conn' = [p \in People |-> 0]
  /\ UNCHANGED <<gen, have, acked, access, told, late>>

\* ---- The store ----

\* Controls replace these.
Fits(w) == ~dropped /\ w.gen = owner
OwesWithTheChange == TRUE
MayCopy == owed = {}
AskedBefore == receipt # 0
TextAtOpen(n) == Kept(n)
TriedFirst == TRUE
MayTake(p) == p \in asked

Add(w) ==
  /\ log' = Append(log, w.op)
  /\ receipt' = IF w.op = "edit" THEN Len(log) + 1 ELSE receipt
  /\ owed' = IF w.op = "edit" /\ OwesWithTheChange THEN owed \cup {Len(log) + 1} ELSE owed
  /\ UNCHANGED copy

\* A saved copy names the end it was taken at, and the store checks it.
Replace(w) ==
  /\ copy' = [through |-> w.through, adds |-> w.adds]
  /\ UNCHANGED <<log, receipt, owed>>

\* A change of the open session is shown to everyone connected once it is
\* saved, and only then is it acked.
Land ==
  \E w \in flight :
    /\ flight' = flight \ {w}
    /\ IF Fits(w) THEN IF w.kind = "add" THEN Add(w) ELSE Replace(w)
       ELSE UNCHANGED <<log, receipt, owed, copy>>
    /\ IF Fits(w) /\ w = write
       THEN /\ write' = None
            /\ have' = [p \in People |->
                         IF conn[p] = gen THEN have[p] \cup mem ELSE have[p]]
            /\ acked' = [p \in People |->
                          IF conn[p] = gen /\ w.op = Typed(p) THEN {w.op} ELSE acked[p]]
            /\ texts' = IF w.op = "edit" THEN texts \cup {[at |-> Len(log) + 1, text |-> mem]}
                        ELSE texts
       ELSE UNCHANGED <<write, have, acked, texts>>
    /\ UNCHANGED <<made, dropped, owner, gen, open, mem, agent, conn, access, asked, told, late>>

\* ---- The session ----

Ready == open /\ write = None

Send(w) == write' = w /\ flight' = flight \cup {w}
Adds(op, g) == [kind |-> "add", op |-> op, gen |-> g, through |-> 0, adds |-> {}]

\* Opening claims the log and reads it in one step. The host sees each place as
\* it is read, because the text there can't be had later.
Open ==
  /\ ~open /\ gen < MaxGen /\ ~dropped
  /\ gen' = gen + 1 /\ owner' = gen + 1 /\ open' = TRUE
  /\ texts' = {[at |-> n, text |-> TextAtOpen(n)] : n \in owed}
  /\ IF log = <<>>
     THEN Send(Adds("seed", gen + 1)) /\ mem' = {"seed"}
     ELSE write' = None /\ mem' = Kept(Len(log)) /\ UNCHANGED flight
  /\ UNCHANGED <<log, copy, receipt, owed, made, dropped, agent, members>>

\* The store fails, its answer is lost, or the process dies. The session ends,
\* since its memory may be ahead of the log; the write may still land.
Lost ==
  /\ write # None /\ Close
  /\ \/ flight' = flight \ {write}
     \/ flight' = flight
  /\ UNCHANGED <<stored, made, agent>>

Crash ==
  /\ Ready /\ gen < MaxGen /\ Close
  /\ UNCHANGED <<stored, made, flight, agent>>

SaveCopy ==
  /\ Ready /\ MayCopy /\ copy.through < Len(log) /\ Len(log) > 1
  /\ Send([kind |-> "copy", op |-> "none", gen |-> gen, through |-> Len(log), adds |-> mem])
  /\ UNCHANGED <<stored, made, gen, open, mem, texts, agent, members>>

\* ---- The host ----

\* The version is made from the text the host took at its place.
Make ==
  \E v \in texts :
    /\ Ready /\ owed' = owed \ {v.at} /\ texts' = texts \ {v}
    /\ made' = made \cup {v}
    /\ UNCHANGED <<log, copy, receipt, dropped, owner, flight, gen, open, mem, write, agent, members>>

\* The same request asked again is answered by its receipt.
Edit ==
  /\ Ready /\ agent \in {"idle", "asked"} /\ ~AskedBefore /\ Len(log) < 4
  /\ agent' = "asked" /\ Send(Adds("edit", gen)) /\ mem' = mem \cup {"edit"}
  /\ UNCHANGED <<stored, made, gen, open, texts, members>>

\* An edit that is refused is tried on a copy, so it leaves nothing behind.
RefuseEdit ==
  /\ Ready /\ agent \in {"idle", "asked"} /\ ~AskedBefore
  /\ mem' = IF TriedFirst THEN mem ELSE mem \cup {"edit"}
  /\ UNCHANGED <<stored, made, flight, gen, open, texts, write, agent, members>>

Answer ==
  /\ Ready /\ agent = "asked" /\ AskedBefore /\ agent' = "answered"
  /\ UNCHANGED <<stored, made, flight, session, members>>

\* ---- People ----

Join(p) ==
  /\ Ready /\ conn[p] # gen /\ access[p]
  /\ conn' = [conn EXCEPT ![p] = gen]
  /\ have' = [have EXCEPT ![p] = @ \cup mem]
  /\ UNCHANGED <<stored, made, flight, session, agent, acked, access, asked, told, late>>

\* A person types whether connected or not.
Type(p) ==
  /\ "seed" \in have[p] /\ Typed(p) \notin have[p]
  /\ have' = [have EXCEPT ![p] = @ \cup {Typed(p)}]
  /\ UNCHANGED <<stored, made, flight, session, agent, conn, acked, access, asked, told, late>>

HasNews(p) == Ready /\ conn[p] = gen /\ Typed(p) \in have[p] /\ Typed(p) \notin mem

\* Access is asked for every change. It can end right after the answer; that
\* change is still taken, and it is the last one.
Ask(p) ==
  /\ HasNews(p) /\ access[p] /\ p \notin asked /\ asked' = asked \cup {p}
  /\ UNCHANGED <<stored, made, flight, session, agent, conn, have, acked, access, told, late>>

Change(p) ==
  /\ HasNews(p) /\ MayTake(p)
  /\ late' = (late \/ p \notin asked) /\ asked' = asked \ {p}
  /\ Send(Adds(Typed(p), gen)) /\ mem' = mem \cup {Typed(p)}
  /\ UNCHANGED <<stored, made, gen, open, texts, agent, conn, have, acked, access, told>>

\* Access ends at its owner first. The session hears of it later, or asks again
\* after a while, and closes the person's connection.
EndAccess ==
  /\ access["p2"] /\ access' = [access EXCEPT !["p2"] = FALSE]
  /\ UNCHANGED <<stored, made, flight, session, agent, conn, have, acked, asked, told, late>>

Told ==
  /\ ~access["p2"] /\ ~told /\ told' = TRUE
  /\ conn' = [conn EXCEPT !["p2"] = 0] /\ asked' = asked \ {"p2"}
  /\ UNCHANGED <<stored, made, flight, session, agent, have, acked, access, late>>

\* The log is removed and leaves a tombstone.
Drop ==
  /\ ~dropped /\ dropped' = TRUE /\ Close
  /\ log' = <<>> /\ copy' = NoCopy /\ receipt' = 0 /\ owed' = {}
  /\ UNCHANGED <<owner, made, flight, agent>>

Next ==
  \/ Land \/ Lost \/ Open \/ Crash \/ SaveCopy \/ Make \/ Edit \/ RefuseEdit \/ Answer
  \/ EndAccess \/ Told \/ Drop
  \/ \E p \in People : Join(p) \/ Type(p) \/ Ask(p) \/ Change(p)

Spec == Init /\ [][Next]_vars

\* ---- Rules ----

\* What a person was told is saved is in the log.
SavedIsKept == dropped \/ \A p \in People : acked[p] \subseteq Logged

\* Nobody is shown a change the log could still lose.
ShownIsKept == dropped \/ \A p \in People : have[p] \ {Typed(p)} \subseteq Logged

\* With no write on its way the session holds exactly what is saved, and so
\* does every connected window that has nothing of its own left to save.
EndsTheSame ==
  (Ready /\ ~dropped) =>
    /\ mem = Logged
    /\ \A p \in People : (conn[p] = gen /\ have[p] \subseteq Logged) => have[p] = Logged

\* Each change is in the log at most once, however often it was asked.
SavedOnce ==
  \A i, j \in 1..Len(log) : log[i] = log[j] => i = j

\* Each change taken had a yes of its own, and once the session was told that
\* access ended they are not connected. Until then they may be shown changes.
NothingAfterAccessEnds == ~late /\ (told => conn["p2"] = 0)

GoneStaysGone == dropped => log = <<>> /\ copy = NoCopy /\ receipt = 0 /\ owed = {}

\* A saved copy is exactly the changes it stands for.
CopyIsExact == copy.adds = Text(copy.through)

\* The host's facts are saved with the change or not at all.
FactsWithTheChange ==
  (~dropped /\ "edit" \in Logged) =>
    /\ receipt # 0 /\ log[receipt] = "edit"
    /\ receipt \in owed \/ \E v \in made : v.at = receipt

\* A version is the text at its place, also after a saved copy or a restart, and
\* an open session has the text of every version still owed.
OwedCanBeMade ==
  dropped \/ /\ \A v \in made : v.text = Text(v.at)
             /\ Ready => owed = {v.at : v \in texts}
====
