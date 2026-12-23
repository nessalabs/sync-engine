------------------------------- MODULE Outbox -------------------------------
EXTENDS Naturals, Sequences
CONSTANTS Windows, Changes, MaxForgets, DiskFails, Bad, Blind, LooksAgain

VARIABLES at, made, mem, out, taken, known, trouble, fenced, write, seen, pass,
          disk, epoch, had, asides, kept, shown, gone, early
vars == <<at, made, mem, out, taken, known, trouble, fenced, write, seen, pass,
          disk, epoch, had, asides, kept, shown, gone, early>>

\* Windows are opened in order and never come back: a new one is a new maker.
\* Blind: windows can't see each other, so each counts all others as gone.
\* LooksAgain: an open window looks for what is left once more.
\* at: "unborn", "looking" for what windows that are gone left, "open", looking
\*   "again" or "dead". It writes nothing before it looked once.
\* made: how many changes were made. by: who made each. mem: a window's unsent
\*   changes in order. asides: its refused ones. out: how many at the front of
\*   mem are out. taken: up to the last of mem that was taken over. known: what it knows to be on disk. trouble: the disk refused
\*   the last write. fenced: windows that were taken over. write: the write on its
\*   way. It may land after the window died. seen: the rows it found
\*   that windows that are gone have. pass: the scope's number when it looked.
\* disk: the rows in the order they were put, [id, by, pass]. epoch: the scope's
\*   number. had: what the service has, in the order it arrived.
\* kept: changes a window was told are on disk. shown: refused changes the
\*   person saw. gone: changes that were forgotten. early: a change went out
\*   that was not on disk, with no word of trouble.

None == [do |-> "none", ids |-> <<>>]
Ids(s) == {s[i] : i \in 1..Len(s)}
Rows == {disk[i] : i \in 1..Len(disk)}
OnDisk == {r.id : r \in Rows}
Keep(s, Test(_)) == SelectSeq(s, Test)
Front(s, n) == SubSeq(s, 1, n)
Rest(s, n) == SubSeq(s, n + 1, Len(s))
Alive(w) == at[w] \in {"looking", "open", "again"}
Max(a, b) == IF a > b THEN a ELSE b

\* What each side checks. The controls take one away.
IsGone(w, v) == v # w /\ (at[v] = "dead" \/ Blind)
By(rows, v) == {r.id : r \in {q \in rows : q.by = v}}
MayTake(w) == \A v \in {r.by : r \in Ids(seen[w])} : By(Rows, v) = By(Ids(seen[w]), v)
Place(w) == Max(taken[w], out[w])
MayPut(w) == w \notin fenced
IsCurrent(w) == pass[w] = epoch
MaySend(w, id) == id \in known[w] \/ trouble[w]
MayClear(w, id) == id \notin Ids(mem[w]) \cup Ids(asides[w])
Found(w) == Keep(disk, LAMBDA r : IsGone(w, r.by))
Missing(w) == Keep(asides[w] \o mem[w], LAMBDA id : id \notin known[w])

Init ==
  /\ at = [w \in Windows |-> "unborn"] /\ made = <<>>
  /\ mem = [w \in Windows |-> <<>>] /\ asides = [w \in Windows |-> <<>>]
  /\ out = [w \in Windows |-> 0] /\ taken = [w \in Windows |-> 0] /\ known = [w \in Windows |-> {}]
  /\ trouble = [w \in Windows |-> FALSE] /\ fenced = {}
  /\ write = [w \in Windows |-> None]
  /\ seen = [w \in Windows |-> <<>>] /\ pass = [w \in Windows |-> 0]
  /\ disk = <<>> /\ epoch = 0 /\ had = <<>>
  /\ kept = {} /\ shown = {} /\ gone = {} /\ early = FALSE

Open(w) ==
  /\ at[w] = "unborn" /\ \A v \in Windows : v < w => at[v] # "unborn"
  /\ at' = [at EXCEPT ![w] = "looking"]
  /\ seen' = [seen EXCEPT ![w] = Found(w)]
  /\ pass' = [pass EXCEPT ![w] = epoch]
  /\ UNCHANGED <<fenced, made, mem, out, taken, known, trouble, write, disk, epoch, had, asides,
                 kept, shown, gone, early>>

LookAgain(w) ==
  /\ LooksAgain /\ at[w] = "open" /\ Found(w) # <<>>
  /\ at' = [at EXCEPT ![w] = "again"] /\ seen' = [seen EXCEPT ![w] = Found(w)]
  /\ UNCHANGED <<fenced, made, mem, out, taken, known, trouble, write, pass, disk, epoch, had,
                 asides, kept, shown, gone, early>>

\* All that it found, in one call to the disk. If a write landed since, it looks again.
Take(w) ==
  /\ at[w] \in {"looking", "again"}
  /\ IF IsCurrent(w) /\ ~MayTake(w)
     THEN /\ seen' = [seen EXCEPT ![w] = Found(w)]
          /\ UNCHANGED <<at, mem, taken, known, fenced, disk, kept>>
     ELSE LET ids == IF IsCurrent(w) THEN [i \in 1..Len(seen[w]) |-> seen[w][i].id] ELSE <<>>
              held == Ids(mem[w]) \cup Ids(asides[w]) \cup known[w]
              left == Keep(ids, LAMBDA id : id \notin held)
          IN /\ at' = [at EXCEPT ![w] = "open"]
             /\ seen' = [seen EXCEPT ![w] = <<>>]
             /\ disk' = [i \in 1..Len(disk) |->
                  IF disk[i].id \in Ids(ids) THEN [disk[i] EXCEPT !.by = w] ELSE disk[i]]
             /\ mem' = [mem EXCEPT ![w] =
                  Front(@, Place(w)) \o left \o Rest(@, Place(w))]
             /\ taken' = [taken EXCEPT ![w] = IF left = <<>> THEN @ ELSE Place(w) + Len(left)]
             /\ known' = [known EXCEPT ![w] = @ \cup Ids(ids)]
             /\ kept' = kept \cup Ids(ids)
             /\ fenced' = fenced \cup {r.by : r \in {q \in Ids(seen[w]) : q.id \in Ids(ids)}}
  /\ UNCHANGED <<made, out, trouble, write, pass, epoch, had, asides, shown, gone, early>>

Make(w) ==
  /\ Alive(w) /\ Len(made) < Changes
  /\ made' = Append(made, w)
  /\ mem' = [mem EXCEPT ![w] = Append(@, Len(made'))]
  /\ UNCHANGED <<fenced, at, out, taken, known, trouble, write, seen, pass, disk, epoch, had,
                 asides, kept, shown, gone, early>>

\* Clearing first. All that is missing goes in one write.
Begin(w) ==
  /\ at[w] \in {"open", "again"} /\ write[w] = None
  /\ LET clear == {id \in known[w] : MayClear(w, id)}
     IN IF clear # {}
        THEN write' = [write EXCEPT ![w] = [do |-> "clear",
               ids |-> Keep([i \in 1..Len(made) |-> i], LAMBDA id : id \in clear)]]
        ELSE /\ Missing(w) # <<>>
             /\ write' = [write EXCEPT ![w] = [do |-> "put", ids |-> Missing(w)]]
  /\ UNCHANGED <<fenced, at, made, mem, taken, out, known, trouble, seen, pass, disk, epoch, had,
                 asides, kept, shown, gone, early>>

Land(w) ==
  /\ write[w].do \in {"put", "clear"}
  /\ LET ids == write[w].ids
         news == Keep(ids, LAMBDA id : id \notin OnDisk)
     IN IF ~IsCurrent(w)
        THEN /\ write' = [write EXCEPT ![w] = [None EXCEPT !.do = "over"]]
             /\ UNCHANGED disk
        ELSE IF write[w].do = "put" /\ ~MayPut(w)
        THEN /\ write' = [write EXCEPT ![w] = [None EXCEPT !.do = "taken"]]
             /\ UNCHANGED disk
        ELSE /\ write' = [write EXCEPT ![w].do = IF @ = "put" THEN "is put" ELSE "is clear"]
             /\ disk' = IF write[w].do = "put"
                  THEN disk \o [i \in 1..Len(news) |-> [id |-> news[i], by |-> w, pass |-> pass[w]]]
                  ELSE Keep(disk, LAMBDA r : r.id \notin Ids(ids))
  /\ UNCHANGED <<fenced, at, made, mem, taken, out, known, trouble, seen, pass, epoch, had, asides,
                 kept, shown, gone, early>>

\* A window that was taken over but lives goes on under a new name. Its old one has
\* nothing on disk or on its way by then, so here it keeps the name.
Told(w) ==
  /\ Alive(w) /\ write[w].do \in {"is put", "is clear", "taken", "over"}
  /\ LET ids == Ids(write[w].ids) IN
     CASE write[w].do = "is put" ->
            /\ known' = [known EXCEPT ![w] = @ \cup ids]
            /\ kept' = kept \cup ids
            /\ trouble' = [trouble EXCEPT ![w] = FALSE]
            /\ UNCHANGED <<mem, out, taken, asides, gone>>
       [] write[w].do = "is clear" ->
            /\ known' = [known EXCEPT ![w] = @ \ ids]
            /\ UNCHANGED <<kept, trouble, mem, out, taken, asides, gone>>
       [] write[w].do = "taken" ->
            /\ UNCHANGED <<known, kept, trouble, mem, out, taken, asides, gone>>
       [] OTHER ->
            /\ gone' = gone \cup Ids(mem[w]) \cup Ids(asides[w])
            /\ mem' = [mem EXCEPT ![w] = <<>>] /\ asides' = [asides EXCEPT ![w] = <<>>]
            /\ known' = [known EXCEPT ![w] = {}] /\ out' = [out EXCEPT ![w] = 0]
            /\ taken' = [taken EXCEPT ![w] = 0]
            /\ UNCHANGED <<kept, trouble>>
  /\ fenced' = IF write[w].do = "taken" THEN fenced \ {w} ELSE fenced
  /\ write' = [write EXCEPT ![w] = None]
  /\ UNCHANGED <<at, made, seen, pass, disk, epoch, had, shown, early>>

Fail(w) ==
  /\ DiskFails /\ Alive(w) /\ write[w].do \in {"put", "clear"}
  /\ write' = [write EXCEPT ![w] = None] /\ trouble' = [trouble EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<fenced, at, made, mem, taken, out, known, seen, pass, disk, epoch, had, asides,
                 kept, shown, gone, early>>

Send(w) ==
  /\ Alive(w) /\ out[w] = 0
  /\ \E n \in 1..Len(mem[w]) :
       /\ \A i \in 1..n : MaySend(w, mem[w][i])
       /\ out' = [out EXCEPT ![w] = n]
       /\ early' = (early \/ (~trouble[w] /\ ~(Ids(Front(mem[w], n)) \subseteq OnDisk
                              \cup gone \cup Ids(had) \cup shown)))
  /\ UNCHANGED <<fenced, at, made, mem, taken, known, trouble, write, seen, pass, disk, epoch, had,
                 asides, kept, shown, gone>>

Arrive(w) ==
  /\ out[w] > 0
  /\ LET ids == Front(mem[w], out[w]) IN
       /\ Ids(ids) \cap Bad = {}
       /\ had' = had \o Keep(ids, LAMBDA id : id \notin Ids(had))
       /\ had' # had
  /\ UNCHANGED <<fenced, at, made, mem, taken, out, known, trouble, write, seen, pass, disk, epoch,
                 asides, kept, shown, gone, early>>

Answer(w) ==
  /\ Alive(w) /\ out[w] > 0 /\ Ids(Front(mem[w], out[w])) \subseteq Ids(had)
  /\ mem' = [mem EXCEPT ![w] = Rest(@, out[w])] /\ out' = [out EXCEPT ![w] = 0]
  /\ taken' = [taken EXCEPT ![w] = Max(@, out[w]) - out[w]]
  /\ UNCHANGED <<fenced, at, made, known, trouble, write, seen, pass, disk, epoch, had, asides,
                 kept, shown, gone, early>>

NoAnswer(w) ==
  /\ Alive(w) /\ out[w] > 0 /\ out' = [out EXCEPT ![w] = 0]
  /\ UNCHANGED <<fenced, at, made, mem, taken, known, trouble, write, seen, pass, disk, epoch, had,
                 asides, kept, shown, gone, early>>

\* The host sends changes one by one to find the one that is refused.
Refuse(w) ==
  /\ Alive(w) /\ out[w] = 1 /\ mem[w][1] \in Bad
  /\ asides' = [asides EXCEPT ![w] = Append(@, mem[w][1])]
  /\ mem' = [mem EXCEPT ![w] = Tail(@)] /\ out' = [out EXCEPT ![w] = 0]
  /\ taken' = [taken EXCEPT ![w] = Max(@, 1) - 1]
  /\ UNCHANGED <<fenced, at, made, known, trouble, write, seen, pass, disk, epoch, had, kept,
                 shown, gone, early>>

Show(w) ==
  /\ Alive(w) /\ asides[w] # <<>>
  /\ shown' = shown \cup Ids(asides[w]) /\ asides' = [asides EXCEPT ![w] = <<>>]
  /\ UNCHANGED <<fenced, at, made, mem, taken, out, known, trouble, write, seen, pass, disk, epoch,
                 had, kept, gone, early>>

Die(w) ==
  /\ Alive(w) /\ \E v \in Windows : v > w
  /\ at' = [at EXCEPT ![w] = "dead"]
  /\ mem' = [mem EXCEPT ![w] = <<>>] /\ asides' = [asides EXCEPT ![w] = <<>>]
  /\ out' = [out EXCEPT ![w] = 0] /\ taken' = [taken EXCEPT ![w] = 0]
  /\ known' = [known EXCEPT ![w] = {}]
  /\ seen' = [seen EXCEPT ![w] = <<>>] /\ trouble' = [trouble EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<fenced, made, write, pass, disk, epoch, had, kept, shown, gone, early>>

Forget ==
  /\ epoch < MaxForgets /\ epoch' = epoch + 1
  /\ gone' = gone \cup OnDisk /\ disk' = <<>>
  /\ UNCHANGED <<fenced, at, made, mem, taken, out, known, trouble, write, seen, pass, had, asides,
                 kept, shown, early>>

Next == Forget \/ \E w \in Windows :
  \/ Open(w) \/ LookAgain(w) \/ Take(w) \/ Make(w) \/ Begin(w) \/ Land(w) \/ Told(w) \/ Fail(w)
  \/ Send(w) \/ Arrive(w) \/ Answer(w) \/ NoAnswer(w) \/ Refuse(w) \/ Show(w) \/ Die(w)

Spec == Init /\ [][Next]_vars

\* ---- Rules ----

\* What was reported as kept arrived, is on disk, was shown, or was forgotten.
KeptIsSafe == kept \subseteq Ids(had) \cup OnDisk \cup shown \cup gone

DiskFirst == ~early

\* What one window made arrives in that order.
InOrder == \A i, j \in 1..Len(had) :
  i < j /\ made[had[i]] = made[had[j]] => had[i] < had[j]

\* Only where windows see each other.
OneHolder == ~Blind => \A v, w \in Windows :
  v # w => Ids(mem[v] \o asides[v]) \cap Ids(mem[w] \o asides[w]) = {}

\* Nothing from before the scope was forgotten is on disk.
ForgottenStaysGone == \A r \in Rows : r.pass = epoch

\* With nothing left to write, a window's rows are what it holds. A dead window's
\* last clearing may still take one away that arrived or was shown.
DiskAgrees == ~Blind => \A w \in Windows :
  at[w] = "open" /\ write[w] = None /\ IsCurrent(w) /\ Missing(w) = <<>>
    /\ ~(\E id \in known[w] : MayClear(w, id))
  => LET rows == {r.id : r \in {q \in Rows : q.by = w}}
         held == Ids(mem[w]) \cup Ids(asides[w])
     IN rows \subseteq held /\ held \ (Ids(had) \cup shown) \subseteq rows
=============================================================================
