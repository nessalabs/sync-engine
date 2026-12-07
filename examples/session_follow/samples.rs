//! Same-process monotonic source-commit/SQLite-apply timing across real sockets.
use super::*;
use nessa_sync::replication::{
    application::RecordReadView,
    domain::{Page, PageRequest, SourceHead},
    infrastructure::session::{
        serve_live_record_session, CapabilityRecordSession, LiveRecordWait, RecordOperation,
        RecordOperationAuthorizer,
    },
};
use std::io::BufRead;
use std::sync::mpsc;

impl RecordOperationAuthorizer for Policy {
    fn authorize_operation(&mut self, scope: &Scope, _: RecordOperation) -> Access {
        self.authorize(scope)
    }
}

type Armed = Arc<Mutex<Option<mpsc::Sender<()>>>>;

struct ObservedView {
    source: SqliteReferenceSource,
    armed: Armed,
}

impl RecordSource for ObservedView {
    fn head(&mut self, scope: &Scope) -> Result<u64, SourceError> {
        self.source.head(scope)
    }
    fn page(&mut self, request: &PageRequest) -> Result<Page, SourceError> {
        self.source.page(request)
    }
}

impl RecordReadView for ObservedView {
    fn view_head(&mut self, scope: &Scope) -> Result<SourceHead, SourceError> {
        let head = self.source.view_head(scope)?;
        if let Some(sender) = self.armed.lock().unwrap().take() {
            let _ = sender.send(());
        }
        Ok(head)
    }
}

struct SampleStore {
    inner: SqliteReplicaStore,
    applied: Option<(Instant, u64)>,
}

impl ReplicaStore for SampleStore {
    fn load(&mut self, scope: &Scope) -> Result<Option<Checkpoint>, StoreError> {
        self.inner.load(scope)
    }

    fn apply(&mut self, plan: CommitPlan) -> Result<(), StoreError> {
        self.inner.apply(plan)?;
        self.applied = Some((Instant::now(), now()));
        Ok(())
    }
}

fn record(workload: &str, position: usize) -> (Id, Vec<u8>) {
    if workload == "batch" {
        return fact(position);
    }
    (id(&format!("small-{position}")), vec![b's'; 256])
}

enum Receiver {
    Baseline(Box<Ports>),
    Live(CapabilityRecordSession<TcpSessionIo>),
}

impl Receiver {
    fn connect(mode: &str, addr: SocketAddrV4) -> Result<Self, Error> {
        if mode == "freshness" {
            return Ok(Self::Baseline(Box::new(Ports::connect(mode, addr)?)));
        }
        let socket = dial(addr, b"dev-read-secret")?;
        socket.set_read_timeout(Some(Duration::from_secs(12)))?;
        let io = TcpSessionIo::new(socket)?;
        Ok(Self::Live(
            CapabilityRecordSession::connect(io, scope(), limits(), CapabilitySupport::current())
                .map_err(error)?,
        ))
    }

    fn read(&mut self, store: &mut SampleStore) -> Result<u64, Error> {
        match self {
            Self::Baseline(ports) => ports.catch_up(store),
            Self::Live(session) => {
                let (mut auth, mut source) = session.live_parts();
                Ok(
                    begin_pass_with_page(&scope(), budget(), &mut auth, &mut source, store)
                        .map_err(error)?
                        .position(),
                )
            }
        }
    }

    fn close(&self) -> Result<(), Error> {
        match self {
            Self::Baseline(ports) => ports.close(),
            Self::Live(session) => session.close().map_err(error).map_err(Into::into),
        }
    }
}

fn guardrails(
    mode: &str,
    addr: SocketAddrV4,
    origin: &mut SqliteReferenceSource,
    path: &Path,
    count: usize,
) -> Result<(), Error> {
    for offset in 0..count {
        let (name, body) = record("small", offset + 1);
        origin.append(&name, &body).map_err(error)?;
        let start = Instant::now();
        let wall = now();
        let mut store = SampleStore {
            inner: SqliteReplicaStore::open(path)?,
            applied: None,
        };
        let mut receiver = Receiver::connect(mode, addr)?;
        let head = receiver.read(&mut store)?;
        let (apply, end) = store.applied.ok_or("resume did not apply")?;
        if head != offset as u64 + 1 {
            return Err("wrong resumed position".into());
        }
        let phase = if offset == 0 { "cold" } else { "reconnect" };
        println!(
            "{phase} {head} {} {wall} {end}",
            apply.duration_since(start).as_nanos()
        );
        if offset == 0 {
            let idle = Duration::from_secs(12);
            let start = Instant::now();
            let wall = now();
            while start.elapsed() < idle {
                if let Receiver::Baseline(ports) = &receiver {
                    if ports.wait(Duration::from_secs(2))? != "fallback" {
                        return Err("unexpected idle hint".into());
                    }
                }
                if receiver.read(&mut store)? != head {
                    return Err("idle checkpoint moved".into());
                }
            }
            println!(
                "idle {head} {} {wall} {}",
                idle.as_nanos(),
                wall + idle.as_nanos() as u64
            );
        }
        receiver.close()?;
    }
    Ok(())
}

pub(super) fn run(mode: &str, dir: &Path, workload: &str, count: usize) -> Result<(), Error> {
    if !matches!(mode, "live" | "freshness")
        || !matches!(workload, "batch" | "small" | "guards")
        || count == 0
    {
        return Err("invalid sample workload".into());
    }
    let step = if workload == "batch" { 7 } else { 1 };
    let path = dir.join("source.db");
    let mut origin = source(&path)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    println!("{}", listener.local_addr()?.port());
    io::stdout().flush()?;
    let route = io::stdin().lock().lines().next().ok_or("missing route")??;
    let addr = address(&route)?;
    let signal = HintSignal::new();
    let wake = signal.clone();
    let live = mode == "live";
    let armed = Armed::default();
    let witness = armed.clone();
    let episodes = if workload == "guards" { count } else { 1 };
    let server = thread::spawn(move || -> Result<(), String> {
        for session in 1..=episodes as u64 {
            let (mut socket, _) = listener.accept().map_err(|e| e.to_string())?;
            setup(&socket).map_err(|e| e.to_string())?;
            if authenticate(&mut socket).map_err(|e| e.to_string())? != 1 {
                return Err("expected reader".into());
            }
            let mut io = TcpSessionIo::new(socket).map_err(|e| e.to_string())?;
            let source_path = path.clone();
            let factory =
                move |_: &Scope| source(&source_path).map_err(|_| SourceError::Unavailable);
            if live {
                let wait = LiveRecordWait::new(
                    wake.clone(),
                    Duration::from_secs(2),
                    Duration::from_secs(6),
                )
                .map_err(|e| format!("{e:?}"))?;
                serve_live_record_session(
                    &mut io,
                    session,
                    limits(),
                    &mut Policy,
                    &mut Policy,
                    |scope| {
                        Ok(ObservedView {
                            source: factory(scope)?,
                            armed: witness.clone(),
                        })
                    },
                    &wait,
                )
                .map_err(|e| format!("{e:?}"))?;
            } else {
                serve_capability_follow_record_session(
                    io,
                    session,
                    limits(),
                    Policy,
                    factory,
                    wake.clone(),
                )
                .map_err(|e| format!("{e:?}"))?;
            }
        }
        Ok(())
    });
    let cache = dir.join("cache.db");
    let mut store = SampleStore {
        inner: SqliteReplicaStore::open(&cache)?,
        applied: None,
    };
    if workload == "guards" {
        guardrails(mode, addr, &mut origin, &cache, count)?;
        server.join().map_err(|_| "fixture server panicked")??;
        return Ok(());
    }
    let mut receiver = Receiver::connect(mode, addr)?;
    if let Receiver::Baseline(ports) = &mut receiver {
        ports.catch_up(&mut store)?;
    }
    let mut previous_apply = None;
    for sample in 0..count {
        store.applied = None;
        let mut produce = || -> io::Result<(Instant, u64)> {
            for position in sample * step + 1..=(sample + 1) * step {
                let (name, body) = record(workload, position);
                origin.append(&name, &body).map_err(error)?;
            }
            let stamp = (Instant::now(), now());
            signal.notify().map_err(error)?;
            Ok(stamp)
        };
        let (head, (commit, commit_wall)) = if let Receiver::Live(session) = &receiver {
            let (sender, ready) = mpsc::channel();
            *armed.lock().unwrap() = Some(sender);
            let (head, stamp) = thread::scope(|threads| -> Result<_, Error> {
                let producer = threads.spawn(move || -> io::Result<_> {
                    ready.recv_timeout(Duration::from_secs(15)).map_err(error)?;
                    produce()
                });
                let (mut auth, mut source) = session.live_parts();
                let page =
                    begin_pass_with_page(&scope(), budget(), &mut auth, &mut source, &mut store);
                Ok((
                    page.map_err(error)?.position(),
                    producer.join().map_err(|_| "producer panicked")??,
                ))
            })?;
            (head, stamp)
        } else {
            let Receiver::Baseline(ports) = &mut receiver else {
                unreachable!()
            };
            let stamp = produce()?;
            if ports.wait(Duration::from_secs(10))? != "push" {
                return Err("subscriber missed the commit".into());
            }
            (ports.catch_up(&mut store)?, stamp)
        };
        let (applied, apply_wall) = store.applied.ok_or("missing durable apply")?;
        if head != ((sample + 1) * step) as u64 {
            return Err("wrong durable checkpoint".into());
        }
        let settled = Instant::now().duration_since(applied);
        // Includes posting the next standing read (or finishing the prior pass)
        // and committing the next fixture update. Both clocks are monotonic.
        let since_previous =
            previous_apply.map_or(0, |last| commit.duration_since(last).as_nanos());
        println!(
            "{head} {} {commit_wall} {apply_wall} {} {since_previous}",
            applied.duration_since(commit).as_nanos(),
            settled.as_nanos()
        );
        previous_apply = Some(applied);
    }
    receiver.close()?;
    server.join().map_err(|_| "fixture server panicked")??;
    drop(store);
    let mut reopened = SqliteReplicaStore::open(&cache)?;
    if reopened.count(&scope()).map_err(error)? != (step * count) as u64
        || reopened
            .checkpoint(&scope())
            .map_err(error)?
            .map(|c| c.position())
            != Some((step * count) as u64)
    {
        return Err("wrong reopened checkpoint or record count".into());
    }
    for start in (0..count * step).step_by(32) {
        let rows = reopened
            .read_after(&scope(), start as u64, 32, MAX_RECORD_BYTES)
            .map_err(error)?;
        for (i, row) in rows.iter().enumerate() {
            let position = start + i + 1;
            let (name, body) = record(workload, position);
            if row.position != position as u64 || row.id != name || row.payload != body {
                return Err("reopened record mismatch".into());
            }
        }
    }
    Ok(())
}
