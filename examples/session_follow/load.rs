//! Multi-reader workload over the same authenticated LivePage and SQLite path.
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
use std::net::Shutdown;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc,
};

const HISTORY_RECORDS: u64 = 512;
const HISTORY_BYTES: usize = 16 * 1024;

#[derive(Clone)]
struct Grant(Scope);

impl ScopeAuthorizer for Grant {
    fn authorize(&mut self, requested: &Scope) -> Access {
        if &self.0 == requested {
            Access::Allowed(self.0.clone())
        } else {
            Access::Denied
        }
    }
}

impl RecordOperationAuthorizer for Grant {
    fn authorize_operation(&mut self, requested: &Scope, _: RecordOperation) -> Access {
        self.authorize(requested)
    }
}

#[derive(Default)]
struct Counters {
    opens: AtomicU64,
    heads: AtomicU64,
    pages: AtomicU64,
    source_ns: AtomicU64,
    first: AtomicBool,
}

struct View {
    source: SqliteReferenceSource,
    metrics: Arc<Counters>,
    ready: mpsc::Sender<usize>,
    reader: usize,
}

impl View {
    fn checked_head(&mut self, scope: &Scope) -> Result<SourceHead, SourceError> {
        let start = Instant::now();
        let result = self.source.view_head(scope);
        self.metrics.heads.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .source_ns
            .fetch_add(ns(start), Ordering::Relaxed);
        if result.is_ok() && !self.metrics.first.swap(true, Ordering::Relaxed) {
            let _ = self.ready.send(self.reader);
        }
        result
    }
}

impl RecordReadView for View {
    fn view_head(&mut self, scope: &Scope) -> Result<SourceHead, SourceError> {
        self.checked_head(scope)
    }
}

impl RecordSource for View {
    fn head(&mut self, scope: &Scope) -> Result<u64, SourceError> {
        self.checked_head(scope).map(|head| head.position())
    }

    fn page(&mut self, request: &PageRequest) -> Result<Page, SourceError> {
        let start = Instant::now();
        let result = self.source.page(request);
        self.metrics.pages.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .source_ns
            .fetch_add(ns(start), Ordering::Relaxed);
        result
    }
}

type AppliedRow = (u64, u64, usize);

struct Store {
    inner: SqliteReplicaStore,
    clock: Instant,
    progress: Arc<AtomicU64>,
    applied: Vec<AppliedRow>,
}

impl ReplicaStore for Store {
    fn load(&mut self, scope: &Scope) -> Result<Option<Checkpoint>, StoreError> {
        self.inner.load(scope)
    }

    fn apply(&mut self, plan: CommitPlan) -> Result<(), StoreError> {
        let rows: Vec<_> = plan
            .records()
            .iter()
            .map(|row| (row.position, row.payload.len()))
            .collect();
        let head = plan.next().position();
        self.inner.apply(plan)?;
        let stamp = ns(self.clock);
        self.applied.extend(
            rows.into_iter()
                .map(|(position, bytes)| (position, stamp, bytes)),
        );
        self.progress.store(head, Ordering::Release);
        Ok(())
    }
}

fn ns(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).expect("bounded fixture duration")
}

fn reader_scope(reader: usize, stream: &str) -> Scope {
    Scope::new(
        id(&format!("reader-{reader}")),
        id("load-origin"),
        id(stream),
        id("first"),
        id("text-v1"),
        id("local-epoch-1"),
    )
}

fn open(path: &Path, stream: &str) -> Result<SqliteReferenceSource, Error> {
    Ok(SqliteReferenceSource::open(
        path,
        id("load-origin"),
        id(stream),
        id("first"),
        id("text-v1"),
    )?)
}

struct Reader {
    scope: Scope,
    path: PathBuf,
    target: u64,
    progress: Arc<AtomicU64>,
    interrupted: Arc<AtomicBool>,
    page_limits: Limits,
}

impl Reader {
    fn consume(
        self,
        address: SocketAddrV4,
        clock: Instant,
        sockets: mpsc::Sender<TcpStream>,
    ) -> Result<(u64, Vec<AppliedRow>), Error> {
        let socket = dial(address, b"dev-read-secret")?;
        socket.set_read_timeout(Some(Duration::from_secs(25)))?;
        sockets.send(socket.try_clone()?)?;
        let mut store = Store {
            inner: SqliteReplicaStore::open(&self.path)?,
            clock,
            progress: self.progress,
            applied: Vec::new(),
        };
        let session = CapabilityRecordSession::connect(
            TcpSessionIo::new(socket)?,
            self.scope.clone(),
            limits(),
            CapabilitySupport::current(),
        )
        .map_err(error)?;
        loop {
            let (mut auth, mut source) = session.live_parts();
            match begin_pass_with_page(
                &self.scope,
                self.page_limits,
                &mut auth,
                &mut source,
                &mut store,
            ) {
                Ok(pass) if pass.position() >= self.target => {
                    session.close().map_err(error)?;
                    break;
                }
                Ok(_) => {}
                Err(_) if self.interrupted.load(Ordering::Acquire) => break,
                Err(failure) => return Err(error(failure).into()),
            }
        }
        let head = store
            .load(&self.scope)
            .map_err(error)?
            .map_or(0, |checkpoint| checkpoint.position());
        if store.applied.len() as u64 != head
            || store
                .applied
                .iter()
                .enumerate()
                .any(|(index, row)| row.0 != index as u64 + 1)
        {
            return Err("noncontiguous durable fixture trace".into());
        }
        Ok((head, store.applied))
    }
}

pub(super) struct Load<'a> {
    pub mode: &'a str,
    pub count: u64,
    pub cadence: u64,
    pub payload: usize,
    pub readers: usize,
    pub interrupt: Option<usize>,
    pub history_page_kib: usize,
}

pub(super) fn run(dir: &Path, workload: Load<'_>) -> Result<(), Error> {
    let Load {
        mode,
        count,
        cadence,
        payload,
        readers,
        interrupt,
        history_page_kib,
    } = workload;
    let pair = mode == "pair";
    if readers == 0
        || readers > 50
        || count == 0
        || cadence == 0
        || payload == 0
        || !matches!(mode, "fanout" | "pair")
        || (pair && readers > 2)
        || !(16..=128).contains(&history_page_kib)
        || interrupt.is_some_and(|reader| reader >= readers || (pair && readers == 1))
    {
        return Err("invalid live load fixture parameters".into());
    }
    let clock = Instant::now();
    let source_path = dir.join("foreground.db");
    let history_path = dir.join("history.db");
    let mut origin = open(&source_path, "foreground")?;
    if pair && readers == 2 {
        let mut history = open(&history_path, "history")?;
        let body = vec![b'h'; HISTORY_BYTES];
        for position in 1..=HISTORY_RECORDS {
            let at = history
                .append(&id(&format!("history-{position}")), &body)
                .map_err(error)?;
            if at != position {
                return Err("noncontiguous history fixture".into());
            }
        }
    }
    let listeners: Vec<_> = (0..readers)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<Result<_, _>>()?;
    for listener in &listeners {
        println!("{}", listener.local_addr()?.port());
    }
    io::stdout().flush()?;
    let addresses: Vec<_> = io::stdin()
        .lock()
        .lines()
        .take(readers)
        .map(|line| address(&line?))
        .collect::<Result<_, _>>()?;
    if addresses.len() != readers {
        return Err("missing shaped routes".into());
    }
    let (ready, armed) = mpsc::channel();
    let (sockets_tx, sockets_rx) = mpsc::channel();
    let mut servers = Vec::new();
    let mut receivers = Vec::new();
    let mut sockets = Vec::new();
    let mut wake = Vec::new();
    let mut reports = Vec::new();
    for (index, (listener, address)) in listeners.into_iter().zip(addresses).enumerate() {
        let history = pair && index == 1;
        let (path, stream, target) = if history {
            (&history_path, "history", HISTORY_RECORDS)
        } else {
            (&source_path, "foreground", count)
        };
        let path = path.clone();
        let scope = reader_scope(index, stream);
        let signal = HintSignal::new();
        if !history {
            wake.push(signal.clone());
        }
        let metrics = Arc::new(Counters::default());
        let server_metrics = metrics.clone();
        let started = ready.clone();
        let grant = scope.clone();
        servers.push(thread::spawn(move || -> Result<(), String> {
            (|| -> Result<(), Error> {
                let (mut socket, _) = listener.accept()?;
                setup(&socket)?;
                if authenticate(&mut socket)? != 1 {
                    return Err("expected fixture reader".into());
                }
                socket.set_read_timeout(Some(Duration::from_secs(25)))?;
                socket.set_write_timeout(Some(Duration::from_secs(25)))?;
                let mut io = TcpSessionIo::new(socket)?;
                let wait =
                    LiveRecordWait::new(signal, Duration::from_secs(1), Duration::from_secs(4))
                        .map_err(error)?;
                serve_live_record_session(
                    &mut io,
                    index as u64 + 1,
                    limits(),
                    &mut Grant(grant.clone()),
                    &mut Grant(grant),
                    |_| {
                        let start = Instant::now();
                        let source = open(&path, stream).map_err(|_| SourceError::Unavailable)?;
                        server_metrics.opens.fetch_add(1, Ordering::Relaxed);
                        server_metrics
                            .source_ns
                            .fetch_add(ns(start), Ordering::Relaxed);
                        Ok(View {
                            source,
                            metrics: server_metrics.clone(),
                            ready: started.clone(),
                            reader: index,
                        })
                    },
                    &wait,
                )
                .map_err(error)?;
                Ok(())
            })()
            .map_err(|e| e.to_string())
        }));
        let progress = Arc::new(AtomicU64::new(0));
        let interrupted = Arc::new(AtomicBool::new(false));
        reports.push((progress.clone(), interrupted.clone(), metrics, target));
        let standard = budget();
        let page_limits = if history {
            Limits::new(
                standard.max_records(),
                history_page_kib * 1024,
                standard.max_record_bytes(),
            )
            .map_err(error)?
        } else {
            standard
        };
        let reader = Reader {
            scope,
            path: dir.join(format!("reader-{index}.db")),
            target,
            progress,
            interrupted,
            page_limits,
        };
        let sender = sockets_tx.clone();
        receivers.push(thread::spawn(move || {
            reader
                .consume(address, clock, sender)
                .map_err(|e| e.to_string())
        }));
        sockets.push(sockets_rx.recv_timeout(Duration::from_secs(15))?);
    }
    for _ in 0..readers {
        armed.recv_timeout(Duration::from_secs(20))?;
    }

    let start = Instant::now();
    println!("start {}", ns(clock));
    let body = vec![b'f'; payload];
    for position in 1..=count {
        let due = start + Duration::from_millis((position - 1) * cadence);
        thread::sleep(due.saturating_duration_since(Instant::now()));
        let at = origin
            .append(&id(&format!("foreground-{position}")), &body)
            .map_err(error)?;
        if at != position {
            return Err("noncontiguous foreground commits".into());
        }
        println!("commit {position} {}", ns(clock));
        for signal in &wake {
            signal.notify().map_err(error)?;
        }
        if pair && position == 3 {
            if let Some(index) = interrupt {
                reports[index].1.store(true, Ordering::Release);
                println!("cut {index} {}", ns(clock));
                let _ = sockets[index].shutdown(Shutdown::Both);
            }
        }
    }
    if !pair {
        if let Some(index) = interrupt {
            let limit = Instant::now() + Duration::from_secs(12);
            while reports.iter().enumerate().any(|(reader, report)| {
                reader != index && report.0.load(Ordering::Acquire) < report.3
            }) {
                if Instant::now() >= limit {
                    return Err("healthy readers missed the fixture deadline".into());
                }
                thread::sleep(Duration::from_millis(10));
            }
            reports[index].1.store(true, Ordering::Release);
            println!("cut {index} {}", ns(clock));
            let _ = sockets[index].shutdown(Shutdown::Both);
        }
    }
    for (index, (receiver, server)) in receivers.into_iter().zip(servers).enumerate() {
        let (head, rows) = receiver.join().map_err(|_| "receiver panicked")??;
        let outcome = server.join().map_err(|_| "origin panicked")?;
        let (_, interrupted, counters, target) = &reports[index];
        if !interrupted.load(Ordering::Acquire) {
            outcome?;
            if head != *target {
                return Err("receiver missed required durable records".into());
            }
        }
        for (position, stamp, bytes) in rows {
            println!("apply {index} {position} {stamp} {bytes}");
        }
        println!(
            "reader {index} {head} {target} {} {} {} {}",
            counters.opens.load(Ordering::Relaxed),
            counters.heads.load(Ordering::Relaxed),
            counters.pages.load(Ordering::Relaxed),
            counters.source_ns.load(Ordering::Relaxed),
        );
    }
    Ok(())
}
