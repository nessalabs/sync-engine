//! Same-process monotonic source-commit/SQLite-apply timing across real sockets.
use super::*;
use std::io::BufRead;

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

pub(super) fn run(mode: &str, dir: &Path, workload: &str, count: usize) -> Result<(), Error> {
    if mode != "freshness" || !matches!(workload, "batch" | "small") || count == 0 {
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
    let server = thread::spawn(move || -> Result<(), String> {
        let (mut socket, _) = listener.accept().map_err(|e| e.to_string())?;
        setup(&socket).map_err(|e| e.to_string())?;
        if authenticate(&mut socket).map_err(|e| e.to_string())? != 1 {
            return Err("expected reader".into());
        }
        let io = TcpSessionIo::new(socket).map_err(|e| e.to_string())?;
        let factory = move |_: &Scope| source(&path).map_err(|_| SourceError::Unavailable);
        serve_capability_follow_record_session(io, 1, limits(), Policy, factory, wake)
            .map_err(|e| format!("{e:?}"))
    });
    let cache = dir.join("cache.db");
    let mut store = SampleStore {
        inner: SqliteReplicaStore::open(&cache)?,
        applied: None,
    };
    let mut ports = Ports::connect(mode, addr)?;
    ports.catch_up(&mut store)?;
    for sample in 0..count {
        for position in sample * step + 1..=(sample + 1) * step {
            let (name, body) = record(workload, position);
            origin.append(&name, &body).map_err(error)?;
        }
        let commit = Instant::now();
        let commit_wall = now();
        signal.notify().map_err(error)?;
        if ports.wait(Duration::from_secs(10))? != "push" {
            return Err("subscriber missed the commit".into());
        }
        store.applied = None;
        let head = ports.catch_up(&mut store)?;
        let (applied, apply_wall) = store.applied.ok_or("missing durable apply")?;
        if head != ((sample + 1) * step) as u64 {
            return Err("wrong durable checkpoint".into());
        }
        println!(
            "{head} {} {commit_wall} {apply_wall}",
            applied.duration_since(commit).as_nanos()
        );
    }
    ports.close()?;
    // Closing the authenticated socket ends the reference server's read loop.
    let _ = server.join().map_err(|_| "fixture server panicked")?;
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
