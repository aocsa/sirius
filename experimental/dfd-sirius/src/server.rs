//! One native owner thread per rank. RPC tasks never borrow a session or an
//! execution; only an independently owned cancellation token crosses threads.
use crate::{MAX_MESSAGE, MAX_RESULT, VERSION, WORLD, compile, pb::*};
use anyhow::{Context, Result, ensure};
use arrow_array::RecordBatchReader;
use arrow_ipc::writer::StreamWriter;
use sirius::{Cancellation, ContextConfigBuilder, Session};
use sirius_worker_server::{SiriusWorker, SiriusWorkerServer};
use std::{
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc as queue,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::{
    StreamExt,
    wrappers::{ReceiverStream, TcpListenerStream, UnixListenerStream},
};
use tonic::{Request, Response, Status, transport::Server};
mod tcp;

type Reply<T> = Result<Response<T>, Status>;
type Sender<T> = mpsc::Sender<Result<T, Status>>;
type Stream<T> = ReceiverStream<Result<T, Status>>;
type Answer = oneshot::Sender<Result<(), Status>>;

enum Command {
    Open(Vec<String>, Answer),
    Prepare(u64, Instant, Program, Answer),
    Start(u64, Sender<Progress>, oneshot::Sender<()>),
    Read(u64, Sender<Chunk>),
    Abort,
    Stop,
}

#[derive(PartialEq, Eq, Default, Debug, Clone, Copy)]
enum Phase {
    #[default]
    New,
    Opening,
    Idle,
    Preparing,
    Prepared,
    Running,
    Result,
    Sending,
    Failed,
    Stopping,
}

#[derive(Default)]
struct State {
    phase: Phase,
    last: u64,
    cancel: Option<Arc<Cancellation>>,
    metrics: Option<Metrics>,
    deadline: Option<tokio::task::AbortHandle>,
}

#[derive(Clone)]
struct Service {
    id: Identity,
    state: Arc<Mutex<State>>,
    commands: queue::SyncSender<Command>,
    connections: Arc<AtomicU64>,
    tcp_channel: Arc<std::sync::OnceLock<tcp::ChannelId>>,
}

fn unavailable() -> Status {
    Status::unavailable("execution thread unavailable")
}

impl Service {
    fn check_channel<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if self.tcp_channel.get() != request.extensions().get::<tcp::ChannelId>() {
            return Err(Status::failed_precondition(
                "not the initialized control channel",
            ));
        }
        Ok(())
    }
    fn identify(&self, id: Option<&Identity>) -> Result<(), Status> {
        if id != Some(&self.id) {
            return Err(Status::failed_precondition("wrong generation or rank"));
        }
        Ok(())
    }
    fn ticket(&self, t: &Ticket) -> Result<u64, Status> {
        self.identify(t.worker.as_ref())?;
        if !(1..1 << 44).contains(&t.request) {
            return Err(Status::invalid_argument("invalid request number"));
        }
        Ok(t.request)
    }
    fn health_status(&self) -> HealthStatus {
        let s = self.state.lock().unwrap();
        HealthStatus {
            version: VERSION,
            pid: std::process::id(),
            ready: matches!(
                s.phase,
                Phase::Idle
                    | Phase::Preparing
                    | Phase::Prepared
                    | Phase::Running
                    | Phase::Result
                    | Phase::Sending
            ),
            current: s.last,
        }
    }
    fn send(&self, command: Command) -> Result<(), Status> {
        self.commands.try_send(command).map_err(|_| unavailable())
    }
    fn transition(&self, id: u64, from: Phase, to: Phase) -> Result<(), Status> {
        let mut s = self.state.lock().unwrap();
        if s.last != id || s.phase != from {
            return Err(Status::failed_precondition("request not in expected phase"));
        }
        s.phase = to;
        Ok(())
    }
    fn abort(&self, id: u64) -> Result<(), Status> {
        let token = {
            let mut s = self.state.lock().unwrap();
            if id != s.last {
                return Err(Status::failed_precondition("stale request"));
            }
            if matches!(s.phase, Phase::Idle | Phase::Failed | Phase::Stopping) {
                return Ok(());
            }
            s.phase = Phase::Failed;
            s.cancel.take()
        };
        let _ = self.send(Command::Abort);
        if let Some(token) = token {
            tokio::task::spawn_blocking(move || token.cancel());
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl SiriusWorker for Service {
    type ExecuteStream = Stream<Progress>;
    type GetResultStream = Stream<Chunk>;

    async fn initialize(&self, req: Request<Settings>) -> Reply<HealthStatus> {
        let channel = req.extensions().get::<tcp::ChannelId>().copied();
        let settings = req.into_inner();
        self.identify(settings.worker.as_ref())?;
        if settings.version != VERSION {
            return Err(Status::failed_precondition("unsupported service version"));
        }
        let mut seen = std::collections::HashSet::new();
        if settings.peers.len() != WORLD
            || !settings.peers.iter().all(|p| {
                p.parse::<SocketAddr>()
                    .is_ok_and(|a| a.ip().is_loopback() && a.port() != 0 && seen.insert(a))
            })
        {
            return Err(Status::invalid_argument(
                "expected four distinct loopback peers",
            ));
        }
        self.transition(0, Phase::New, Phase::Opening)?;
        if let Some(id) = channel {
            self.tcp_channel
                .set(id)
                .map_err(|_| Status::already_exists("already initialized"))?;
            self.connections.fetch_add(1, Ordering::Relaxed);
        }
        let (tx, rx) = oneshot::channel();
        self.send(Command::Open(settings.peers, tx))?;
        rx.await.map_err(|_| unavailable())??;
        Ok(Response::new(self.health_status()))
    }
    async fn prepare(&self, req: Request<Submission>) -> Reply<Ack> {
        self.check_channel(&req)?;
        let sub = req.into_inner();
        let id = self.ticket(
            sub.ticket
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("no ticket"))?,
        )?;
        let program = sub
            .program
            .ok_or_else(|| Status::invalid_argument("no program"))?;
        if !(1..=300_000).contains(&sub.timeout_ms) {
            return Err(Status::invalid_argument("invalid deadline"));
        }
        let deadline = Instant::now() + Duration::from_millis(sub.timeout_ms);
        {
            let mut s = self.state.lock().unwrap();
            if s.phase != Phase::Idle || s.last >= id {
                return Err(Status::failed_precondition("busy or duplicate request"));
            }
            s.last = id;
            s.phase = Phase::Preparing;
            s.metrics = None;
        }
        let (tx, rx) = oneshot::channel();
        self.send(Command::Prepare(id, deadline, program, tx))?;
        let service = self.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep_until(deadline.into()).await;
            let _ = service.abort(id);
        });
        if let Some(old) = self
            .state
            .lock()
            .unwrap()
            .deadline
            .replace(timer.abort_handle())
        {
            old.abort();
        }
        rx.await.map_err(|_| unavailable())??;
        Ok(Response::new(Ack {}))
    }
    async fn execute(&self, req: Request<Ticket>) -> Reply<Self::ExecuteStream> {
        self.check_channel(&req)?;
        let id = self.ticket(req.get_ref())?;
        self.transition(id, Phase::Prepared, Phase::Running)?;
        let (tx, rx) = mpsc::channel(2);
        let (finish, done) = oneshot::channel();
        self.send(Command::Start(id, tx.clone(), finish))?;
        let service = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = done => (),
                _ = tx.closed() => { let _ = service.abort(id); }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
    async fn cancel(&self, req: Request<Ticket>) -> Reply<Ack> {
        self.check_channel(&req)?;
        self.abort(self.ticket(req.get_ref())?)?;
        Ok(Response::new(Ack {}))
    }
    async fn get_result(&self, req: Request<Ticket>) -> Reply<Self::GetResultStream> {
        self.check_channel(&req)?;
        let id = self.ticket(req.get_ref())?;
        self.transition(id, Phase::Result, Phase::Sending)?;
        let (tx, rx) = mpsc::channel(2);
        self.send(Command::Read(id, tx))?;
        Ok(Response::new(ReceiverStream::new(rx)))
    }
    async fn get_metrics(&self, req: Request<Ticket>) -> Reply<Metrics> {
        self.check_channel(&req)?;
        let id = self.ticket(req.get_ref())?;
        let s = self.state.lock().unwrap();
        if id != s.last || s.phase != Phase::Idle {
            return Err(Status::failed_precondition("not retired"));
        }
        let mut metrics = s
            .metrics
            .ok_or_else(|| Status::not_found("no completed request"))?;
        metrics.connections = self.connections.load(Ordering::Relaxed);
        Ok(Response::new(metrics))
    }
    async fn health(&self, req: Request<Identity>) -> Reply<HealthStatus> {
        self.check_channel(&req)?;
        self.identify(Some(req.get_ref()))?;
        Ok(Response::new(self.health_status()))
    }
    async fn drain(&self, req: Request<Identity>) -> Reply<Ack> {
        self.check_channel(&req)?;
        self.identify(Some(req.get_ref()))?;
        let id = self.state.lock().unwrap().last;
        if id > 0 {
            self.abort(id)?;
        }
        self.state.lock().unwrap().phase = Phase::Stopping;
        self.send(Command::Stop)?;
        Ok(Response::new(Ack {}))
    }
}

// Arrow IPC is only the final result representation. A slow reader can hold
// at most two queued chunks, and cannot occupy the owner beyond the deadline.
struct Sink<'a> {
    tx: &'a Sender<Chunk>,
    deadline: Instant,
    remaining: usize,
    runtime: &'a tokio::runtime::Handle,
}
impl Write for Sink<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = bytes.len().min(64 * 1024);
        if n > self.remaining {
            return Err(io::Error::other("result limit exceeded"));
        }
        self.remaining -= n;
        let chunk = Chunk {
            data: bytes[..n].to_vec(),
        };
        self.runtime.block_on(async {
            tokio::time::timeout_at(self.deadline.into(), self.tx.send(Ok(chunk)))
                .await
                .map_err(io::Error::other)?
                .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))
        })?;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn rss() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|s| {
                s.strip_prefix("VmRSS:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        })
        .unwrap_or_default()
        * 1024
}

impl Service {
    fn prepare_native<'a>(
        &self,
        owner: &'a mut Session,
        program: &Program,
        id: u64,
        deadline: Instant,
    ) -> Result<sirius::Execution<'a>> {
        let (plans, edges) = compile::compile(program, self.id.rank)?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .context("expired")?;
        let exec = owner.prepare(id, remaining, &plans, &edges)?;
        let mut s = self.state.lock().unwrap();
        ensure!(s.phase == Phase::Preparing, "preparation cancelled");
        s.cancel = Some(Arc::new(exec.cancellation()?));
        s.phase = Phase::Prepared;
        Ok(exec)
    }

    fn owner(
        &self,
        config: PathBuf,
        rx: queue::Receiver<Command>,
        rt: tokio::runtime::Handle,
    ) -> Result<()> {
        let Ok(Command::Open(peers, reply)) = rx.recv() else {
            return Ok(());
        };
        let open = || -> Result<_> {
            let config = ContextConfigBuilder::from_yaml(&config)?.build()?;
            Ok(Session::open(&config, self.id.rank, &peers)?)
        };
        let mut session = match open() {
            Ok(s) => s,
            Err(e) => {
                let _ = reply.send(Err(Status::internal(e.to_string())));
                return Err(e);
            }
        };
        self.transition(0, Phase::Opening, Phase::Idle)?;
        if reply.send(Ok(())).is_err() {
            return Ok(());
        }
        let mut sent = 0;
        while let Ok(command) = rx.recv() {
            let Command::Prepare(id, deadline, program, reply) = command else {
                if matches!(command, Command::Stop) {
                    break;
                }
                continue;
            };
            let exec = match self.prepare_native(&mut session, &program, id, deadline) {
                Ok(e) => e,
                Err(e) => {
                    self.state.lock().unwrap().phase = Phase::Failed;
                    let _ = reply.send(Err(Status::invalid_argument(e.to_string())));
                    continue;
                }
            };
            if reply.send(Ok(())).is_err() {
                break;
            }
            let next = || rx.recv_timeout(deadline.saturating_duration_since(Instant::now()));
            let Ok(Command::Start(num, events, finish)) = next() else {
                break;
            };
            ensure!(num == id, "stale start");
            if events
                .try_send(Ok(Progress {
                    finished: false,
                    output: false,
                }))
                .is_err()
            {
                break;
            }
            let start = Instant::now();
            let reader = match exec.wait() {
                Ok(r) => r,
                Err(e) => {
                    let _ = events.try_send(Err(Status::aborted(e.to_string())));
                    break;
                }
            };
            let native_ms = start.elapsed().as_secs_f64() * 1000.;
            let m = session.metrics()?;
            {
                let mut s = self.state.lock().unwrap();
                s.cancel = None;
                ensure!(s.phase == Phase::Running, "cancelled");
                s.metrics = Some(Metrics {
                    pid: std::process::id(),
                    engine_id: m.engine_id,
                    pool_id: m.pool_id,
                    exchange_id: m.exchange_id,
                    allocated_bytes: m.allocated_bytes,
                    active_queries: m.active_queries,
                    peer_bytes: m.peer_bytes - sent,
                    connections: 0,
                    rss_bytes: rss(),
                    native_ms,
                });
                sent = m.peer_bytes;
                s.phase = if reader.is_some() {
                    Phase::Result
                } else {
                    Phase::Idle
                };
            }
            if events
                .try_send(Ok(Progress {
                    finished: true,
                    output: reader.is_some(),
                }))
                .is_err()
            {
                break;
            }
            let _ = finish.send(());
            drop(events);
            if let Some(reader) = reader {
                let Ok(Command::Read(num, tx)) = next() else {
                    break;
                };
                ensure!(num == id, "stale result");
                let write = || -> Result<()> {
                    let sink = Sink {
                        tx: &tx,
                        deadline,
                        remaining: MAX_RESULT,
                        runtime: &rt,
                    };
                    let mut writer = StreamWriter::try_new(
                        io::BufWriter::with_capacity(65536, sink),
                        &reader.schema(),
                    )?;
                    for batch in reader {
                        writer.write(&batch?)?;
                    }
                    writer.finish()?;
                    writer.into_inner()?.flush()?;
                    Ok(())
                };
                if let Err(e) = write() {
                    let _ = tx.try_send(Err(Status::aborted(e.to_string())));
                    break;
                }
                self.transition(id, Phase::Sending, Phase::Idle)?;
            }
        }
        Ok(())
    }
}

pub async fn serve(id: Identity, config: PathBuf, endpoint: &str) -> Result<()> {
    ensure!(
        id.rank < WORLD as u32 && id.generation != 0,
        "bad worker identity"
    );
    let (commands, rx) = queue::sync_channel(4);
    let connections = Arc::new(AtomicU64::new(0));
    let svc = Service {
        id,
        state: Default::default(),
        commands,
        connections: connections.clone(),
        tcp_channel: Default::default(),
    };
    let (stop, mut done) = watch::channel(false);
    let runtime = tokio::runtime::Handle::current();
    let owner = svc.clone();
    let thread = std::thread::Builder::new()
        .name("sirius-owner".into())
        .spawn(move || {
            let result = owner.owner(config, rx, runtime);
            let _ = stop.send(true);
            result
        })?;
    let shutdown = async move {
        let _ = done.changed().await;
    };
    let server = Server::builder().max_concurrent_streams(16).add_service(
        SiriusWorkerServer::new(svc)
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE),
    );
    if let Some(path) = endpoint.strip_prefix("unix:") {
        let incoming =
            UnixListenerStream::new(tokio::net::UnixListener::bind(path)?).map(move |s| {
                if s.is_ok() {
                    connections.fetch_add(1, Ordering::Relaxed);
                }
                s
            });
        server
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await?;
    } else {
        let addr: SocketAddr = endpoint.parse()?;
        ensure!(addr.ip().is_loopback(), "remote control requires mTLS");
        let incoming = TcpListenerStream::new(tokio::net::TcpListener::bind(addr).await?)
            .map(|stream| stream.map(tcp::ControlSocket::from));
        server
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await?;
    }
    thread
        .join()
        .map_err(|_| anyhow::anyhow!("execution thread panicked"))?
}
