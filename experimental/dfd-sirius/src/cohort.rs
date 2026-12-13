//! A cohort owns the four processes and their channels. There is no retry of
//! Prepare or Execute; an ambiguous outcome invalidates the entire generation.
use crate::{MAX_MESSAGE, MAX_RESULT, VERSION, WORLD, compile, pb::*};
use anyhow::{Context, Result, ensure};
use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use futures::future::{join_all, try_join_all};
use hyper_util::rt::TokioIo;
use prost::Message;
use serde_json::{Value, json};
use sirius_worker_client::SiriusWorkerClient;
use std::{
    net::{SocketAddr, TcpListener},
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tempfile::TempDir;
use tokio::{
    net::UnixStream,
    process::{Child, Command},
    time::{sleep, timeout},
};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};

type Client = SiriusWorkerClient<Channel>;
#[cfg(test)]
mod recovery;
const SETUP: Duration = Duration::from_secs(600);
const CLEANUP: Duration = Duration::from_secs(5);

fn rpc<T>(body: T, budget: Duration) -> Request<T> {
    let mut req = Request::new(body);
    req.set_timeout(budget);
    req
}
fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.
}

async fn connect(addr: String) -> Result<Client> {
    loop {
        let result = if let Some(path) = addr.strip_prefix("unix:") {
            let path = path.to_string();
            Endpoint::from_static("http://localhost")
                .connect_with_connector(tower::service_fn(move |_| {
                    let path = path.clone();
                    async move { UnixStream::connect(path).await.map(TokioIo::new) }
                }))
                .await
        } else {
            let socket: SocketAddr = addr.parse()?;
            ensure!(socket.ip().is_loopback(), "remote control requires mTLS");
            Endpoint::from_shared(format!("http://{socket}"))?
                .connect()
                .await
        };
        match result {
            Ok(channel) => {
                return Ok(Client::new(channel)
                    .max_decoding_message_size(MAX_MESSAGE)
                    .max_encoding_message_size(MAX_MESSAGE));
            }
            Err(_) => sleep(Duration::from_millis(20)).await,
        }
    }
}

pub struct Cohort {
    _private: TempDir,
    #[cfg(test)]
    control: String,
    children: Vec<Child>,
    clients: Vec<Client>,
    generation: u64,
    sequence: u64,
    usable: bool,
    pub setup_ms: f64,
    pub channels_ms: f64,
}

impl Cohort {
    pub async fn start(tcp: bool, config: &Path) -> Result<Self> {
        timeout(SETUP, Self::spawn(tcp, config))
            .await
            .context("worker setup timed out")?
    }

    async fn spawn(tcp: bool, config: &Path) -> Result<Self> {
        let start = Instant::now();
        let generation = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
        // Keep paths short even when TMPDIR is a deep build tree.
        let private = tempfile::Builder::new()
            .prefix("sirius-")
            .tempdir_in("/tmp")?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(private.path(), std::fs::Permissions::from_mode(0o700))?;
        let config = config.canonicalize()?;
        let ports = (0..if tcp { WORLD * 2 } else { WORLD })
            .map(|_| TcpListener::bind(("127.0.0.1", 0)))
            .collect::<std::io::Result<Vec<_>>>()?;
        let addresses = ports
            .iter()
            .map(|l| l.local_addr().map(|a| a.to_string()))
            .collect::<std::io::Result<Vec<_>>>()?;
        let peers = addresses[..WORLD].to_vec();
        let endpoints = (0..WORLD)
            .map(|i| {
                if tcp {
                    addresses[WORLD + i].clone()
                } else {
                    format!("unix:{}/{i}", private.path().display())
                }
            })
            .collect::<Vec<_>>();
        let mut children = Vec::new();
        let devices = crate::devices()?;
        drop(ports);
        for (rank, addr) in endpoints.iter().enumerate() {
            #[cfg(test)]
            let executable = std::env::var_os("DFD_WORKER_BIN")
                .context("set DFD_WORKER_BIN to the built dfd-sirius executable")?;
            #[cfg(not(test))]
            let executable = std::env::current_exe()?;
            let mut cmd = Command::new(executable);
            cmd.arg("__rank")
                .arg(generation.to_string())
                .arg(rank.to_string())
                .arg(&config)
                .arg(addr)
                .env("CUDA_VISIBLE_DEVICES", devices[rank].to_string())
                .kill_on_drop(true)
                .stdout(std::process::Stdio::null());
            children.push(cmd.spawn()?);
        }
        let channels = Instant::now();
        #[cfg(test)]
        let control = endpoints[0].clone();
        let clients = try_join_all(endpoints.into_iter().map(connect)).await?;
        let channels_ms = ms(channels);
        let mut this = Self {
            _private: private,
            #[cfg(test)]
            control,
            children,
            clients,
            generation,
            sequence: 0,
            usable: true,
            setup_ms: 0.,
            channels_ms,
        };
        try_join_all(
            this.clients
                .iter()
                .cloned()
                .enumerate()
                .map(|(rank, mut c)| {
                    let worker = Some(this.identity(rank));
                    let peers = peers.clone();
                    let pid = this.children[rank].id();
                    async move {
                        let status = c
                            .initialize(rpc(
                                Settings {
                                    worker,
                                    peers,
                                    version: VERSION,
                                },
                                SETUP,
                            ))
                            .await?
                            .into_inner();
                        ensure!(
                            status.ready && status.version == VERSION && Some(status.pid) == pid,
                            "unexpected rank {rank}"
                        );
                        Ok::<_, anyhow::Error>(())
                    }
                }),
        )
        .await?;
        this.setup_ms = ms(start);
        Ok(this)
    }
    fn identity(&self, rank: usize) -> Identity {
        Identity {
            generation: self.generation,
            rank: rank as u32,
        }
    }
    fn ticket(&self, rank: usize) -> Ticket {
        Ticket {
            worker: Some(self.identity(rank)),
            request: self.sequence,
        }
    }

    pub async fn run(
        &mut self,
        programs: Vec<Program>,
        budget: Duration,
    ) -> Result<(Vec<RecordBatch>, Value)> {
        ensure!(self.usable, "generation retired; start a new cohort");
        ensure!(
            (1..=300000).contains(&budget.as_millis()),
            "invalid time budget"
        );
        compile::validate(&programs)?;
        self.sequence += 1;
        self.usable = false;
        let outcome = timeout(budget, self.submit(programs, budget))
            .await
            .context("distributed deadline expired")
            .and_then(|r| r);
        if outcome.is_err() {
            self.cancel_all().await;
            self.terminate().await;
        } else {
            self.usable = true;
        }
        outcome
    }
    async fn submit(
        &self,
        programs: Vec<Program>,
        budget: Duration,
    ) -> Result<(Vec<RecordBatch>, Value)> {
        let start = Instant::now();
        let mut control = 0;
        let mut encode_ms = 0.;
        let mut requests = Vec::new();
        for (rank, p) in programs.into_iter().enumerate() {
            let sub = Submission {
                ticket: Some(self.ticket(rank)),
                timeout_ms: budget.as_millis() as u64,
                program: Some(p),
            };
            // Measure a separate serialization sample: tonic does its own
            // encoding inside the RPC. Do not count this sample as wire bytes.
            let t = Instant::now();
            let bytes = std::hint::black_box(sub.encode_to_vec()).len();
            encode_ms += ms(t);
            ensure!(bytes <= MAX_MESSAGE, "rank {rank} program too large");
            control += bytes;
            requests.push(sub);
        }
        let prepare = Instant::now();
        try_join_all(self.clients.iter().cloned().zip(requests).enumerate().map(
            |(rank, (mut c, s))| async move {
                c.prepare(rpc(s, budget))
                    .await
                    .with_context(|| format!("prepare rank {rank}"))
            },
        ))
        .await?;
        let prepare_ms = ms(prepare);
        let execute = Instant::now();
        let sizes = try_join_all(self.clients.iter().cloned().enumerate().map(
            |(rank, mut c)| async move {
                let t = self.ticket(rank);
                let mut stream = c.execute(rpc(t, budget)).await?.into_inner();
                let begin = stream.message().await?.context("missing start")?;
                ensure!(!begin.finished && !begin.output, "invalid start");
                let end = stream.message().await?.context("missing terminal status")?;
                ensure!(
                    end.finished && end.output == (rank == 0),
                    "wrong result ownership"
                );
                ensure!(stream.message().await?.is_none(), "extra status");
                Ok::<_, anyhow::Error>(t.encoded_len() + begin.encoded_len() + end.encoded_len())
            },
        ))
        .await?;
        control += sizes.iter().sum::<usize>();
        let execute_ms = ms(execute);
        let result = Instant::now();
        let ticket = self.ticket(0);
        control += ticket.encoded_len();
        let mut stream = self.clients[0]
            .clone()
            .get_result(rpc(ticket, budget))
            .await?
            .into_inner();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.message().await? {
            ensure!(
                bytes.len() + chunk.data.len() <= MAX_RESULT,
                "result too large"
            );
            control += chunk.encoded_len() - chunk.data.len();
            bytes.extend(chunk.data);
        }
        ensure!(
            bytes.ends_with(&[255, 255, 255, 255, 0, 0, 0, 0]),
            "truncated Arrow IPC result"
        );
        let batches =
            StreamReader::try_new(bytes.as_slice(), None)?.collect::<Result<Vec<_>, _>>()?;
        let result_ms = ms(result);
        let metric = Instant::now();
        let stats = try_join_all(self.clients.iter().cloned().enumerate().map(|(rank,mut c)|async move {
            let t = self.ticket(rank);
            let m = c.get_metrics(rpc(t,budget)).await?.into_inner();
            ensure!(m.active_queries == 0, "rank {rank}: {} active queries after retirement",m.active_queries);
            ensure!(m.connections == 1, "rank {rank}: {} control connections",m.connections);
            let worker = json!({
                "pid":m.pid,"engine_id":m.engine_id,"pool_id":m.pool_id,"exchange_id":m.exchange_id,
                "allocated_bytes":m.allocated_bytes,"rss_bytes":m.rss_bytes,"connections":m.connections,
                "active_queries":m.active_queries,"native_ms":m.native_ms,"peer_bytes":m.peer_bytes
            });
            Ok::<_,anyhow::Error>((t.encoded_len()+m.encoded_len(),worker))
        })).await?;
        control += stats.iter().map(|s| s.0).sum::<usize>();
        Ok((
            batches,
            json!({"generation":self.generation,"request":self.sequence,
                "peer_bytes":stats.iter().map(|s|s.1["peer_bytes"].as_u64().unwrap()).sum::<u64>(),
                "workers":stats.into_iter().map(|s|s.1).collect::<Vec<_>>(),
                "control_bytes":control,"arrow_bytes":bytes.len(),"encode_ms":encode_ms,
                "prepare_ms":prepare_ms,"execute_ms":execute_ms,"result_ms":result_ms,
                "metrics_ms":ms(metric),"submit_ms":ms(start)
            }),
        ))
    }
    async fn cancel_all(&self) {
        let _ =
            timeout(
                CLEANUP,
                join_all(self.clients.iter().cloned().enumerate().map(
                    |(rank, mut c)| async move { c.cancel(rpc(self.ticket(rank), CLEANUP)).await },
                )),
            )
            .await;
    }
    async fn terminate(&mut self) {
        self.clients.clear();
        for child in &mut self.children {
            let _ = child.start_kill();
        }
        let _ = timeout(CLEANUP, join_all(self.children.iter_mut().map(Child::wait))).await;
    }
    pub async fn drain(mut self) -> Result<()> {
        if !self.usable {
            self.terminate().await;
            return Ok(());
        }
        let cleanup = async {
            try_join_all(
                self.clients
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(rank, mut c)| {
                        let id = self.identity(rank);
                        async move { c.drain(rpc(id, CLEANUP)).await }
                    }),
            )
            .await?;
            self.clients.clear();
            for status in try_join_all(self.children.iter_mut().map(Child::wait)).await? {
                ensure!(status.success(), "rank shutdown: {status}");
            }
            Ok::<_, anyhow::Error>(())
        };
        let result = timeout(Duration::from_secs(120), cleanup)
            .await
            .context("drain timed out")
            .and_then(|r| r);
        if result.is_err() {
            self.terminate().await;
        }
        result
    }
}
