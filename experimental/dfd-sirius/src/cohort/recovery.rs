//! Real process-boundary tests. Run serially with exclusive use of GPUs 0–3.
use super::*;
use crate::{
    pb::{operator::Kind, term::Value as TermValue},
    planner,
};
use tonic::Code;

const QUERY: Duration = Duration::from_secs(30);

fn raw(weather: &[Program], empty: bool) -> Vec<Program> {
    weather
        .iter()
        .enumerate()
        .map(|(rank, p)| {
            let mut ops = vec![p.ops[0].clone()];
            if empty {
                let terms = [
                    TermValue::Op("=".into()),
                    TermValue::Column(0),
                    TermValue::Text("absent".into()),
                ]
                .into_iter()
                .map(|v| Term { value: Some(v) })
                .collect();
                ops.push(Operator {
                    kind: Some(Kind::Filter(Expr { terms })),
                });
            }
            ops.push(Operator {
                kind: Some(Kind::Exchange(Exchange {
                    edge: 1,
                    scheme: Scheme::Gather as i32,
                    senders: 4,
                    ranks: vec![0],
                    ..Default::default()
                })),
            });
            if rank == 0 {
                ops.push(Operator {
                    kind: Some(Kind::Output("result".into())),
                });
            }
            Program { ops }
        })
        .collect()
}

impl Cohort {
    async fn stage(&mut self, programs: Vec<Program>, budget: Duration) -> Result<()> {
        self.sequence += 1;
        compile::validate(&programs)?;
        try_join_all(programs.into_iter().enumerate().map(|(rank, program)| {
            let mut c = self.clients[rank].clone();
            let sub = Submission {
                ticket: Some(self.ticket(rank)),
                timeout_ms: budget.as_millis() as u64,
                program: Some(program),
            };
            async move { c.prepare(rpc(sub, QUERY)).await }
        }))
        .await?;
        Ok(())
    }
    async fn reject_invalid(&self) -> Result<()> {
        let mut c = self.clients[0].clone();
        if !self.control.starts_with("unix:") {
            // Neither an idle TCP socket nor a replacement HTTP/2 connection
            // counts as the coordinator's initialized channel.
            drop(tokio::net::TcpStream::connect(&self.control).await?);
            let mut other = timeout(CLEANUP, connect(self.control.clone())).await??;
            assert_eq!(
                other
                    .health(rpc(self.identity(0), CLEANUP))
                    .await
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );
        }
        let mut stale = self.identity(0);
        stale.generation -= 1;
        assert_eq!(
            c.health(rpc(stale, CLEANUP)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        let wrong = Settings {
            worker: Some(self.identity(0)),
            version: VERSION + 1,
            peers: vec![],
        };
        assert_eq!(
            c.initialize(rpc(wrong, CLEANUP)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert_eq!(
            c.prepare(rpc(Submission::default(), CLEANUP))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        let large = Settings {
            worker: Some(self.identity(0)),
            version: VERSION,
            peers: vec!["a".repeat(MAX_MESSAGE)],
        };
        let oversized = c
            .clone()
            .max_encoding_message_size(MAX_MESSAGE * 2)
            .initialize(rpc(large, CLEANUP))
            .await
            .unwrap_err();
        assert!(
            matches!(oversized.code(), Code::OutOfRange | Code::ResourceExhausted),
            "{oversized}"
        );
        assert!(
            c.health(rpc(self.identity(0), CLEANUP))
                .await?
                .into_inner()
                .ready
        );
        Ok(())
    }
    async fn stall(&mut self, weather: &[Program], cancel: bool) -> Result<()> {
        // Withhold the other three starts. Rank zero cannot finish its gather.
        self.stage(
            weather.to_vec(),
            if cancel {
                QUERY
            } else {
                Duration::from_secs(2)
            },
        )
        .await?;
        let mut c = self.clients[0].clone();
        let t = self.ticket(0);
        let mut events = c.execute(rpc(t, QUERY)).await?.into_inner();
        assert!(!events.message().await?.unwrap().finished);
        sleep(Duration::from_millis(100)).await;
        assert!(
            c.health(rpc(self.identity(0), CLEANUP))
                .await?
                .into_inner()
                .ready
        );
        assert_eq!(
            c.execute(rpc(t, CLEANUP)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        if cancel {
            c.cancel(rpc(t, CLEANUP)).await?;
        }
        let terminal = timeout(CLEANUP, events.message()).await?;
        ensure!(
            terminal.is_err(),
            "blocked execution completed successfully: {terminal:?}"
        );
        self.cancel_all().await;
        self.terminate().await;
        Ok(())
    }
    async fn slow_result(&mut self, weather: &[Program]) -> Result<()> {
        self.stage(raw(weather, false), QUERY).await?;
        let cohort = &*self;
        try_join_all(
            self.clients
                .iter()
                .cloned()
                .enumerate()
                .map(|(rank, mut c)| async move {
                    let mut stream = c
                        .execute(rpc(cohort.ticket(rank), QUERY))
                        .await?
                        .into_inner();
                    assert!(!stream.message().await?.unwrap().finished);
                    assert!(stream.message().await?.unwrap().finished);
                    Ok::<_, anyhow::Error>(())
                }),
        )
        .await?;
        let mut c = self.clients[0].clone();
        let mut stream = c.get_result(rpc(self.ticket(0), QUERY)).await?.into_inner();
        let first = stream.message().await?.context("missing data")?;
        ensure!(
            !first.data.is_empty() && first.data.len() <= 65536,
            "unbounded chunk"
        );
        sleep(Duration::from_millis(200)).await;
        assert!(
            c.health(rpc(self.identity(0), CLEANUP))
                .await?
                .into_inner()
                .ready
        );
        assert!(c.get_result(rpc(self.ticket(0), CLEANUP)).await.is_err());
        drop(stream);
        // A dropped reader must release its owner without relying on a kill.
        let exited = timeout(CLEANUP, self.children[0].wait()).await??;
        ensure!(exited.success(), "result owner did not release cleanly");
        self.terminate().await;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires four GPUs, DFD_CONFIG, DFD_WEATHER, DFD_WORKER_BIN"]
async fn protocol_and_recovery() -> Result<()> {
    let config = std::path::PathBuf::from(std::env::var("DFD_CONFIG")?);
    let weather = planner::plan(
        Path::new(&std::env::var("DFD_WEATHER")?),
        "SELECT RainToday, count(*) FROM weather GROUP BY RainToday",
        "weather",
        false,
        0,
    )
    .await?;
    for tcp in [false, true] {
        let mut group = Cohort::start(tcp, &config).await?;
        group.reject_invalid().await?;
        let (rows, _) = group.run(raw(&weather, true), QUERY).await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        let old = group.ticket(0);
        for _ in 0..2 {
            group.clients[0].cancel(rpc(old, CLEANUP)).await?;
        }
        group.run(weather.clone(), QUERY).await?;
        assert!(
            group.clients[0]
                .get_result(rpc(old, CLEANUP))
                .await
                .is_err()
        );
        assert!(group.clients[0].cancel(rpc(old, CLEANUP)).await.is_err());
        group.stall(&weather, true).await?;
        eprintln!(
            "tcp={tcp}: invalid inputs, empty result, stale calls, duplicate start and live cancellation passed"
        );
        Cohort::start(tcp, &config)
            .await?
            .stall(&weather, false)
            .await?;
        eprintln!("tcp={tcp}: stalled execution deadline passed");
        Cohort::start(tcp, &config)
            .await?
            .slow_result(&weather)
            .await?;
        eprintln!("tcp={tcp}: slow/disconnected result passed");
        let mut group = Cohort::start(tcp, &config).await?;
        let lost = group.generation;
        group.children[2].kill().await?;
        assert!(group.run(weather.clone(), QUERY).await.is_err());
        assert!(
            group
                .children
                .iter_mut()
                .all(|c| c.try_wait().unwrap().is_some())
        );
        assert!(group.run(weather.clone(), QUERY).await.is_err());
        let mut fresh = Cohort::start(tcp, &config).await?;
        assert_ne!(lost, fresh.generation);
        assert!(fresh.clients[0].execute(rpc(old, CLEANUP)).await.is_err());
        let (batches, _) = fresh.run(weather.clone(), QUERY).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        fresh.drain().await?;
        eprintln!("tcp={tcp}: lost rank, group retirement and fresh generation passed");
    }
    Ok(())
}
