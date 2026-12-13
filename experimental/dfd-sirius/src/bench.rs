// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! Sequential four-GPU benchmark. Only worker processes are cold or warm;
//! no filesystem caches are dropped between trials.
mod cases;
mod reuse;

use std::fs::File;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{cohort::Cohort, planner};
use cases::{Case, Input, Paths};
use reuse::Reuse;

const PAIRS: usize = 5;
const SOAK: usize = 100;

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Single,
    /// SF1000: verify an untimed Q6, then time each requested case on the same ranks.
    Matrix,
    Pairs,
    Soak,
}

#[derive(Parser)]
#[command(about = "Validate a query, replay SF1000, run five pairs or soak one cohort")]
struct Args {
    #[arg(long, value_enum, default_value = "single")]
    mode: Mode,
    /// Default: weather (single), full mix (soak or UDS pairs), weather + SF100 Q12 (TCP pairs).
    #[arg(long = "case", value_enum, value_delimiter = ',')]
    cases: Vec<Case>,
    /// Use loopback TCP instead of Unix domain sockets.
    #[arg(long)]
    tcp: bool,
    /// Sirius worker configuration, shared by all trials.
    #[arg(long, env = "DFD_CONFIG")]
    config: PathBuf,
    #[command(flatten)]
    paths: Paths,
    /// Per-query execution deadline, in seconds.
    #[arg(long, default_value = "300", value_parser = clap::value_parser!(u64).range(1..=300))]
    timeout_secs: u64,
    /// Soak limit above first-cycle peak, per rank for both RSS and allocator bytes.
    #[arg(long, default_value = "512")]
    max_drift_mib: u32,
    /// Create a new JSONL file (default: stdout).
    #[arg(long)]
    output: Option<PathBuf>,
}

impl Args {
    fn transport(&self) -> &'static str {
        if self.tcp { "tcp" } else { "uds" }
    }

    fn inputs(&self) -> Result<Vec<Input>> {
        use Case::*;
        let cases: &[Case] = if self.cases.is_empty() {
            match self.mode {
                Mode::Single => &[Weather],
                Mode::Matrix => &[Q3, Q5, Q6, Q1, Q12, Q12Filter],
                Mode::Pairs if self.tcp => &[Weather, Q12Sf100, Q12Sf100Filter],
                _ => Case::value_variants(),
            }
        } else {
            &self.cases
        };
        ensure!(
            self.mode != Mode::Single || cases.len() == 1,
            "single requires one case"
        );
        ensure!(
            self.mode != Mode::Soak || cases.len() >= 2,
            "soak requires a mix of cases"
        );
        ensure!(
            self.mode != Mode::Matrix || cases.contains(&Q6),
            "matrix needs Q6 for priming"
        );
        cases
            .iter()
            .enumerate()
            .map(|(i, case)| {
                ensure!(!cases[..i].contains(case), "duplicate case {case:?}");
                case.load(&self.paths, self.mode == Mode::Matrix)
                    .with_context(|| format!("load {case:?}"))
            })
            .collect()
    }
}

fn emit(out: &mut dyn Write, value: Value) -> Result<()> {
    serde_json::to_writer(&mut *out, &value)?;
    writeln!(out)?;
    out.flush()?;
    Ok(())
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
enum Arm {
    Cold,
    Warm,
    Soak,
}

// One generation per arm. A warm generation primes exactly once, never by
// reusing the process from the cold arm, even for a cold-first pair.
async fn generation(
    args: &Args,
    inputs: &[Input],
    arm: Arm,
    pair: Option<usize>,
    out: &mut dyn Write,
) -> Result<f64> {
    let transport = args.transport();
    let timeout = Duration::from_secs(args.timeout_secs);
    let mut reuse = Reuse::default();
    let start = Instant::now();
    let mut cohort = Cohort::start(args.tcp, &args.config).await?;
    let result: Result<f64> = async {
        let requests = match arm {
            Arm::Cold => 1,
            Arm::Warm if args.mode == Mode::Matrix => inputs.len() + 1,
            Arm::Warm => 2,
            Arm::Soak => SOAK,
        };
        let mut elapsed = 0.;
        for index in 0..requests {
            let input = match (args.mode, index) {
                (Mode::Matrix, 0) => inputs.iter().find(|i| i.case == Case::Q6).context("missing Q6 primer")?,
                (Mode::Matrix, i) => &inputs[i - 1],
                _ => &inputs[index % inputs.len()],
            };
            let prime = matches!(arm, Arm::Warm) && index == 0;
            let warming = matches!(arm, Arm::Soak) && index < inputs.len();
            let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs_f64();
            let planning = Instant::now();
            let sql = input.sql()?;
            let programs = planner::plan(
                &input.root,
                &sql,
                input.dataset,
                input.filter,
                input.build_rows,
            )
            .await?;
            let plan_ms = ms(planning);
            let (batches, metrics) = cohort.run(programs, timeout).await?;
            elapsed = ms(if matches!(arm, Arm::Cold) {
                start
            } else {
                planning
            });

            // No reference checks, state comparisons, logging or teardown
            // are included in the latency above, including on the cold path.
            let rows = input.verify(&batches)?;
            let drift = reuse.observe(&metrics, prime || warming)?;
            emit(
                out,
                json!({
                    "kind": if prime { "prime" } else { "trial" },
                    "start": started,
                    "mode": args.mode, "transport": transport, "case": input.case,
                    "pair": pair, "arm": arm, "request": index + 1, "rows": rows,
                    "setup_ms": cohort.setup_ms, "channels_ms": cohort.channels_ms,
                    "elapsed_ms": (!prime).then_some(elapsed),
                    "plan_ms": (!prime).then_some(plan_ms),
                    "metrics": metrics, "warming": warming, "drift": drift,
                }),
            )?;
            if matches!(arm, Arm::Soak) {
                let limit = i64::from(args.max_drift_mib) << 20;
                for (rank, delta) in drift.iter().enumerate() {
                    ensure!(
                        delta.rss_bytes <= limit && delta.allocated_bytes <= limit,
                        "request {} rank {rank} memory growth exceeds {limit} bytes (RSS {}, allocator {})",
                        index + 1, delta.rss_bytes, delta.allocated_bytes
                    );
                }
            }
        }
        Ok(elapsed)
    }
    .await;

    // Always drain, even on planner, RPC, correctness or output failures.
    let teardown = Instant::now();
    let drained = cohort.drain().await;
    let teardown_ms = ms(teardown);
    if let Err(e) = drained {
        return Err(e.context(match result {
            Ok(_) => "drain failed".to_owned(),
            Err(query) => format!("drain failed after query error: {query:#}"),
        }));
    }
    let elapsed = result?;
    emit(
        out,
        json!({
            "kind": "teardown", "mode": args.mode, "transport": transport, "pair": pair,
            "case": (inputs.len() == 1).then_some(inputs[0].case),
            "arm": arm, "teardown_ms": teardown_ms,
        }),
    )?;
    Ok(elapsed)
}

fn spread(mut values: [f64; PAIRS]) -> Value {
    values.sort_by(f64::total_cmp);
    json!({"min": values[0], "median": values[PAIRS / 2], "max": values[PAIRS - 1]})
}

async fn pairs(args: &Args, input: &Input, out: &mut dyn Write) -> Result<()> {
    let mut cold = [0.; PAIRS];
    let mut warm = [0.; PAIRS];
    let inputs = std::slice::from_ref(input);
    for i in 0..PAIRS {
        let mut arms = [(Arm::Cold, &mut cold[i]), (Arm::Warm, &mut warm[i])];
        if i % 2 == 1 {
            arms.reverse();
        }
        for (arm, elapsed) in arms {
            *elapsed = generation(args, inputs, arm, Some(i + 1), out)
                .await
                .with_context(|| format!("{:?} pair {}", input.case, i + 1))?;
        }
    }
    let delta = std::array::from_fn(|i| cold[i] - warm[i]);
    emit(
        out,
        json!({
            "kind": "summary", "case": input.case, "transport": args.transport(),
            "cold_ms": spread(cold), "warm_ms": spread(warm),
            "cold_minus_warm_ms": spread(delta), "paired_deltas_ms": delta,
        }),
    )
}

pub async fn run() -> Result<()> {
    let args = Args::parse();
    let inputs = args.inputs()?;
    let mut out: Box<dyn Write> = match &args.output {
        Some(path) => {
            Box::new(File::create_new(path).with_context(|| format!("create {}", path.display()))?)
        }
        None => Box::new(io::stdout()),
    };
    emit(
        &mut out,
        json!({
            "kind": "run", "mode": args.mode, "transport": args.transport(),
            "config": args.config, "gpus": dfd_sirius::devices()?, "inputs": inputs,
            "cache_policy": "unmodified", "timeout_secs": args.timeout_secs,
            "max_drift_mib": args.max_drift_mib,
        }),
    )?;
    match args.mode {
        Mode::Matrix => {
            generation(&args, &inputs, Arm::Warm, None, &mut out).await?;
        }
        Mode::Single => {
            generation(&args, &inputs, Arm::Cold, None, &mut out).await?;
        }
        Mode::Pairs => {
            for input in &inputs {
                pairs(&args, input, &mut out).await?;
            }
        }
        Mode::Soak => {
            generation(&args, &inputs, Arm::Soak, None, &mut out).await?;
            emit(
                &mut out,
                json!({
                    "kind": "soak_complete", "queries": SOAK, "warmup_queries": inputs.len(),
                    "stable_workers": true, "max_drift_mib": args.max_drift_mib,
                }),
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use std::sync::Arc;

    #[test]
    fn matrix_uses_sf1000_for_scans_and_joins() -> Result<()> {
        let data = tempfile::tempdir()?;
        let root = data.path().join("sf1000");
        std::fs::create_dir_all(root.join("lineitem"))?;
        let refs = concat!(env!("CARGO_MANIFEST_DIR"), "/sf1000/refs");
        let mut args = Args::try_parse_from([
            "bench",
            "--config",
            "config",
            "--mode",
            "matrix",
            "--tpch",
            data.path().to_str().unwrap(),
            "--join-refs",
            refs,
        ])?;
        let inputs = args.inputs()?;
        use Case::*;
        assert_eq!(
            inputs.iter().map(|i| i.case).collect::<Vec<_>>(),
            [Q3, Q5, Q6, Q1, Q12, Q12Filter]
        );
        for input in &inputs {
            let expected = if matches!(input.case, Q1 | Q6) {
                root.join("lineitem")
            } else {
                root.clone()
            };
            assert_eq!(input.root, expected);
            assert!(!input.sql()?.trim().is_empty());
        }
        assert_eq!(inputs[5].build_rows, 31_162_904);
        assert!(inputs[5].filter && !inputs[4].filter);
        args.cases = vec![Q3, Q5];
        assert!(args.inputs().is_err());
        args.cases = vec![Q6, Q12Sf100];
        assert!(args.inputs().is_err());
        Ok(())
    }

    #[test]
    fn weather_is_an_unordered_multiset_across_batches() -> Result<()> {
        let args = Args::try_parse_from(["bench", "--config", "config", "--weather", "."])?;
        let input = &args.inputs()?[0];
        let keys: ArrayRef = Arc::new(StringArray::from(vec![None, Some("Yes"), Some("No")]));
        let counts: ArrayRef = Arc::new(Int64Array::from(vec![20000, 130000, 250000]));
        let batch = RecordBatch::try_from_iter([("RainToday", keys), ("count", counts)])?;
        assert_eq!(input.verify(&[batch.slice(0, 1), batch.slice(1, 2)])?, 3);
        assert!(
            input
                .verify(&[batch.slice(0, 1), batch.slice(0, 2)])
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn case_names_round_trip_in_json() {
        for case in Case::value_variants() {
            let name = case.to_possible_value().unwrap();
            assert_eq!(json!(case), name.get_name());
        }
    }
}
