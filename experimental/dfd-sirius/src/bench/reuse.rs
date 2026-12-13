// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize, PartialEq)]
struct Identity {
    pid: u32,
    engine_id: u64,
    pool_id: u64,
    exchange_id: u64,
    connections: u64,
}

#[derive(Debug, Deserialize)]
struct Worker {
    #[serde(flatten)]
    identity: Identity,
    active_queries: u64,
    rss_bytes: i64,
    allocated_bytes: i64,
}

// The coordinator returns metrics in GPU rank order, not completion order.
type Workers = [Worker; 4];

#[derive(Serialize)]
pub(super) struct Drift {
    pub rss_bytes: i64,
    pub allocated_bytes: i64,
}

#[derive(Default)]
pub(super) struct Reuse {
    baseline: Option<Workers>,
}

impl Reuse {
    /// During warm-up retain each rank's high-water marks for the full mix.
    /// Thereafter compare to that fixed envelope, not the previous request.
    pub fn observe(&mut self, metrics: &Value, warming: bool) -> Result<Vec<Drift>> {
        let workers: Workers = serde_json::from_value(metrics["workers"].clone())
            .context("expected metrics for four ranks")?;
        let mut drift = Vec::new();
        for (rank, worker) in workers.iter().enumerate() {
            let id = &worker.identity;
            ensure!(
                id.pid != 0 && workers[..rank].iter().all(|w| w.identity.pid != id.pid),
                "missing or duplicate PID on rank {rank}"
            );
            ensure!(
                id.engine_id != 0 && id.pool_id != 0 && id.exchange_id != 0 && id.connections == 1,
                "missing persistent identity on rank {rank}: {id:?}"
            );
            ensure!(
                worker.active_queries == 0,
                "rank {rank} did not retire the query"
            );
            ensure!(
                worker.rss_bytes > 0 && worker.allocated_bytes >= 0,
                "invalid memory counters on rank {rank}"
            );
            if let Some(baseline) = &mut self.baseline {
                let base = &mut baseline[rank];
                ensure!(
                    base.identity == *id,
                    "rank {rank} identity changed from {:?} to {id:?}",
                    base.identity
                );
                if warming {
                    base.rss_bytes = base.rss_bytes.max(worker.rss_bytes);
                    base.allocated_bytes = base.allocated_bytes.max(worker.allocated_bytes);
                } else {
                    drift.push(Drift {
                        rss_bytes: worker.rss_bytes - base.rss_bytes,
                        allocated_bytes: worker.allocated_bytes - base.allocated_bytes,
                    });
                }
            }
        }
        self.baseline.get_or_insert(workers);
        Ok(drift)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn metrics() -> Value {
        let workers: Vec<_> = (1..=4)
            .map(|pid| {
                json!({
                    "pid": pid, "engine_id": 5, "pool_id": 6, "exchange_id": 7, "connections": 1,
                    "active_queries": 0, "rss_bytes": 120, "allocated_bytes": 10
                })
            })
            .collect();
        json!({"workers": workers})
    }

    #[test]
    fn rejects_replacement_reconnection_and_live_queries() {
        for field in [
            "pid",
            "engine_id",
            "pool_id",
            "exchange_id",
            "connections",
            "active_queries",
        ] {
            let mut state = Reuse::default();
            let mut m = metrics();
            state.observe(&m, true).unwrap();
            m["workers"][2][field] = json!(20);
            assert!(state.observe(&m, false).is_err(), "{field}");
        }
    }

    #[test]
    fn drift_is_against_fixed_per_rank_high_water() {
        let mut state = Reuse::default();
        let mut m = metrics();
        state.observe(&m, true).unwrap();
        m["workers"][0]["rss_bytes"] = json!(150);
        m["workers"][1]["allocated_bytes"] = json!(3);
        state.observe(&m, true).unwrap();
        for n in [140, 175] {
            m["workers"][0]["rss_bytes"] = json!(n);
            let drift = state.observe(&m, false).unwrap();
            assert_eq!(drift[0].rss_bytes, n - 150);
            assert_eq!(drift[1].allocated_bytes, -7);
        }
    }
}
