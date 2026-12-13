// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! Plan once with DataFusion Distributed, without dispatching DataFusion tasks.
mod extract;
mod joins;
mod lower;
mod tpch;

use crate::{WORLD, pb::Program};
use anyhow::{Context, Result, bail, ensure};
use datafusion::{
    common::DataFusionError,
    execution::{SessionStateBuilder, context::SQLOptions},
    prelude::{ParquetReadOptions, SessionConfig, SessionContext},
};
use datafusion_distributed::{DistributedExt, SessionStateBuilderExt, WorkerResolver};
use std::path::Path;
use url::Url;

// Only the resolver's cardinality is used. The coordinator owns the actual channels.
struct Ranks;
impl WorkerResolver for Ranks {
    fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
        (0..WORLD)
            .map(|rank| {
                Url::parse(&format!("http://rank-{rank}.invalid"))
                    .map_err(|e| DataFusionError::Plan(e.to_string()))
            })
            .collect()
    }
}

/// `root` is a single table directory for weather/lineitem, or the parent
/// of the table directories for joins/q12. Programs are returned in rank order.
pub async fn plan(
    root: &Path,
    sql: &str,
    dataset: &str,
    filter: bool,
    build_rows: u64,
) -> Result<Vec<Program>> {
    let joins = matches!(dataset, "joins" | "q12");
    let factor = match dataset {
        // At SF1 this gives Q1 a single final aggregator. Q6 is scalar.
        "weather" | "lineitem" => 2.0,
        "joins" | "q12" => 1.0,
        _ => bail!("unknown dataset {dataset}"),
    };
    ensure!(
        !filter || dataset == "q12",
        "only q12 supports a runtime filter"
    );
    ensure!(
        !filter || build_rows > 0,
        "filter merge requires global build rows"
    );
    let root = root.canonicalize()?;
    let mut config = SessionConfig::new().with_target_partitions(WORLD);
    config.options_mut().sql_parser.enable_ident_normalization = false;
    config.options_mut().execution.parquet.pushdown_filters = false;
    if joins {
        let opt = &mut config.options_mut().optimizer;
        opt.enable_join_dynamic_filter_pushdown = false;
        opt.enable_topk_dynamic_filter_pushdown = false;
    }
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_distributed_worker_resolver(Ranks)
        .with_distributed_planner()
        .with_distributed_dynamic_task_count(false)?
        .with_distributed_file_scan_config_bytes_per_partition(1)?
        .with_distributed_cardinality_effect_task_scale_factor(factor)?
        .build();
    let ctx = SessionContext::from(state);
    let tables: &[&str] = match dataset {
        "joins" => &[
            "orders", "lineitem", "customer", "supplier", "nation", "region",
        ],
        "q12" => &["orders", "lineitem"],
        _ => &[dataset],
    };
    for &name in tables {
        let dir = if joins { root.join(name) } else { root.clone() };
        if dataset == "joins" && !dir.try_exists()? {
            continue;
        }
        ctx.register_parquet(
            name,
            dir.to_str().context("non-UTF-8 table directory")?,
            ParquetReadOptions::default(),
        )
        .await?;
    }
    let df = ctx
        .sql_with_options(
            sql,
            SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false),
        )
        .await?;
    let physical = df.create_physical_plan().await?;
    Ok(match dataset {
        "weather" => extract::weather(&physical, &root)?,
        "lineitem" => tpch::lineitem(&physical, &root)?,
        _ => joins::lower(
            &physical,
            &root,
            dataset == "q12",
            filter.then_some(build_rows),
        )?,
    })
}
