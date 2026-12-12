mod extract;
mod joins;
mod lower;
mod tpch;

use async_trait::async_trait;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use datafusion_distributed::{
    DistributedExt, SessionStateBuilderExt, WorkerResolver, display_plan_ascii,
};
use std::path::Path;
use url::Url;

// Only the number of available ranks is needed. No DataFusion RPC server is used.
struct Ranks(usize);
#[async_trait]
impl WorkerResolver for Ranks {
    fn get_urls(&self) -> Result<Vec<Url>> {
        Ok((0..self.0)
            .map(|i| Url::parse(&format!("http://127.0.0.1:{}", 30000 + i)).unwrap())
            .collect())
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let [_, dir, scale, sql, rest @ ..] = args.as_slice() else {
        return Err(DataFusionError::Plan(
            "usage: weather-planner PARQUET_DIR FACTOR SQL [lineitem|joins]".into(),
        ));
    };
    let root = Path::new(dir).canonicalize()?;
    let table = match rest {
        [] => "weather",
        [t] if t == "lineitem" => "lineitem",
        [t] if t == "joins" => "joins",
        _ => return Err(DataFusionError::Plan("unknown dataset".into())),
    };
    let factor: f64 = scale
        .parse()
        .map_err(|_| DataFusionError::Plan("invalid scale".into()))?;
    if !factor.is_finite() || factor < 1.0 {
        return Err(DataFusionError::Plan(
            "expected a finite factor >= 1".into(),
        ));
    }
    let mut config = SessionConfig::new().with_target_partitions(4);
    config.options_mut().sql_parser.enable_ident_normalization = false;
    config.options_mut().execution.parquet.pushdown_filters = false;
    if table == "joins" {
        let opt = &mut config.options_mut().optimizer;
        opt.enable_join_dynamic_filter_pushdown = false;
        opt.enable_topk_dynamic_filter_pushdown = false;
    }
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_distributed_worker_resolver(Ranks(4))
        .with_distributed_planner()
        .with_distributed_dynamic_task_count(false)?
        .with_distributed_file_scan_config_bytes_per_partition(1)?
        .with_distributed_cardinality_effect_task_scale_factor(factor)?
        .build();
    let ctx = SessionContext::from(state);
    let tables: &[&str] = if table == "joins" {
        &[
            "orders", "lineitem", "customer", "supplier", "nation", "region",
        ]
    } else {
        &[table]
    };
    for &name in tables {
        let dir = if table == "joins" {
            root.join(name)
        } else {
            root.clone()
        };
        if table == "joins" && !dir.exists() {
            continue;
        }
        ctx.register_parquet(
            name,
            dir.to_str()
                .ok_or_else(|| DataFusionError::Plan("non UTF-8 path".into()))?,
            ParquetReadOptions::default(),
        )
        .await?;
    }
    let df = ctx
        .sql_with_options(
            sql,
            datafusion::execution::context::SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false),
        )
        .await?;
    let plan = df.create_physical_plan().await?;
    eprintln!(
        "SQL: {sql}\nranks=4 local_partitions=4 scan_budget=1 factor={factor} dynamic_task_count=false"
    );
    eprintln!("{}", display_plan_ascii(plan.as_ref(), false));
    if table == "joins" {
        return joins::dispatch(&plan, &root);
    }
    if table == "lineitem" {
        return tpch::dispatch(&plan, &root);
    }
    let stages = extract::inspect(&plan, &root)?;
    lower::dispatch(stages)
}
