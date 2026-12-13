// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
use sirius::{ContextConfigBuilder, DataType, Field, Plan, PlanNode, Schema, Session};
use std::{collections::BTreeMap, time::Duration};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or("expected a Parquet path")?;
    let yaml = args.next().ok_or("expected a Sirius YAML config path")?;
    let config = ContextConfigBuilder::from_yaml(yaml)?.build()?;
    let schema = Schema::new(&[Field {
        name: "id",
        data_type: DataType::Int64,
        nullable: true,
    }])?;
    let scan = PlanNode::scan_parquet(path, &schema)?;
    let plans = [Plan::from_root(&scan)?];
    let mut session = Session::open(&config, 0, &[])?;
    for query in 1..=2 {
        let run = session.prepare(query, Duration::from_secs(60), &plans, &BTreeMap::new())?;
        let reader = run.wait()?.ok_or("missing local output")?;
        let mut rows = 0;
        for batch in reader {
            rows += batch?.num_rows();
        }
        println!("query {query}: {rows} rows, {:?}", session.metrics()?);
    }
    Ok(())
}
