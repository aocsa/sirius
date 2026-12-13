// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! These real-data tests construct C plans but never open an engine.
use anyhow::Result;
use dfd_sirius::{compile, pb::{operator::Kind, *}, planner};
use std::{env, fs, path::PathBuf};

fn data(var: &str) -> Result<PathBuf> {
    Ok(env::var(var)?.into())
}

async fn lower(root: PathBuf, sql: String, dataset: &str, rows: u64) -> Result<Vec<Kind>> {
    let programs = planner::plan(&root, &sql, dataset, rows != 0, rows).await?;
    compile::validate(&programs)?;
    Ok(programs.into_iter().next().unwrap().ops.into_iter().map(|op| op.kind.unwrap()).collect())
}

fn exchanges(ops: &[Kind]) -> Vec<&Exchange> {
    ops.iter().filter_map(|op| match op {
        Kind::Exchange(e) => Some(e),
        _ => None,
    }).collect()
}

#[tokio::test]
#[ignore = "requires DFD_WEATHER"]
async fn weather_reduces_four_to_two_to_one() -> Result<()> {
    let sql = "SELECT RainToday, count(*) FROM weather GROUP BY RainToday";
    let ops = lower(data("DFD_WEATHER")?, sql.into(), "weather", 0).await?;
    let edges = exchanges(&ops);
    assert_eq!(edges.len(), 2);
    assert_eq!((edges[0].senders, edges[0].ranks.as_slice()), (4, &[0, 1][..]));
    assert_eq!(edges[0].scheme(), Scheme::Hash);
    assert_eq!(edges[0].states[0].function(), Function::CountStar);
    assert_eq!((edges[1].senders, edges[1].ranks.as_slice()), (2, &[0][..]));
    assert_eq!(edges[1].scheme(), Scheme::Gather);
    Ok(())
}

async fn lineitem(query: u8) -> Result<Vec<Kind>> {
    let root = data("DFD_SF1")?;
    let sql = fs::read_to_string(root.join(format!("q{query}.sql")))?;
    lower(root.join("lineitem"), sql, "lineitem", 0).await
}

#[tokio::test]
#[ignore = "requires DFD_SF1"]
async fn q1_carries_sum_and_count_per_average() -> Result<()> {
    let ops = lineitem(1).await?;
    let edge = exchanges(&ops)[0];
    assert_eq!(edge.scheme(), Scheme::Hash);
    assert_eq!(edge.keys, [0, 1]);
    assert_eq!(edge.states.iter().filter(|s| s.function()==Function::Avg).count(), 3);
    let final_inputs: Vec<_> = ops.iter().filter_map(|op| match op {
        Kind::Aggregate(a) if a.phase()==Phase::Final => Some(&a.measures),
        _ => None,
    }).flatten().map(|m|m.input).collect();
    assert_eq!(final_inputs, [2,3,4,5,6,8,10,12]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires DFD_SF1"]
async fn q6_gathers_only_scalar_sum_states() -> Result<()> {
    let ops = lineitem(6).await?;
    let edges = exchanges(&ops);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].scheme(), Scheme::Gather);
    assert_eq!(edges[0].states.len(), 1);
    assert_eq!(edges[0].states[0].function(), Function::Sum);
    assert!(matches!(&ops[ops.len()-2],Kind::Aggregate(a) if a.groups.is_empty() && a.phase()==Phase::Final));
    Ok(())
}
