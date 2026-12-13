// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! These real-data tests construct C plans but never open an engine.
use anyhow::Result;
use dfd_sirius::{
    compile,
    pb::{operator::Kind, *},
    planner,
};
use std::{env, fs, path::PathBuf};

fn data(var: &str) -> Result<PathBuf> {
    Ok(env::var(var)?.into())
}

async fn lower(root: PathBuf, sql: String, dataset: &str, rows: u64) -> Result<Vec<Kind>> {
    let programs = planner::plan(&root, &sql, dataset, rows != 0, rows).await?;
    compile::validate(&programs)?;
    Ok(programs
        .into_iter()
        .next()
        .unwrap()
        .ops
        .into_iter()
        .map(|op| op.kind.unwrap())
        .collect())
}

fn exchanges(ops: &[Kind]) -> Vec<&Exchange> {
    ops.iter()
        .filter_map(|op| match op {
            Kind::Exchange(e) => Some(e),
            _ => None,
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires DFD_WEATHER"]
async fn weather_reduces_four_to_two_to_one() -> Result<()> {
    let sql = "SELECT RainToday, count(*) FROM weather GROUP BY RainToday";
    let ops = lower(data("DFD_WEATHER")?, sql.into(), "weather", 0).await?;
    let edges = exchanges(&ops);
    assert_eq!(edges.len(), 2);
    assert_eq!(
        (edges[0].senders, edges[0].ranks.as_slice()),
        (4, &[0, 1][..])
    );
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
    assert_eq!(
        edge.states
            .iter()
            .filter(|s| s.function() == Function::Avg)
            .count(),
        3
    );
    let final_inputs: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            Kind::Aggregate(a) if a.phase() == Phase::Final => Some(&a.measures),
            _ => None,
        })
        .flatten()
        .map(|m| m.input)
        .collect();
    assert_eq!(final_inputs, [2, 3, 4, 5, 6, 8, 10, 12]);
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
    assert!(
        matches!(&ops[ops.len()-2],Kind::Aggregate(a) if a.groups.is_empty() && a.phase()==Phase::Final)
    );
    Ok(())
}

async fn joins(query: u8, rows: u64) -> Result<Vec<Kind>> {
    let sql = fs::read_to_string(data("DFD_JOIN_REFS")?.join(format!("sf10/q{query}.sql")))?;
    let dataset = if query == 12 { "q12" } else { "joins" };
    lower(data("DFD_TPCH")?.join("sf10"), sql, dataset, rows).await
}

#[tokio::test]
#[ignore = "requires DFD_TPCH and DFD_JOIN_REFS"]
async fn q3_truncates_only_complete_groups_then_merges_top_ten() -> Result<()> {
    let ops = joins(3, 0).await?;
    assert_eq!(
        ops.iter().filter(|op| matches!(op, Kind::Join(_))).count(),
        2
    );
    assert!(
        ops.iter()
            .any(|op| matches!(op,Kind::Aggregate(a) if a.phase()==Phase::Single))
    );
    let [
        Kind::Sort(local),
        Kind::Exchange(e),
        Kind::Sort(global),
        Kind::Output(_),
    ] = &ops[ops.len() - 4..]
    else {
        panic!("expected local and global Top-N around a gather");
    };
    assert_eq!(local.limit, 10);
    assert_eq!(local, global);
    assert_eq!(e.scheme(), Scheme::Gather);
    Ok(())
}

#[tokio::test]
#[ignore = "requires DFD_TPCH and DFD_JOIN_REFS"]
async fn q5_broadcasts_three_build_sides_and_hashes_group_states() -> Result<()> {
    let ops = joins(5, 0).await?;
    let edges = exchanges(&ops);
    assert_eq!(
        ops.iter().filter(|op| matches!(op, Kind::Join(_))).count(),
        5
    );
    assert_eq!(
        edges
            .iter()
            .filter(|e| e.scheme() == Scheme::Broadcast)
            .count(),
        3
    );
    let group = edges[edges.len() - 2];
    assert_eq!(group.scheme(), Scheme::Hash);
    assert_eq!(group.states[0].function(), Function::Sum);
    assert_eq!(edges.last().unwrap().scheme(), Scheme::Gather);
    Ok(())
}

#[tokio::test]
#[ignore = "requires DFD_TPCH and DFD_JOIN_REFS"]
async fn q12_filter_does_not_change_join_placement() -> Result<()> {
    let off = joins(12, 0).await?;
    let build = joins(12, 310_803).await?;
    assert_eq!(exchanges(&off), exchanges(&build));
    assert!(
        exchanges(&build)[..2]
            .iter()
            .all(|e| e.scheme() == Scheme::Hash)
    );
    assert!(!off.iter().any(|op| matches!(op, Kind::Probe(_))));
    assert!(
        build
            .iter()
            .any(|op| matches!(op,Kind::Probe(p) if p.wait && p.id==1))
    );
    assert!(build.iter().any(
        |op| matches!(op,Kind::Join(j) if j.filter_id==1 && j.merge_id!=0 && j.build_rows==310_803)
    ));
    Ok(())
}
