// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! Rebuild placement at joins and aggregate boundaries, retaining DataFusion's key projections.
use super::{
    lower::{Graph, Node, col, dtype, err, named, slots, sort},
    tpch::expression,
};
use crate::{
    WORLD,
    pb::{
        Aggregate, Function, Join, Measure, Phase, Program, Projection, RuntimeFilter, Scheme,
        Type, operator::Kind,
    },
};
use datafusion::{
    common::{JoinType, NullEquality, Result},
    physical_plan::{
        ExecutionPlan,
        aggregates::{AggregateExec, AggregateMode},
        coalesce_partitions::CoalescePartitionsExec,
        expressions::Column,
        filter::FilterExec,
        joins::{HashJoinExec, PartitionMode},
        projection::ProjectionExec,
        repartition::RepartitionExec,
        sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
    },
};
use datafusion_distributed::{
    BroadcastExec, DistributedExec, DistributedLeafExec, NetworkBoundary, NetworkBoundaryExt,
    NetworkCoalesceExec,
};
use std::path::Path;
type Names = Vec<String>;
fn as_node<T: ExecutionPlan + 'static>(n: &Node) -> Result<&T> {
    n.downcast_ref::<T>().ok_or_else(|| {
        err(format!(
            "expected {}, got {}",
            std::any::type_name::<T>(),
            n.name()
        ))
    })
}
fn names(n: &Node) -> Names {
    n.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}
fn index(cols: &[String], name: &str) -> Result<usize> {
    cols.iter()
        .position(|v| v == name)
        .ok_or_else(|| err(format!("missing {name} in {cols:?}")))
}

fn equijoin_keys(j: &HashJoinExec) -> Result<Vec<(String, String)>> {
    if j.join_type() != &JoinType::Inner
        || j.null_aware
        || j.null_equality() != NullEquality::NullEqualsNothing
        || j.filter().is_some()
        || j.on().is_empty()
    {
        return Err(err("only non-null-safe inner equijoins are supported"));
    }
    let l = j.left().schema();
    let r = j.right().schema();
    let mut pairs = vec![];
    for (a, b) in j.on() {
        let (left, right) = (l.field(col(a)?), r.field(col(b)?));
        if dtype(left.data_type())? != dtype(right.data_type())? {
            return Err(err("incompatible key types"));
        }
        let pair = (left.name().clone(), right.name().clone());
        if pairs.contains(&pair) {
            return Err(err("duplicate join key pair"));
        }
        pairs.push(pair);
    }
    Ok(pairs)
}
fn reorder(graph: &mut Graph, input: &[String], output: &[String]) -> Result<()> {
    if input != output {
        let refs = slots(input.len());
        let columns = output
            .iter()
            .map(|n| Ok(named(n, refs[index(input, n)?].clone())))
            .collect::<Result<_>>()?;
        graph.emit(Kind::Project(Projection { columns }));
    }
    Ok(())
}

// Traverse only known unary wrappers. Recreate exchange placement at join and
// aggregate boundaries, so a strategy change never stacks two shuffles.
fn strip(mut node: &Node) -> Result<&Node> {
    loop {
        if node.fetch().is_some() {
            return Err(err("unexpected fetch below final sort"));
        }
        if let Some(boundary) = node.as_network_boundary() {
            let s = boundary.input_stage();
            if s.task_count() != WORLD {
                return Err(err("this experiment requires four sender tasks"));
            }
            node = s.local_plan().ok_or_else(|| err("already dispatched"))?;
        } else if node.is::<RepartitionExec>()
            || node.is::<BroadcastExec>()
            || node.is::<CoalescePartitionsExec>()
        {
            node = node.children()[0];
        } else {
            return Ok(node);
        }
    }
}

struct Compiler<'a> {
    g: Graph,
    root: &'a Path,

    partitioned: bool,
    filter_rows: Option<u64>,
}

impl Compiler<'_> {
    fn scan(&mut self, n: &Node, table: &str, rf: Option<&str>) -> Result<Names> {
        let n = strip(n)?;
        let filter = n.downcast_ref::<FilterExec>();
        let leaf = strip(filter.map_or(n, FilterExec::input))?;
        as_node::<DistributedLeafExec>(leaf)?;
        let input = names(leaf);

        self.g.scan(leaf, &self.root.join(table), table)?;
        if let Some(key) = rf {
            self.g.emit(Kind::Probe(RuntimeFilter {
                id: 1,
                key: index(&input, key)? as u32,
                wait: true,
            }));
        }
        if let Some(f) = filter {
            self.g.emit(Kind::Filter(expression(
                f.predicate(),
                &slots(input.len()),
            )?));
            reorder(&mut self.g, &input, &names(n))?;
        }
        Ok(names(n))
    }

    fn relation(&mut self, n: &Node, rf: Option<&str>) -> Result<Names> {
        let n = strip(n)?;
        if let Some(j) = n.downcast_ref::<HashJoinExec>() {
            if rf.is_some() {
                return Err(err("runtime filters must target the probe scan"));
            }
            let mut keys = equijoin_keys(j)?;

            let mut build = j.left();
            let mut probe = j.right();
            let copy = if self.partitioned {
                // Q12: build on filtered lineitem, probe on orders, even when
                // the optimizer has commuted the inner join.
                if keys.len() != 1 {
                    return Err(err("expected order-key join"));
                }
                if keys[0].0 == "o_orderkey" {
                    std::mem::swap(&mut build, &mut probe);
                    let (a, b) = &mut keys[0];
                    std::mem::swap(a, b);
                }
                if keys[0].0 != "l_orderkey" || keys[0].1 != "o_orderkey" {
                    return Err(err("unexpected Q12 join keys"));
                }
                false
            } else {
                match j.partition_mode() {
                    PartitionMode::CollectLeft => true,
                    PartitionMode::Partitioned => false,
                    _ => return Err(err("unresolved join mode")),
                }
            };
            let filter = self.filter_rows.is_some();
            let probe_names = self.relation(probe, filter.then(|| keys[0].1.as_str()))?;
            let probe_keys = keys
                .iter()
                .map(|(_, k)| index(&probe_names, k).map(|i| i as u32))
                .collect::<Result<Vec<_>>>()?;
            if !copy {
                self.g.exchange(Scheme::Hash, &probe_keys, WORLD, &[])?;
            }
            let build_names = self.relation(build, None)?;
            let build_keys = keys
                .iter()
                .map(|(k, _)| index(&build_names, k).map(|i| i as u32))
                .collect::<Result<Vec<_>>>()?;
            if copy {
                self.g.exchange(Scheme::Broadcast, &[], WORLD, &[])?;
            } else {
                self.g.exchange(Scheme::Hash, &build_keys, WORLD, &[])?;
            }
            eprintln!("join build/probe={keys:?} broadcast={copy} runtime_filter={filter}");

            self.g.emit(Kind::Join(Join {
                probe_keys,
                build_keys,
                filter_id: u32::from(filter),
                merge_id: if filter { 1001 } else { 0 },
                build_rows: self.filter_rows.unwrap_or(0),
            }));
            // TPC-H base names are disjoint; reject ambiguity before remapping.
            let mut actual = probe_names;
            actual.extend(build_names);
            if actual
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                != actual.len()
            {
                return Err(err("ambiguous join columns"));
            }

            reorder(&mut self.g, &actual, &names(n))?;
            return Ok(names(n));
        }
        let first = names(n)
            .into_iter()
            .next()
            .ok_or_else(|| err("empty scan"))?;
        let table = match first.split('_').next() {
            Some("l") => "lineitem",
            Some("o") => "orders",
            Some("c") => "customer",
            Some("s") => "supplier",
            Some("n") => "nation",
            Some("r") => "region",
            _ => return Err(err(format!("unexpected scan column {first}"))),
        };
        self.scan(n, table, rf)
    }
}
pub(super) fn lower(
    plan: &Node,
    root: &Path,
    partitioned: bool,
    filter_rows: Option<u64>,
) -> Result<Vec<Program>> {
    as_node::<DistributedExec>(plan)?;
    let head = as_node::<SortPreservingMergeExec>(plan.children()[0])?;
    let final_stage = as_node::<NetworkCoalesceExec>(head.input())?.input_stage();
    if final_stage.task_count() != WORLD {
        return Err(err("unexpected final width"));
    }
    let aliases = as_node::<ProjectionExec>(
        final_stage
            .local_plan()
            .ok_or_else(|| err("remote stage"))?,
    )?;
    let local_sort = as_node::<SortExec>(aliases.input())?;
    let final_agg = as_node::<AggregateExec>(local_sort.input())?;
    let single = final_agg.mode() == &AggregateMode::SinglePartitioned;
    let partial = if single {
        if head.fetch() != Some(10) || local_sort.fetch() != head.fetch() {
            return Err(err("expected local and global Top-10"));
        }
        final_agg
    } else {
        let a = as_node::<AggregateExec>(strip(final_agg.input())?)?;
        if final_agg.mode() != &AggregateMode::FinalPartitioned
            || a.mode() != &AggregateMode::Partial
            || head.fetch().is_some()
            || local_sort.fetch().is_some()
        {
            return Err(err("expected partial/final aggregation without limit"));
        }
        a
    };
    if !partial.group_expr().is_single()
        || partial.limit_options().is_some()
        || partial.filter_expr().iter().any(Option::is_some)
        || partial.aggr_expr().len() != final_agg.aggr_expr().len()
    {
        return Err(err("expected partial/final group"));
    }
    let mut c = Compiler {
        g: Graph::new(),
        root,
        partitioned,
        filter_rows,
    };
    let cols = c.relation(partial.input(), None)?;
    let input = slots(cols.len());
    let groups = partial.group_expr().expr();
    let mut columns = vec![];
    for (k, label) in groups {
        columns.push(named(label, expression(k, &input)?));
    }
    if single {
        let join = as_node::<HashJoinExec>(strip(partial.input())?)?;
        if !groups.iter().any(|(_, k)| k == "l_orderkey")
            || join.on().len() != 1
            || join.partition_mode() != &PartitionMode::Partitioned
            || ![&join.on()[0].0, &join.on()[0].1].iter().any(|e| {
                e.downcast_ref::<Column>()
                    .is_some_and(|v| v.name() == "l_orderkey")
            })
        {
            return Err(err(
                "cannot prove that each order group belongs to one rank",
            ));
        }
    }

    let mut measures = vec![];
    for (i, m) in partial.aggr_expr().iter().enumerate() {
        let args = m.expressions();
        if m.fun().name() != "sum"
            || m.is_distinct()
            || args.len() != 1
            || !m.order_bys().is_empty()
        {
            return Err(err("only simple SUM measures supported"));
        }
        let ty = dtype(&args[0].data_type(&partial.input().schema())?)?;
        if !matches!(ty, Type::Int64 | Type::Double) {
            return Err(err("expected Int64 or Double SUM"));
        }

        let input_index = columns.len() as u32;
        columns.push(named(format!("value{i}"), expression(&args[0], &input)?));
        measures.push(Measure {
            name: format!("sum{i}"),
            function: Function::Sum as i32,
            input: input_index,
            dtype: ty as i32,
        });
    }
    let refs = slots(columns.len());
    c.g.emit(Kind::Project(Projection { columns }));
    if single {
        c.g.emit(Kind::Aggregate(Aggregate {
            groups: (0..groups.len() as u32).collect(),
            measures,
            phase: Phase::Single as i32,
        }));
    } else {
        c.g.aggregate(groups.len(), measures, WORLD)?;
    }
    let columns = aliases
        .expr()
        .iter()
        .zip(plan.schema().fields())
        .map(|(e, f)| Ok(named(f.name(), expression(&e.expr, &refs)?)))
        .collect::<Result<_>>()?;
    c.g.emit(Kind::Project(Projection { columns }));
    let order = sort(head)?;
    // Only complete groups are eligible for local truncation.
    if head.fetch().is_some() {
        c.g.emit(Kind::Sort(order.clone()));
    }
    c.g.gather()?;
    c.g.emit(Kind::Sort(order));
    c.g.finish()
}
