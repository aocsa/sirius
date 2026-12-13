// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! Lower single-table aggregates and inline DataFusion's projection slots.
use super::lower::{Graph, Node, col, err, named, slots, sort};
use crate::{
    WORLD,
    pb::{
        Expr as WireExpr, Function, Measure, Program, Projection, Term, Type, operator::Kind,
        term::Value,
    },
};
use datafusion::{
    arrow::datatypes::DataType,
    common::{Result, ScalarValue},
    logical_expr::Operator,
    physical_plan::{
        ExecutionPlan, Partitioning, PhysicalExpr,
        aggregates::{AggregateExec, AggregateMode},
        coalesce_partitions::CoalescePartitionsExec,
        expressions::{BinaryExpr, CaseExpr, Column, InListExpr, Literal},
        filter::FilterExec,
        projection::ProjectionExec,
        repartition::RepartitionExec,
        sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
    },
};
use datafusion_distributed::{
    DistributedExec, NetworkBoundary, NetworkCoalesceExec, NetworkShuffleExec, Stage,
};
use std::{path::Path, sync::Arc};
type Expr = Arc<dyn PhysicalExpr>;
fn node<T: ExecutionPlan + 'static>(n: &Node) -> Result<&T> {
    if n.fetch().is_some() {
        return Err(err("limits unsupported"));
    }
    n.downcast_ref::<T>().ok_or_else(|| {
        err(format!(
            "expected {}, got {}",
            std::any::type_name::<T>(),
            n.name()
        ))
    })
}
fn local(stage: &Stage) -> Result<&Node> {
    stage.local_plan().ok_or_else(|| err("already dispatched"))
}
fn identity(n: &Node) -> Result<&Node> {
    let p = node::<ProjectionExec>(n)?;
    if p.expr().len() != p.input().schema().fields().len()
        || p.expr()
            .iter()
            .enumerate()
            .any(|(i, e)| col(&e.expr).ok() != Some(i))
    {
        return Err(err("only final aliases supported"));
    }
    Ok(p.input())
}

// An entry in slots is the prefix-encoded expression for one output slot of the
// preceding projection. Inline it so column references belong to the filtered scan.

pub(super) fn expression(e: &Expr, slots: &[WireExpr]) -> Result<WireExpr> {
    let mut terms = vec![];
    append(e, slots, &mut terms)?;
    Ok(WireExpr { terms })
}

fn op(tag: &str) -> Term {
    Term {
        value: Some(Value::Op(tag.into())),
    }
}

fn append(e: &Expr, slots: &[WireExpr], terms: &mut Vec<Term>) -> Result<()> {
    if let Some(c) = e.downcast_ref::<Column>() {
        let slot = slots
            .get(c.index())
            .ok_or_else(|| err("bad column index"))?;
        terms.extend_from_slice(&slot.terms);
    } else if let Some(v) = e.downcast_ref::<Literal>() {
        let value = match v.value() {
            ScalarValue::Int64(Some(x)) => Value::Integer(*x),
            ScalarValue::Float64(Some(x)) => Value::Real(*x),
            ScalarValue::Date32(Some(x)) => Value::Date(*x),
            ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Value::Text(s.clone()),
            other => return Err(err(format!("unsupported literal: {other:?}"))),
        };
        terms.push(Term { value: Some(value) });
    } else if let Some(case) = e.downcast_ref::<CaseExpr>() {
        let [(cond, yes)] = case.when_then_expr() else {
            return Err(err("expected one WHEN"));
        };
        if case.expr().is_some() {
            return Err(err("expected searched CASE"));
        }
        terms.push(op("?"));
        for arg in [
            cond,
            yes,
            case.else_expr().ok_or_else(|| err("missing ELSE"))?,
        ] {
            append(arg, slots, terms)?;
        }
    } else if let Some(list) = e.downcast_ref::<InListExpr>() {
        if list.negated() || !(1..=16).contains(&list.list().len()) {
            return Err(err("unsupported IN"));
        }
        for (i, item) in list.list().iter().enumerate() {
            if i + 1 < list.list().len() {
                terms.push(op("|"));
            }
            terms.push(op("="));
            append(list.expr(), slots, terms)?;
            append(item, slots, terms)?;
        }
    } else if let Some(bin) = e.downcast_ref::<BinaryExpr>() {
        let tag = match bin.op() {
            Operator::Or => "|",
            Operator::Eq => "=",
            Operator::NotEq => "!",
            Operator::And => "&",
            Operator::Lt => "<",
            Operator::LtEq => "L",
            Operator::Gt => ">",
            Operator::GtEq => "G",
            Operator::Plus => "+",
            Operator::Minus => "-",
            Operator::Multiply => "*",
            op => return Err(err(format!("unsupported binary op {op}"))),
        };
        terms.push(op(tag));
        append(bin.left(), slots, terms)?;
        append(bin.right(), slots, terms)?;
    } else {
        return Err(err(format!("unsupported expression {e}")));
    }
    Ok(())
}

fn aggregate(n: &Node, mode: AggregateMode) -> Result<&AggregateExec> {
    let a = node::<AggregateExec>(n)?;
    if a.mode() != &mode
        || !a.group_expr().is_single()
        || a.limit_options().is_some()
        || a.filter_expr().iter().any(Option::is_some)
        || a.aggr_expr()
            .iter()
            .any(|m| m.is_distinct() || !m.order_bys().is_empty())
    {
        return Err(err("unsupported aggregate options"));
    }
    Ok(a)
}

pub(super) fn lineitem(plan: &Node, root: &Path) -> Result<Vec<Program>> {
    node::<DistributedExec>(plan)?;
    let head = plan.children()[0];
    // Q1: local sort + ordered merge can be replaced by a single global sort
    // after gathering the small grouped result. Q6: final SUM runs on rank 0.
    let (source, partial, final_agg, merge_width, order) =
        if let Some(order) = head.downcast_ref::<SortPreservingMergeExec>() {
            if order.fetch().is_some() {
                return Err(err("top-k unsupported"));
            }
            let merge = order
                .input()
                .downcast_ref::<NetworkCoalesceExec>()
                .map(NetworkBoundary::input_stage);
            let subtree = merge.map(local).transpose()?.unwrap_or(order.input());
            let sort_order = sort(order)?;
            let sort = node::<SortExec>(identity(subtree)?)?;
            let last = aggregate(sort.input(), AggregateMode::FinalPartitioned)?;
            let scan = node::<NetworkShuffleExec>(last.input())?.input_stage();
            let hash = node::<RepartitionExec>(local(scan)?)?;
            let Partitioning::Hash(keys, _) = hash.partitioning() else {
                return Err(err("expected hash"));
            };
            if merge.is_some_and(|m| {
                m.query_id() != scan.query_id()
                    || m.num() == scan.num()
                    || !(2..=4).contains(&m.task_count())
            }) || keys.is_empty()
                || keys.len() != last.group_expr().expr().len()
                || keys.iter().enumerate().any(|(i, k)| col(k).ok() != Some(i))
                || last
                    .group_expr()
                    .expr()
                    .iter()
                    .enumerate()
                    .any(|(i, (k, _))| col(k).ok() != Some(i))
            {
                return Err(err("unsupported distributed grouping"));
            }
            (
                scan,
                aggregate(hash.input(), AggregateMode::Partial)?,
                last,
                merge.map_or(1, Stage::task_count),
                Some(sort_order),
            )
        } else {
            let last = aggregate(identity(head)?, AggregateMode::Final)?;
            let collect = node::<CoalescePartitionsExec>(last.input())?;
            let scan = node::<NetworkCoalesceExec>(collect.input())?.input_stage();
            if !last.group_expr().expr().is_empty() {
                return Err(err("expected scalar aggregate"));
            }
            (
                scan,
                aggregate(local(scan)?, AggregateMode::Partial)?,
                last,
                1,
                None,
            )
        };
    let groups = partial.group_expr().expr();
    let output = plan.schema();
    if source.task_count() != WORLD
        || groups.len() != final_agg.group_expr().expr().len()
        || partial.aggr_expr().len() != final_agg.aggr_expr().len()
        || output.fields().len() != groups.len() + partial.aggr_expr().len()
    {
        return Err(err("incompatible partial and final schemas"));
    }
    let project = partial.input().downcast_ref::<ProjectionExec>();
    let filter = node::<FilterExec>(project.map_or(partial.input(), |p| p.input()))?;
    let leaf = filter.input();

    let mut graph = Graph::new();
    graph.scan(leaf, root, "lineitem")?;
    let mut slots = slots(leaf.schema().fields().len());
    graph.emit(Kind::Filter(expression(filter.predicate(), &slots)?));
    if let Some(indices) = filter.projection() {
        slots = indices.iter().map(|&i| slots[i].clone()).collect();
    }
    if let Some(p) = project {
        if p.fetch().is_some() {
            return Err(err("projection limit unsupported"));
        }
        slots = p
            .expr()
            .iter()
            .map(|e| expression(&e.expr, &slots))
            .collect::<Result<_>>()?;
    }

    let mut columns = vec![];
    for (i, (key, _)) in groups.iter().enumerate() {
        columns.push(named(output.field(i).name(), expression(key, &slots)?));
    }
    let mut measures = vec![];
    for (i, m) in partial.aggr_expr().iter().enumerate() {
        let args = m.expressions();
        let [arg] = args.as_slice() else {
            return Err(err("expected one aggregate argument"));
        };
        let name = m.fun().name();
        if name != final_agg.aggr_expr()[i].fun().name() {
            return Err(err("aggregate state mismatch"));
        }
        let (function, dtype, input) = match name {
            "count"
                if arg
                    .downcast_ref::<Literal>()
                    .is_some_and(|x| !x.value().is_null()) =>
            {
                (Function::CountStar, Type::Int64, 0)
            }
            "sum" | "avg"
                if arg.data_type(partial.input().schema().as_ref())? == DataType::Float64 =>
            {
                let input = columns.len() as u32;
                columns.push(named(format!("_arg{input}"), expression(arg, &slots)?));
                (
                    if name == "sum" {
                        Function::Sum
                    } else {
                        Function::Avg
                    },
                    Type::Double,
                    input,
                )
            }
            _ => return Err(err(format!("unsupported measure {name}({arg})"))),
        };
        measures.push(Measure {
            name: output.field(groups.len() + i).name().clone(),
            function: function as i32,
            dtype: dtype as i32,
            input,
        });
    }
    graph.emit(Kind::Project(Projection { columns }));
    graph.aggregate(groups.len(), measures, merge_width)?;
    if merge_width > 1 {
        graph.gather()?;
    }
    if let Some(order) = order {
        graph.emit(Kind::Sort(order));
    }
    graph.finish()
}
