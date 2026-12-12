//! TPA1: a filtered Parquet scan, optional hash merge, then a single destination.
//! All expressions are lowered from physical nodes, never selected by query number.
use crate::{
    extract::scan_inputs,
    lower::{text, word},
};
use datafusion::{
    arrow::datatypes::DataType,
    common::{DataFusionError, Result, ScalarValue},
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
use std::{
    io::{self, Write},
    path::Path,
    sync::Arc,
};

type Node = Arc<dyn ExecutionPlan>;
type Expr = Arc<dyn PhysicalExpr>;
fn err(reason: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(reason.into())
}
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
fn column(e: &Expr) -> Result<usize> {
    e.downcast_ref::<Column>()
        .map(Column::index)
        .ok_or_else(|| err("expected column"))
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
            .any(|(i, e)| column(&e.expr).ok() != Some(i))
    {
        return Err(err("only final aliases supported"));
    }
    Ok(p.input())
}

// An entry in slots is the prefix-encoded expression for one output slot of the
// preceding projection. Inline it so column references belong to the filtered scan.
pub(crate) fn expression(e: &Expr, slots: &[Vec<u8>]) -> Result<Vec<u8>> {
    let mut b = vec![];
    if let Some(c) = e.downcast_ref::<Column>() {
        return slots
            .get(c.index())
            .cloned()
            .ok_or_else(|| err("bad column index"));
    } else if let Some(v) = e.downcast_ref::<Literal>() {
        match v.value() {
            ScalarValue::Int64(Some(x)) => {
                b.push(b'i');
                b.extend(x.to_le_bytes())
            }
            ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
                b.push(b's');
                text(&mut b, s)?;
            }
            ScalarValue::Float64(Some(x)) => {
                b.push(b'f');
                b.extend(x.to_le_bytes())
            }
            ScalarValue::Date32(Some(x)) => {
                b.push(b'd');
                b.extend(x.to_le_bytes())
            }
            other => return Err(err(format!("unsupported literal: {other:?}"))),
        }
    } else if let Some(case) = e.downcast_ref::<CaseExpr>() {
        let [(cond, yes)] = case.when_then_expr() else {
            return Err(err("expected one WHEN"));
        };
        if case.expr().is_some() {
            return Err(err("expected searched CASE"));
        }
        b.push(b'?');
        for arg in [
            cond,
            yes,
            case.else_expr().ok_or_else(|| err("missing ELSE"))?,
        ] {
            b.extend(expression(arg, slots)?);
        }
    } else if let Some(list) = e.downcast_ref::<InListExpr>() {
        if list.negated() || !(1..=16).contains(&list.list().len()) {
            return Err(err("unsupported IN"));
        }
        for (i, item) in list.list().iter().enumerate() {
            if i + 1 < list.list().len() {
                b.push(b'|')
            }
            b.push(b'=');
            b.extend(expression(list.expr(), slots)?);
            b.extend(expression(item, slots)?);
        }
    } else if let Some(bin) = e.downcast_ref::<BinaryExpr>() {
        b.push(match bin.op() {
            Operator::Or => b'|',
            Operator::Eq => b'=',
            Operator::NotEq => b'!',
            Operator::And => b'&',
            Operator::Lt => b'<',
            Operator::LtEq => b'L',
            Operator::Gt => b'>',
            Operator::GtEq => b'G',
            Operator::Plus => b'+',
            Operator::Minus => b'-',
            Operator::Multiply => b'*',
            op => return Err(err(format!("unsupported binary op {op}"))),
        });
        b.extend(expression(bin.left(), slots)?);
        b.extend(expression(bin.right(), slots)?);
    } else {
        return Err(err(format!("unsupported expression {e}")));
    }
    Ok(b)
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

pub fn dispatch(plan: &Node, root: &Path) -> Result<()> {
    node::<DistributedExec>(plan)?;
    let head = plan.children()[0];
    let mut program = b"TPA1".to_vec();
    // Q1: local sort + ordered merge can be replaced by a single global sort
    // after gathering the small grouped result. Q6: final SUM runs on rank 0.
    let (source, partial, final_agg, merge_width, gather_id) =
        if let Some(order) = head.downcast_ref::<SortPreservingMergeExec>() {
            if order.fetch().is_some() {
                return Err(err("top-k unsupported"));
            }
            let merge = order
                .input()
                .downcast_ref::<NetworkCoalesceExec>()
                .map(NetworkBoundary::input_stage);
            let subtree = merge.map(local).transpose()?.unwrap_or(order.input());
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
                || keys
                    .iter()
                    .enumerate()
                    .any(|(i, k)| column(k).ok() != Some(i))
                || last
                    .group_expr()
                    .expr()
                    .iter()
                    .enumerate()
                    .any(|(i, (k, _))| column(k).ok() != Some(i))
            {
                return Err(err("unsupported distributed grouping"));
            }
            word(&mut program, order.expr().len())?;
            for key in order.expr().iter() {
                word(&mut program, column(&key.expr)?)?;
                program.extend([key.options.descending as u8, key.options.nulls_first as u8]);
            }
            (
                scan,
                aggregate(hash.input(), AggregateMode::Partial)?,
                last,
                merge.map_or(1, Stage::task_count),
                merge.map_or(0, Stage::num),
            )
        } else {
            let last = aggregate(identity(head)?, AggregateMode::Final)?;
            let collect = node::<CoalescePartitionsExec>(last.input())?;
            let scan = node::<NetworkCoalesceExec>(collect.input())?.input_stage();
            if !last.group_expr().expr().is_empty() {
                return Err(err("expected scalar aggregate"));
            }
            word(&mut program, 0)?;
            (
                scan,
                aggregate(local(scan)?, AggregateMode::Partial)?,
                last,
                0,
                0,
            )
        };
    let groups = partial.group_expr().expr();
    let output = plan.schema();
    if source.task_count() != 4
        || groups.len() != final_agg.group_expr().expr().len()
        || partial.aggr_expr().len() != final_agg.aggr_expr().len()
        || output.fields().len() != groups.len() + partial.aggr_expr().len()
    {
        return Err(err("incompatible partial and final schemas"));
    }
    text(&mut program, &source.query_id().to_string())?;
    for n in [source.num(), gather_id, merge_width] {
        word(&mut program, n)?;
    }
    let project = partial.input().downcast_ref::<ProjectionExec>();
    let filter = node::<FilterExec>(project.map_or(partial.input(), |p| p.input()))?;
    let leaf = filter.input();
    let splits = scan_inputs(leaf, root, source, false)?;
    let schema = leaf.schema();
    let mut slots = vec![];
    word(&mut program, schema.fields().len())?;
    for (i, f) in schema.fields().iter().enumerate() {
        text(&mut program, f.name())?;
        program.push(match f.data_type() {
            DataType::Utf8 | DataType::Utf8View => b's',
            DataType::Float64 => b'f',
            DataType::Date32 => b'd',
            ty => return Err(err(format!("unsupported column type {ty}"))),
        });
        program.push(f.is_nullable() as u8);
        let mut slot = vec![b'c'];
        word(&mut slot, i)?;
        slots.push(slot);
    }
    program.extend(expression(filter.predicate(), &slots)?);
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
    word(&mut program, groups.len())?;
    for (i, (key, _)) in groups.iter().enumerate() {
        text(&mut program, output.field(i).name())?;
        program.extend(expression(key, &slots)?);
    }
    word(&mut program, partial.aggr_expr().len())?;
    for (i, m) in partial.aggr_expr().iter().enumerate() {
        let args = m.expressions();
        let [arg] = args.as_slice() else {
            return Err(err("expected one aggregate argument"));
        };
        let name = m.fun().name();
        if name != final_agg.aggr_expr()[i].fun().name() {
            return Err(err("aggregate state mismatch"));
        }
        text(&mut program, output.field(groups.len() + i).name())?;
        match name {
            "count"
                if arg
                    .downcast_ref::<Literal>()
                    .is_some_and(|x| !x.value().is_null()) =>
            {
                program.push(b'C')
            }
            "sum" | "avg"
                if arg.data_type(partial.input().schema().as_ref())? == DataType::Float64 =>
            {
                program.push(if name == "sum" { b'S' } else { b'A' });
                program.extend(expression(arg, &slots)?);
            }
            _ => return Err(err(format!("unsupported measure {name}({arg})"))),
        }
    }
    eprintln!(
        "TPA1 scan=4 merge={merge_width} root=1 groups={} measures={}",
        groups.len(),
        partial.aggr_expr().len()
    );
    let mut frames = vec![];
    for (rank, parts) in splits.iter().enumerate() {
        let mut frame = program.clone();
        word(&mut frame, rank)?;
        word(&mut frame, parts.len())?;
        for part in parts {
            text(&mut frame, &part.path)?;
            frame.extend(part.start.to_le_bytes());
            frame.extend((part.end - part.start).to_le_bytes());
        }
        word(&mut frames, frame.len())?;
        frames.extend(frame);
    }
    io::stdout().lock().write_all(&frames)?;
    Ok(())
}
