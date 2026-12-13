//! Lower the static DataFusion tree. TPA2 carries only native builder
//! instructions. No SQL text, query ID switch or pre-recorded stage files.
use crate::{
    extract::task_splits,
    lower::{Graph, text, word},
    tpch::expression,
};
use datafusion::{
    arrow::datatypes::DataType,
    common::{DataFusionError, JoinType, NullEquality, Result},
    physical_plan::{
        ExecutionPlan, PhysicalExpr,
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
use std::{env, path::Path, sync::Arc};
type Node = Arc<dyn ExecutionPlan>;
type Names = Vec<String>;
fn err(msg: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(msg.into())
}
fn as_node<T: ExecutionPlan + 'static>(n: &Node) -> Result<&T> {
    n.downcast_ref::<T>().ok_or_else(|| {
        err(format!(
            "expected {}, got {}",
            std::any::type_name::<T>(),
            n.name()
        ))
    })
}
fn col(e: &Arc<dyn PhysicalExpr>) -> Result<usize> {
    e.downcast_ref::<Column>()
        .map(Column::index)
        .ok_or_else(|| err("expected a key column"))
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
fn slots(n: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| {
            let mut b = vec![b'c'];
            b.extend((i as u32).to_le_bytes());
            b
        })
        .collect()
}
fn dtype(ty: &DataType) -> Result<u8> {
    Ok(match ty {
        DataType::Int64 => b'i',
        DataType::Int32 => b'j',
        DataType::Float64 => b'f',
        DataType::Utf8 | DataType::Utf8View => b's',
        DataType::Date32 => b'd',
        _ => return Err(err(format!("unsupported column type {ty}"))),
    })
}
fn put_keys(op: &mut Vec<u8>, keys: &[usize]) -> Result<()> {
    word(op, keys.len())?;
    for &k in keys {
        word(op, k)?;
    }
    Ok(())
}
fn projection(cols: &[String], exprs: &[Vec<u8>]) -> Result<Vec<u8>> {
    if cols.len() != exprs.len() {
        return Err(err("projection width"));
    }
    let mut op = vec![b'P'];
    word(&mut op, cols.len())?;
    for (name, expr) in cols.iter().zip(exprs) {
        text(&mut op, name)?;
        op.extend(expr);
    }
    Ok(op)
}
fn reorder(input: &Names, output: &Names) -> Result<Vec<u8>> {
    if input == output {
        return Ok(vec![]);
    }
    let refs = slots(input.len());
    let exprs = output
        .iter()
        .map(|n| Ok(refs[index(input, n)?].clone()))
        .collect::<Result<Vec<_>>>()?;
    projection(output, &exprs)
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
            if s.task_count() != 4 {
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
    strategy: String,
    wait: u8,
    build_rows: u64,
}

impl Compiler<'_> {
    fn scan(&mut self, n: &Node, table: &str, rf: Option<&str>) -> Result<Names> {
        let n = strip(n)?;
        let filter = n.downcast_ref::<FilterExec>();
        let leaf = strip(filter.map_or(n, FilterExec::input))?;
        as_node::<DistributedLeafExec>(leaf)?;
        let input = names(leaf);
        let splits = task_splits(leaf, &self.root.join(table), 4, false)?;
        let mut op = vec![b'L'];
        text(&mut op, table)?;
        word(&mut op, input.len())?;
        for f in leaf.schema().fields() {
            text(&mut op, f.name())?;
            op.extend([dtype(f.data_type())?, f.is_nullable() as u8]);
        }
        self.g.emit(&op);
        let log_splits = env::var_os("BRIDGE_SPLITS").is_some();
        for (rank, (buf, parts)) in self.g.frames.iter_mut().zip(splits).enumerate() {
            word(buf, parts.len())?;
            for part in parts {
                if log_splits {
                    eprintln!(
                        "split {rank} {} {} {} {}",
                        table,
                        Path::new(&part.path).file_name().unwrap().to_string_lossy(),
                        part.start,
                        part.end
                    );
                }
                text(buf, &part.path)?;
                buf.extend(part.start.to_le_bytes());
                buf.extend((part.end - part.start).to_le_bytes());
            }
        }
        if env::var_os("BRIDGE_SCAN_CONTROL").is_some() {
            // Preserve the exact physical projection and splits, with no SQL
            // filter, join or shuffle. The worker reduces rows to one count.
            self.g.emit(b"Z");
            return Ok(input);
        }
        if let Some(key) = rf {
            let mut r = vec![b'R'];
            word(&mut r, 1)?;
            word(&mut r, index(&input, key)?)?;
            r.push(self.wait);
            self.g.emit(&r);
        }
        if let Some(f) = filter {
            let mut pred = vec![b'F'];
            pred.extend(expression(f.predicate(), &slots(input.len()))?);
            self.g.emit(&pred);
            self.g.emit(&reorder(&input, &names(n))?);
        }
        Ok(names(n))
    }

    fn relation(&mut self, n: &Node, rf: Option<&str>) -> Result<Names> {
        let n = strip(n)?;
        if let Some(j) = n.downcast_ref::<HashJoinExec>() {
            if rf.is_some() {
                return Err(err("runtime filters must target the probe scan"));
            }
            let keys = equijoin_keys(j)?;
            let broadcast = match j.partition_mode() {
                PartitionMode::CollectLeft => true,
                PartitionMode::Partitioned => false,
                _ => return Err(err("unresolved join mode")),
            };
            let (build, probe, keys, copy) = self.placement(j, keys, broadcast)?;
            let filter = self.wait != 0;
            let probe_names = self.relation(probe, filter.then_some(keys[0].1.as_str()))?;
            let probe_keys = keys
                .iter()
                .map(|(_, k)| index(&probe_names, k))
                .collect::<Result<Vec<_>>>()?;
            if !copy {
                self.g.exchange(b'H', &probe_keys)?;
            }
            let build_names = self.relation(build, None)?;
            let build_keys = keys
                .iter()
                .map(|(k, _)| index(&build_names, k))
                .collect::<Result<Vec<_>>>()?;
            if copy {
                self.g.exchange(b'B', &[])?;
            } else {
                self.g.exchange(b'H', &build_keys)?;
            }
            eprintln!("join build/probe={keys:?} broadcast={copy} runtime_filter={filter}");
            self.join_op(&probe_keys, &build_keys, copy)?;
            // Sirius emits probe then build; DataFusion projects left then right.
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
            self.g.emit(&reorder(&actual, &names(n))?);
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

    fn join_op(&mut self, probe: &[usize], build: &[usize], copy: bool) -> Result<()> {
        let mut join = vec![b'J'];
        put_keys(&mut join, probe)?;
        put_keys(&mut join, build)?;
        word(&mut join, (self.wait != 0) as usize)?;
        if self.wait != 0 {
            word(&mut join, if copy { 0 } else { 1001 })?;
            join.extend(self.build_rows.to_le_bytes());
        }
        self.g.emit(&join);
        Ok(())
    }

    // Only commute the exact three inner joins whose predicates permit moving
    // region and nation to the supplier side. Reject other shapes rather than
    // discarding additional keys or residual predicates.
    fn early_dimensions(&mut self, tree: &Node) -> Result<Names> {
        fn expect<'a>(n: &'a Node, pairs: &[(&str, &str)]) -> Result<&'a HashJoinExec> {
            let j = as_node::<HashJoinExec>(strip(n)?)?;
            let keys = equijoin_keys(j)?;
            if keys.len() != pairs.len() {
                return Err(err("cannot commute non-equivalent dimension join"));
            }
            for (a, b) in keys {
                if !pairs.contains(&(a.as_str(), b.as_str())) {
                    return Err(err("dimension key mismatch"));
                }
            }
            Ok(j)
        }
        let region = expect(tree, &[("r_regionkey", "n_regionkey")])?;
        let nation = expect(region.right(), &[("n_nationkey", "s_nationkey")])?;
        let supplier = expect(
            nation.right(),
            &[("s_suppkey", "l_suppkey"), ("s_nationkey", "c_nationkey")],
        )?;
        let copy = self.strategy != "asia-hash";
        let facts = self.relation(supplier.right(), None)?;
        let probe = [index(&facts, "l_suppkey")?, index(&facts, "c_nationkey")?];
        if !copy {
            self.g.exchange(b'H', &probe)?
        }
        let supp = self.scan(supplier.left(), "supplier", None)?;
        let mut nations = self.scan(nation.left(), "nation", None)?;
        let regions = self.scan(region.left(), "region", None)?;
        self.g.exchange(b'B', &[])?;
        self.join_op(
            &[index(&nations, "n_regionkey")?],
            &[index(&regions, "r_regionkey")?],
            true,
        )?;
        nations.extend(regions);
        let dim = vec!["n_nationkey".to_string(), "n_name".to_string()];
        self.g.emit(&reorder(&nations, &dim)?);
        self.g.exchange(b'B', &[])?;
        self.join_op(&[index(&supp, "s_nationkey")?], &[0], true)?;
        let mut reduced = supp;
        reduced.extend(dim);
        let mut build = vec![
            "s_suppkey".to_string(),
            "s_nationkey".to_string(),
            "n_name".to_string(),
        ];
        if self.strategy == "asia-wide" {
            build = reduced.clone();
        }
        self.g.emit(&reorder(&reduced, &build)?);
        let keys = [index(&build, "s_suppkey")?, index(&build, "s_nationkey")?];
        if copy {
            self.g.exchange(b'B', &[])?
        } else {
            self.g.exchange(b'H', &keys)?
        }
        self.join_op(&probe, &keys, copy)?;
        let mut all = facts;
        all.extend(build);
        self.g.emit(&reorder(&all, &names(tree))?);
        Ok(names(tree))
    }

    fn placement<'a>(
        &self,
        j: &'a HashJoinExec,
        mut keys: Vec<(String, String)>,
        native: bool,
    ) -> Result<(&'a Node, &'a Node, Vec<(String, String)>, bool)> {
        let mut build = j.left();
        let mut probe = j.right();
        let copy = match self.strategy.as_str() {
            "native" if self.wait == 0 => native,
            "supplier-hash" | "supplier-copy" if self.wait == 0 => {
                if keys
                    .iter()
                    .any(|(l, r)| l == "s_suppkey" && r == "l_suppkey")
                {
                    self.strategy == "supplier-copy"
                } else {
                    native
                }
            }
            "asia-hash" | "asia-copy" | "asia-wide" | "asia-gather" if self.wait == 0 => native,
            "both-hash" | "customer-copy" | "orders-copy" | "regroup" | "gather-all"
                if self.wait == 0 =>
            {
                if keys.len() != 1 {
                    return Err(err("expected one Q3 join key"));
                }
                // Keep orders on the build side of the last join. A broadcast
                // of this intermediate loses group ownership, so we must regroup.
                if matches!(keys[0].0.as_str(), "o_custkey" | "l_orderkey") {
                    std::mem::swap(&mut build, &mut probe);
                    let (a, b) = &mut keys[0];
                    std::mem::swap(a, b);
                }
                match (keys[0].0.as_str(), keys[0].1.as_str()) {
                    ("c_custkey", "o_custkey") => self.strategy != "both-hash",
                    ("o_orderkey", "l_orderkey") => self.strategy == "orders-copy",
                    _ => return Err(err("unexpected Q3 join key")),
                }
            }
            "partitioned" | "broadcast" => {
                if keys.len() != 1 {
                    return Err(err("expected order-key join"));
                }
                if keys[0].0 == "o_orderkey" {
                    std::mem::swap(&mut build, &mut probe);
                    let (a, b) = &mut keys[0];
                    std::mem::swap(a, b);
                }
                if keys[0] != ("l_orderkey".into(), "o_orderkey".into()) {
                    return Err(err("unexpected join keys"));
                }
                self.strategy == "broadcast"
            }
            _ => return Err(err("invalid join variant")),
        };
        Ok((build, probe, keys, copy))
    }
}

pub fn dispatch(plan: &Node, root: &Path) -> Result<()> {
    as_node::<DistributedExec>(plan)?;
    let head = as_node::<SortPreservingMergeExec>(plan.children()[0])?;
    let final_stage = as_node::<NetworkCoalesceExec>(head.input())?.input_stage();
    if final_stage.task_count() != 4 {
        return Err(err("unexpected final width"));
    }
    let aliases = as_node::<ProjectionExec>(
        final_stage
            .local_plan()
            .ok_or_else(|| err("remote stage"))?,
    )?;
    let sort = as_node::<SortExec>(aliases.input())?;
    let final_agg = as_node::<AggregateExec>(sort.input())?;
    let single = final_agg.mode() == &AggregateMode::SinglePartitioned;
    let partial = if single {
        if head.fetch() != Some(10) || sort.fetch() != head.fetch() {
            return Err(err("expected local and global Top-10"));
        }
        final_agg
    } else {
        let a = as_node::<AggregateExec>(strip(final_agg.input())?)?;
        if final_agg.mode() != &AggregateMode::FinalPartitioned
            || a.mode() != &AggregateMode::Partial
            || head.fetch().is_some()
            || sort.fetch().is_some()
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
    let wait = match env::var("JOIN_FILTER").as_deref().unwrap_or("off") {
        "off" => 0,
        "never" => b'N',
        "build" => b'B',
        _ => return Err(err("bad runtime filter setting")),
    };
    let mut c = Compiler {
        g: Graph::new(&final_stage.query_id().to_string())?,
        root,
        strategy: env::var("JOIN_STRATEGY").unwrap_or_else(|_| "native".into()),
        wait,
        build_rows: env::var("JOIN_BUILD_ROWS")
            .unwrap_or_default()
            .parse()
            .unwrap_or(0),
    };
    if let Ok(table) = env::var("BRIDGE_SCAN_CONTROL") {
        if c.strategy != "partitioned"
            || c.wait != 0
            || !matches!(table.as_str(), "lineitem" | "orders")
        {
            return Err(err("scan controls require the Q12 partitioned / off plan"));
        }
        let join = as_node::<HashJoinExec>(strip(partial.input())?)?;
        let (lineitem, orders, _, _) = c.placement(join, equijoin_keys(join)?, false)?;
        c.scan(
            if table == "lineitem" {
                lineitem
            } else {
                orders
            },
            &table,
            None,
        )?;
        return c.g.write();
    }
    let cols = if c.strategy.starts_with("asia-") {
        if wait != 0
            || !matches!(
                c.strategy.as_str(),
                "asia-hash" | "asia-copy" | "asia-wide" | "asia-gather"
            )
        {
            return Err(err("invalid early dimension rewrite"));
        }
        c.early_dimensions(partial.input())?
    } else {
        c.relation(partial.input(), None)?
    };
    let input = slots(cols.len());
    let groups = partial.group_expr().expr();
    let mut names = vec![];
    let mut projection_exprs = vec![];
    for (k, label) in groups {
        names.push(label.clone());
        projection_exprs.push(expression(k, &input)?);
    }
    let local = single && !matches!(c.strategy.as_str(), "orders-copy" | "regroup");
    if local {
        let join = as_node::<HashJoinExec>(strip(partial.input())?)?;
        if !names.iter().any(|k| k == "l_orderkey")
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
    let mut agg = vec![if local { b'U' } else { b'A' }];
    word(&mut agg, groups.len())?;
    word(&mut agg, partial.aggr_expr().len())?;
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
        if !matches!(ty, b'i' | b'f') {
            return Err(err("expected Int64 or Double SUM"));
        }
        names.push(format!("value{i}"));
        projection_exprs.push(expression(&args[0], &input)?);
        text(&mut agg, &format!("sum{i}"))?;
        agg.push(ty);
    }
    c.g.emit(&projection(&names, &projection_exprs)?);
    c.g.emit(&agg);
    let keys: Vec<_> = (0..groups.len()).collect();
    let gather_states = c.strategy == "asia-gather";
    if gather_states {
        c.g.exchange(b'G', &[])?;
        c.g.frames[0].push(b'D');
    } else if !local {
        c.g.exchange(b'H', &keys)?;
        c.g.emit(b"D");
    }
    let refs = slots(names.len());
    let out = aliases
        .expr()
        .iter()
        .map(|e| expression(&e.expr, &refs))
        .collect::<Result<Vec<_>>>()?;
    let labels = plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Names>();
    let projected = projection(&labels, &out)?;
    if gather_states {
        c.g.frames[0].extend(projected);
    } else {
        c.g.emit(&projected);
    }
    let mut order = vec![b'T'];
    word(&mut order, head.fetch().unwrap_or(0))?;
    word(&mut order, head.expr().len())?;
    for k in head.expr().iter() {
        word(&mut order, col(&k.expr)?)?;
        order.extend([k.options.descending as u8, k.options.nulls_first as u8]);
    }
    // Only complete groups are eligible for local truncation.
    if head.fetch().is_some() && c.strategy != "gather-all" {
        c.g.emit(&order);
    }
    if !gather_states {
        c.g.exchange(b'G', &[])?;
    }
    c.g.frames[0].extend(order);
    c.g.frames[0].push(b'O');
    c.g.write()
}
