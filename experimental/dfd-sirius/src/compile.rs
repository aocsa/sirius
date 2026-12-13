// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
//! Reconstruct rank-local typed plans without opening a session or any scan files.

use crate::{
    WORLD,
    pb::{self, Function, Phase, Program, Scheme, operator::Kind, term::Value},
};
use anyhow::{Context, Result, bail, ensure};
use sirius::{
    AggregateFunction, AggregatePhase, AggregateState, Comparison, DataType, Expression, Field,
    FilterMerge, FilterWait, Measure, NamedExpression, PartitionScheme, Plan, PlanNode, Port,
    ScanSplit, Schema, SortKey,
};
use std::collections::{BTreeMap, BTreeSet};

const RANKS: u32 = WORLD as u32;
// Data exchanges and runtime-filter merges share the query's stream number space.
const EDGE_LIMIT: u32 = 1 << 20;
type Bindings = BTreeMap<u32, Vec<u32>>;

fn dtype(code: i32) -> Result<DataType> {
    Ok(match pb::Type::try_from(code)? {
        pb::Type::String => DataType::String,
        pb::Type::Int32 => DataType::Int32,
        pb::Type::Int64 => DataType::Int64,
        pb::Type::Double => DataType::Float64,
        pb::Type::Date32 => DataType::Date32,
        pb::Type::Bool => DataType::Boolean,
        pb::Type::Invalid => bail!("missing data type"),
    })
}

fn scan(scan: &pb::Scan) -> Result<PlanNode> {
    let fields = scan
        .fields
        .iter()
        .map(|f| {
            Ok(Field {
                name: &f.name,
                data_type: dtype(f.dtype)?,
                nullable: f.nullable,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let splits = scan
        .splits
        .iter()
        .map(|s| ScanSplit::new(&s.path, s.start, s.length))
        .collect::<Vec<_>>();
    Ok(PlanNode::scan_parquet_splits(
        &scan.table,
        &splits,
        &Schema::new(&fields)?,
    )?)
}

fn bind(input: &PlanNode, expr: &pb::Expr) -> Result<Expression> {
    fn read(
        input: &PlanNode,
        terms: &mut std::slice::Iter<'_, pb::Term>,
        depth: u8,
    ) -> Result<Expression> {
        ensure!(depth < 64, "expression too deep");
        let term = terms
            .next()
            .context("missing operand")?
            .value
            .as_ref()
            .context("empty term")?;
        Ok(match term {
            Value::Column(i) => input.column(*i as usize)?,
            Value::Integer(i) => Expression::literal_int64(*i)?,
            Value::Int32Value(i) => Expression::literal_int32(*i)?,
            Value::Boolean(b) => Expression::literal_boolean(*b)?,
            Value::Date(d) => Expression::literal_date32(*d)?,
            Value::Text(s) => Expression::literal_string(s)?,
            Value::Real(x) => {
                ensure!(x.is_finite(), "non-finite literal");
                Expression::literal_float64(*x)?
            }
            Value::Op(op) => {
                let a = read(input, terms, depth + 1)?;
                let b = read(input, terms, depth + 1)?;
                match op.as_str() {
                    "&" => a.and(&b)?,
                    "|" => a.or(&b)?,
                    "+" => a.add(&b)?,
                    "-" => a.sub(&b)?,
                    "*" => a.mul(&b)?,
                    "=" => a.compare(Comparison::Equal, &b)?,
                    "!" => a.compare(Comparison::NotEqual, &b)?,
                    "<" => a.compare(Comparison::Less, &b)?,
                    ">" => a.compare(Comparison::Greater, &b)?,
                    "L" => a.compare(Comparison::LessEqual, &b)?,
                    "G" => a.compare(Comparison::GreaterEqual, &b)?,
                    "?" => a.case_when(&b, &read(input, terms, depth + 1)?)?,
                    _ => bail!("unknown expression operator"),
                }
            }
        })
    }
    let mut terms = expr.terms.iter();
    let result = read(input, &mut terms, 0)?;
    ensure!(terms.len() == 0, "trailing expression terms");
    Ok(result)
}

fn indices(keys: &[u32]) -> Vec<usize> {
    keys.iter().map(|&key| key as usize).collect()
}

fn state(m: &pb::Measure) -> Result<AggregateState> {
    Ok(match Function::try_from(m.function)? {
        Function::CountStar if dtype(m.dtype)? == DataType::Int64 => AggregateState::CountStar,
        Function::Avg if dtype(m.dtype)? == DataType::Float64 => AggregateState::Avg,
        Function::Sum => AggregateState::Sum(dtype(m.dtype)?),
        _ => bail!("invalid aggregate function or type"),
    })
}

fn aggregate(input: &PlanNode, agg: &pb::Aggregate) -> Result<PlanNode> {
    let phase = match Phase::try_from(agg.phase)? {
        Phase::Single => AggregatePhase::Single,
        Phase::Partial => AggregatePhase::Partial,
        Phase::Final => AggregatePhase::Final,
        Phase::Unknown => bail!("missing aggregate phase"),
    };
    let schema = input.schema();
    let measures = agg
        .measures
        .iter()
        .map(|m| {
            let column = m.input as usize;
            let function = match state(m)? {
                AggregateState::CountStar => {
                    ensure!(
                        phase == AggregatePhase::Final || column == 0,
                        "COUNT(*) takes no input"
                    );
                    AggregateFunction::CountStar
                }
                AggregateState::Avg => AggregateFunction::Avg,
                AggregateState::Sum(ty) => {
                    ensure!(
                        schema.field(column)?.data_type == ty,
                        "SUM input type mismatch"
                    );
                    AggregateFunction::Sum
                }
                _ => bail!("unsupported aggregate"),
            };
            Ok(Measure {
                name: &m.name,
                column,
                function,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(input.aggregate(phase, &indices(&agg.groups), &measures)?)
}

/// The builder can infer a sink's states. The wire contract cannot: both ends
/// must explicitly describe them, including AVG's two-column representation.
fn check_sequence(previous: Option<&Kind>, op: &Kind) -> Result<()> {
    match (previous, op) {
        (Some(Kind::Aggregate(a)), next) if a.phase == Phase::Partial as i32 => {
            let Kind::Exchange(e) = next else {
                bail!("missing partial aggregate exchange")
            };
            ensure!(
                !e.states.is_empty() && e.states == a.measures,
                "partial aggregate requires matching exchange states"
            );
            ensure!(
                e.keys.iter().all(|&k| (k as usize) < a.groups.len()),
                "cannot partition by aggregate state"
            );
        }
        (Some(Kind::Exchange(e)), next) if !e.states.is_empty() => {
            ensure!(
                matches!(next, Kind::Aggregate(a) if a.phase == Phase::Final as i32),
                "aggregate states must be finalized"
            );
        }
        (Some(Kind::Exchange(e)), next) if e.scheme == Scheme::Broadcast as i32 => {
            ensure!(
                matches!(next, Kind::Join(_)),
                "broadcast requires a consuming join"
            );
        }
        (_, Kind::Exchange(e)) => ensure!(
            e.states.is_empty(),
            "exchange states without partial aggregate"
        ),
        (_, Kind::Aggregate(a)) => ensure!(
            a.phase != Phase::Final as i32,
            "final aggregate without states"
        ),
        _ => {}
    }
    Ok(())
}

struct Rows<'a> {
    node: PlanNode,
    // Track a scan filter through the projection and shuffle up to its join.
    probe: Option<(u32, u32)>,
    edge: Option<&'a pb::Exchange>,
}

impl<'a> Rows<'a> {
    fn new(node: PlanNode) -> Self {
        Self {
            node,
            probe: None,
            edge: None,
        }
    }

    fn project(&mut self, project: &pb::Projection) -> Result<()> {
        let mut remapped = None;
        let mut columns = Vec::with_capacity(project.columns.len());
        for (i, col) in project.columns.iter().enumerate() {
            let expr = col.expr.as_ref().context("missing projection expression")?;
            if let Some((id, key)) = self.probe
                && let [term] = expr.terms.as_slice()
                && term.value == Some(Value::Column(key))
            {
                remapped = Some((id, i as u32));
            }
            columns.push(NamedExpression {
                name: &col.name,
                expression: bind(&self.node, expr)?,
            });
        }
        ensure!(
            self.probe.is_none() || remapped.is_some(),
            "projection drops runtime filter key"
        );
        self.probe = remapped;
        self.node = self.node.project(&columns)?;
        self.edge = None;
        Ok(())
    }

    fn exchange(&mut self, e: &'a pb::Exchange, rank: u32, plans: &mut Vec<Plan>) -> Result<()> {
        let keys = indices(&e.keys);
        let scheme = match Scheme::try_from(e.scheme)? {
            Scheme::Hash if !keys.is_empty() => PartitionScheme::Hash(&keys),
            Scheme::Broadcast
                if keys.is_empty()
                    && e.states.is_empty()
                    && e.ranks.len() == e.senders as usize =>
            {
                PartitionScheme::Broadcast
            }
            Scheme::Gather if keys.is_empty() && e.ranks == [0] => PartitionScheme::Single,
            _ => bail!("invalid partition scheme or keys"),
        };
        let states = e.states.iter().map(state).collect::<Result<Vec<_>>>()?;
        let port = Port {
            edge_id: e.edge,
            scheme,
            partition_count: e.ranks.len() as u32,
            sender_count: e.senders,
            states: &states,
        };
        plans.push(Plan::from_root(&self.node.exchange_sink(&port)?)?);
        if rank < port.partition_count {
            self.node = PlanNode::exchange_source(&self.node.schema(), &port, rank)?;
            self.edge = Some(e);
        }
        Ok(())
    }

    fn join(self, mut build: Self, join: &pb::Join, streams: &mut BTreeSet<u32>) -> Result<Self> {
        let probe_keys = indices(&join.probe_keys);
        let build_keys = indices(&join.build_keys);
        ensure!(
            !probe_keys.is_empty() && probe_keys.len() == build_keys.len(),
            "unmatched join keys"
        );
        ensure!(build.probe.is_none(), "runtime filter on build side");
        let broadcast = build
            .edge
            .is_some_and(|e| e.scheme == Scheme::Broadcast as i32);
        if !broadcast {
            for (side, keys) in [(&self, &join.probe_keys), (&build, &join.build_keys)] {
                ensure!(
                    side.edge
                        .is_some_and(|e| e.scheme == Scheme::Hash as i32 && e.keys == *keys),
                    "join input not partitioned on its keys"
                );
            }
        }
        if join.filter_id == 0 {
            ensure!(
                self.probe.is_none() && join.merge_id == 0 && join.build_rows == 0,
                "unpaired runtime filter"
            );
        } else {
            ensure!(
                self.probe == Some((join.filter_id, join.probe_keys[0])),
                "wrong runtime filter source"
            );
            build.node = build
                .node
                .runtime_filter_sink(join.filter_id, build_keys[0])?;
            ensure!(
                broadcast == (join.merge_id == 0),
                "partitioned runtime filter requires a merge"
            );
            if join.merge_id != 0 {
                ensure!(
                    build.edge.is_some_and(|e| e.senders == RANKS)
                        && join.build_rows > 0
                        && join.merge_id < EDGE_LIMIT
                        && streams.insert(join.merge_id),
                    "invalid runtime filter merge"
                );
                build.node = build.node.runtime_filter_sink_merge(FilterMerge {
                    edge_id: join.merge_id,
                    sender_count: RANKS,
                    build_rows: join.build_rows,
                })?;
            }
        }
        Ok(Self::new(self.node.inner_hash_join(
            &build.node,
            &probe_keys,
            &build_keys,
        )?))
    }
}

/// Each exchange ends a producer plan. Only the first `partition_count`
/// ranks continue with a source; that narrower cohort cannot grow again.
pub fn compile(program: &Program, rank: u32) -> Result<(Vec<Plan>, Bindings)> {
    ensure!(rank < RANKS, "rank out of range");
    let mut plans = Vec::new();
    let mut bindings = Bindings::new();
    let mut streams = BTreeSet::new();
    let mut filters = BTreeSet::new();
    let mut stack = Vec::new();
    let mut width = RANKS;
    let mut previous = None;
    for (i, operator) in program.ops.iter().enumerate() {
        let op = operator.kind.as_ref().context("missing operator")?;
        check_sequence(previous, op)?;
        let after_scan = matches!(previous, Some(Kind::Scan(_)));
        previous = Some(op);
        let last = i + 1 == program.ops.len();
        if let Kind::Scan(s) = op {
            stack.push(Rows::new(scan(s)?));
            continue;
        }
        let mut input = stack.pop().context("missing operator input")?;
        match op {
            Kind::Scan(_) => unreachable!(),
            Kind::Filter(expr) => input.node = input.node.filter(&bind(&input.node, expr)?)?,
            Kind::Project(p) => input.project(p)?,
            Kind::Aggregate(a) => {
                ensure!(input.probe.is_none(), "runtime filter without join");
                input = Rows::new(aggregate(&input.node, a)?);
            }
            Kind::Exchange(e) => {
                ensure!(
                    e.edge < EDGE_LIMIT && streams.insert(e.edge),
                    "invalid or duplicate edge {}",
                    e.edge
                );
                ensure!(
                    e.senders == width
                        && (1..=width as usize).contains(&e.ranks.len())
                        && e.ranks.iter().copied().eq(0..e.ranks.len() as u32),
                    "wrong senders or destinations for edge {}",
                    e.edge
                );
                bindings.insert(e.edge, e.ranks.clone());
                input.exchange(e, rank, &mut plans)?;
                if e.ranks.len() < width as usize {
                    ensure!(
                        stack.is_empty() && input.probe.is_none(),
                        "unfinished input at rank reduction"
                    );
                    width = e.ranks.len() as u32;
                }
                if rank >= width {
                    ensure!(last, "work after final send");
                    return Ok((plans, bindings));
                }
            }
            Kind::Probe(p) => {
                ensure!(
                    after_scan && p.id != 0 && filters.insert(p.id),
                    "invalid runtime filter source"
                );
                let ty = input.node.schema().field(p.key as usize)?.data_type;
                ensure!(
                    matches!(
                        ty,
                        DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::String
                    ),
                    "unsupported runtime filter key"
                );
                let wait = if p.wait {
                    FilterWait::Build
                } else {
                    FilterWait::Never
                };
                input.node = input
                    .node
                    .runtime_filter_source(p.id, p.key as usize, wait)?;
                input.probe = Some((p.id, p.key));
            }
            Kind::Join(join) => {
                let probe = stack.pop().context("missing join probe")?;
                input = probe.join(input, join, &mut streams)?;
            }
            Kind::Sort(sort) => {
                let keys = sort
                    .keys
                    .iter()
                    .map(|k| SortKey {
                        column: k.column as usize,
                        descending: k.descending,
                        nulls_first: k.nulls_first,
                    })
                    .collect::<Vec<_>>();
                input.node = if sort.limit == 0 {
                    input.node.sort(&keys)?
                } else {
                    input.node.top_n(sort.limit.into(), &keys)?
                };
            }
            Kind::Output(name) => {
                ensure!(
                    last && rank == 0 && width == 1 && stack.is_empty() && input.probe.is_none(),
                    "expected one terminal output on rank 0"
                );
                plans.push(Plan::from_root(&input.node.output(name)?)?);
                return Ok((plans, bindings));
            }
        }
        stack.push(input);
    }
    bail!("missing terminal exchange or output")
}

/// In this fixed layout every sender executes the same postorder prefix as
/// rank zero, except for its split assignments. Comparing that prefix also
/// compares derived port schemas, dependencies, filter merges and edge order.
/// Local compilation enforces the exact point at which each rank must stop.
pub fn validate(programs: &[Program]) -> Result<()> {
    ensure!(programs.len() == WORLD, "expected {WORLD} rank programs");
    let root = &programs[0].ops;
    let mut ranges = BTreeMap::<_, Vec<_>>::new();
    for (rank, program) in programs.iter().enumerate() {
        compile(program, rank as u32).with_context(|| format!("rank {rank}"))?;
        ensure!(
            program.ops.len() <= root.len(),
            "rank {rank} has extra operators"
        );
        for (i, (op, expected)) in program.ops.iter().zip(root).enumerate() {
            let equal = match (&op.kind, &expected.kind) {
                (Some(Kind::Scan(scan)), Some(Kind::Scan(other))) => {
                    for s in &scan.splits {
                        let end = s.start.checked_add(s.length).context("split overflow")?;
                        ranges.entry((i, &s.path)).or_default().push((s.start, end));
                    }
                    scan.table == other.table && scan.fields == other.fields
                }
                _ => op == expected,
            };
            ensure!(equal, "rank {rank} disagrees with rank 0 at operator {i}");
        }
    }
    for ((i, _), spans) in &mut ranges {
        spans.sort_unstable();
        ensure!(
            spans.windows(2).all(|pair| pair[0].1 <= pair[1].0),
            "overlapping splits at scan {i}"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(kind: Kind) -> pb::Operator {
        pb::Operator { kind: Some(kind) }
    }

    fn table(name: &str, rank: u32) -> pb::Scan {
        pb::Scan {
            table: name.into(),
            fields: vec![pb::Field {
                name: format!("{name}_key"),
                dtype: pb::Type::Int64 as i32,
                nullable: false,
            }],
            splits: vec![pb::Split {
                path: format!("{name}.parquet"),
                start: rank as u64 * 10,
                length: 10,
            }],
        }
    }

    fn edge(edge: u32, senders: u32, partitions: u32) -> pb::Exchange {
        let hash = partitions > 1;
        pb::Exchange {
            edge,
            senders,
            ranks: (0..partitions).collect(),
            scheme: if hash { Scheme::Hash } else { Scheme::Gather } as i32,
            keys: if hash { vec![0] } else { vec![] },
            states: vec![],
        }
    }

    fn grouped() -> Vec<Program> {
        let count = pb::Measure {
            name: "cnt".into(),
            function: Function::CountStar as i32,
            input: 0,
            dtype: pb::Type::Int64 as i32,
        };
        (0..RANKS)
            .map(|rank| {
                let mut hash = edge(1, RANKS, 2);
                hash.states.push(count.clone());
                let mut ops = vec![
                    op(Kind::Scan(table("t", rank))),
                    op(Kind::Aggregate(pb::Aggregate {
                        phase: Phase::Partial as i32,
                        groups: vec![0],
                        measures: hash.states.clone(),
                    })),
                    op(Kind::Exchange(hash)),
                ];
                if rank < 2 {
                    ops.push(op(Kind::Aggregate(pb::Aggregate {
                        phase: Phase::Final as i32,
                        groups: vec![0],
                        measures: vec![pb::Measure {
                            input: 1,
                            ..count.clone()
                        }],
                    })));
                    ops.push(op(Kind::Exchange(edge(2, 2, 1))));
                }
                if rank == 0 {
                    ops.push(op(Kind::Output("result".into())));
                }
                Program { ops }
            })
            .collect()
    }

    #[test]
    fn grouped_count_narrows_to_two_then_one() -> Result<()> {
        let programs = grouped();
        validate(&programs)?;
        for (rank, n) in [3, 2, 1, 1].into_iter().enumerate() {
            let (plans, bindings) = compile(&programs[rank], rank as u32)?;
            assert_eq!(plans.len(), n);
            assert_eq!(bindings[&1], [0, 1]);
            assert_eq!(bindings.contains_key(&2), rank < 2);
        }
        Ok(())
    }

    #[test]
    fn rejects_inconsistent_peers_and_overlapping_splits() {
        let programs = grouped();
        assert!(validate(&programs[1..]).is_err());
        for change in 0..3 {
            let mut bad = programs.clone();
            let ops = &mut bad[3].ops;
            match change {
                0 => {
                    let Some(Kind::Exchange(e)) = &mut ops[2].kind else {
                        unreachable!()
                    };
                    e.edge = 9;
                }
                1 => ops[0] = op(Kind::Scan(table("t", 2))),
                _ => {
                    let Some(Kind::Scan(s)) = &mut ops[0].kind else {
                        unreachable!()
                    };
                    s.fields[0].nullable = true;
                }
            }
            assert!(compile(&bad[3], 3).is_ok());
            assert!(validate(&bad).is_err());
        }
    }

    #[test]
    fn rejects_bad_ports_states_and_terminals() {
        let mut programs = grouped();
        let root = &mut programs[0];
        for change in 0..4 {
            let mut bad = root.clone();
            let Some(Kind::Exchange(e)) = &mut bad.ops[2].kind else {
                unreachable!()
            };
            match change {
                0 => e.senders -= 1,
                1 => e.edge = 2,
                2 => e.ranks[1] = 0,
                _ => e.states.clear(),
            }
            assert!(compile(&bad, 0).is_err());
        }
        assert!(compile(root, 1).is_err());
        assert!(compile(root, RANKS).is_err());
        let output = root.ops.pop().unwrap();
        assert!(compile(root, 0).is_err());
        root.ops.extend([output.clone(), output]);
        assert!(compile(root, 0).is_err());
    }

    #[test]
    fn scan_requires_typed_fields_and_explicit_ranges() {
        let mut s = table("t", 0);
        s.fields.push(s.fields[0].clone());
        assert!(scan(&s).is_err());
        s.fields.pop();
        s.fields[0].dtype = 100;
        assert!(scan(&s).is_err());
        s.fields[0].dtype = pb::Type::String as i32;
        s.splits[0].start = u64::MAX;
        assert!(scan(&s).is_err());
        s.splits.clear();
        assert!(scan(&s).is_err());
    }

    #[test]
    fn prefix_terms_are_typed_and_fully_consumed() -> Result<()> {
        use Value::*;
        let input = scan(&table("t", 0))?;
        let expr = |values: Vec<Value>| pb::Expr {
            terms: values
                .into_iter()
                .map(|v| pb::Term { value: Some(v) })
                .collect(),
        };
        let conditional = expr(vec![
            Op("?".into()),
            Op("G".into()),
            Column(0),
            Integer(1),
            Integer(2),
            Integer(0),
        ]);
        assert_eq!(bind(&input, &conditional)?.data_type(), DataType::Int64);
        for values in [
            vec![],
            vec![Column(1)],
            vec![Column(0), Column(0)],
            vec![Op("?".into()), Boolean(true), Integer(1)],
            vec![Op(">=".into()), Column(0), Integer(0)],
            vec![Op("&".into()), Boolean(true), Integer(1)],
            vec![Op("+".into()); 1000],
        ] {
            assert!(bind(&input, &expr(values)).is_err());
        }
        Ok(())
    }

    #[test]
    fn filter_merges_share_stream_ids_but_not_data_bindings() -> Result<()> {
        let mut program = Program {
            ops: vec![
                op(Kind::Scan(table("probe", 0))),
                op(Kind::Probe(pb::RuntimeFilter {
                    id: 1,
                    key: 0,
                    wait: true,
                })),
                op(Kind::Exchange(edge(1, RANKS, RANKS))),
                op(Kind::Scan(table("build", 0))),
                op(Kind::Exchange(edge(2, RANKS, RANKS))),
                op(Kind::Join(pb::Join {
                    probe_keys: vec![0],
                    build_keys: vec![0],
                    filter_id: 1,
                    merge_id: 1001,
                    build_rows: 20,
                })),
                op(Kind::Exchange(edge(3, RANKS, 1))),
                op(Kind::Output("result".into())),
            ],
        };
        let (_, bindings) = compile(&program, 0)?;
        assert_eq!(bindings.len(), 3);
        assert!(!bindings.contains_key(&1001));
        let Some(Kind::Join(j)) = &mut program.ops[5].kind else {
            unreachable!()
        };
        j.merge_id = 3;
        assert!(compile(&program, 0).is_err());
        Ok(())
    }

    #[test]
    fn broadcast_build_preserves_probe_then_build_order() -> Result<()> {
        let broadcast = pb::Exchange {
            scheme: Scheme::Broadcast as i32,
            keys: vec![],
            ..edge(1, RANKS, RANKS)
        };
        let program = Program {
            ops: vec![
                op(Kind::Scan(table("fact", 0))),
                op(Kind::Scan(table("dim", 0))),
                op(Kind::Exchange(broadcast)),
                op(Kind::Join(pb::Join {
                    probe_keys: vec![0],
                    build_keys: vec![0],
                    ..Default::default()
                })),
                op(Kind::Exchange(edge(2, RANKS, 1))),
                op(Kind::Output("result".into())),
            ],
        };
        let (plans, _) = compile(&program, 0)?;
        let schema = plans[2].root().schema();
        assert_eq!(schema.field(0)?.name, "fact_key");
        assert_eq!(schema.field(1)?.name, "dim_key");
        Ok(())
    }
}
