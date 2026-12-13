// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#![cfg(not(miri))]
use sirius_plan_builder::{
    AggregateFunction as Agg, AggregatePhase as Phase, AggregateState as State, Comparison,
    DataType, Expression, Field, FilterMerge, FilterWait, Measure, NamedExpression,
    PartitionScheme, Plan, PlanError, PlanNode, PlanNodeKind as Kind, Port, ScanSplit, Schema,
    SortKey,
};

fn field(name: &str, data_type: DataType, nullable: bool) -> Field<'_> {
    Field {
        name,
        data_type,
        nullable,
    }
}

fn measure(function: Agg, column: usize, name: &str) -> Measure<'_> {
    Measure {
        function,
        column,
        name,
    }
}

#[track_caller]
fn invalid<T>(result: Result<T, PlanError>) {
    assert!(matches!(result, Err(PlanError::InvalidArgument(_))));
}

#[test]
fn split_scan_checks_ranges_without_opening_files() -> Result<(), PlanError> {
    let schema = Schema::new(&[field("id", DataType::Int32, false)])?;
    let scan = |splits: &[ScanSplit<'_>]| PlanNode::scan_parquet_splits("items", splits, &schema);
    let split = ScanSplit::new("missing.parquet", 0, 100);
    invalid(scan(&[]));
    invalid(scan(&[split, split]));
    invalid(scan(&[ScanSplit { length: 0, ..split }]));
    invalid(scan(&[ScanSplit {
        offset: u64::MAX,
        ..split
    }]));
    invalid(scan(&[ScanSplit::new("s3://bucket/key", 0, 1)]));
    let rows = scan(&[
        split,
        ScanSplit {
            offset: 100,
            ..split
        },
    ])?;
    assert_eq!(rows.kind(), Kind::ParquetSplitScan);
    assert_eq!(rows.schema().field(0)?, schema.field(0)?);
    let filter = rows
        .column(0)?
        .compare(Comparison::Equal, &Expression::literal_int32(1)?)?;
    assert_eq!(rows.filter(&filter)?.kind(), Kind::Filter);
    Ok(())
}

#[test]
fn projection_checks_scopes_types_and_nullability() -> Result<(), PlanError> {
    let schema = Schema::new(&[
        field("shipdate", DataType::Date32, false),
        field("mode", DataType::String, true),
        field("price", DataType::Float64, true),
    ])?;
    let scan = PlanNode::scan_parquet("lineitem.parquet", &schema)?;
    let recent = scan
        .column(0)?
        .compare(Comparison::Greater, &Expression::literal_date32(8766)?)?;
    let mode = scan.column(1)?;
    let mail = mode.compare(Comparison::Equal, &Expression::literal_string("MAIL")?)?;
    let ship = mode.compare(Comparison::Equal, &Expression::literal_string("SHIP")?)?;
    let rows = scan.filter(&recent.and(&mail.or(&ship)?)?)?;
    invalid(rows.project(&[NamedExpression {
        name: "mode",
        expression: mode,
    }]));
    invalid(rows.project(&[]));
    invalid(Expression::literal_string("bad\0text"));
    invalid(Expression::literal_float64(f64::NAN));
    invalid(mail.and(&Expression::literal_int64(0)?));
    let empty = rows
        .column(1)?
        .compare(Comparison::Equal, &Expression::literal_string("")?)?;
    invalid(mail.or(&empty));
    let price = rows.column(2)?;
    let one = Expression::literal_float64(1.0)?;
    invalid(price.add(&Expression::literal_int64(1)?));
    invalid(price.mul(&scan.column(2)?));
    let amount = price
        .mul(&one.sub(&Expression::literal_float64(0.1)?)?)?
        .add(&one)?;
    let positive = amount.compare(Comparison::Greater, &one)?;
    invalid(positive.case_when(&amount, &Expression::literal_int64(0)?));
    let projected = rows.project(&[NamedExpression {
        name: "revenue",
        expression: positive.case_when(&amount, &one)?,
    }])?;
    assert_eq!(projected.kind(), Kind::Project);
    assert_eq!(
        projected.schema().field(0)?,
        field("revenue", DataType::Float64, true)
    );
    Ok(())
}

#[test]
fn partial_states_cross_hash_exchange_and_merge_before_gather() -> Result<(), PlanError> {
    let schema = Schema::new(&[
        field("key", DataType::String, true),
        field("price", DataType::Float64, true),
        field("priority", DataType::Int64, false),
    ])?;
    let rows = PlanNode::scan_parquet("data.parquet", &schema)?;
    let measures = [
        measure(Agg::Avg, 1, "mean"),
        measure(Agg::Sum, 2, "total"),
        measure(Agg::CountStar, 0, "rows"),
        measure(Agg::Count, 1, "prices"),
    ];
    let partial = rows.aggregate(Phase::Partial, &[0], &measures)?;
    assert_eq!(partial.kind(), Kind::Aggregate);
    let wire = partial.schema();
    assert_eq!(wire.field_count(), 6);
    assert_eq!(wire.field(2)?, field("mean.count", DataType::Int64, false));
    let hash = Port {
        edge_id: 1,
        scheme: PartitionScheme::Hash(&[0]),
        partition_count: 4,
        sender_count: 4,
        states: &[
            State::Avg,
            State::Sum(DataType::Int64),
            State::CountStar,
            State::Count(DataType::Float64),
        ],
    };
    let sink = partial.exchange_sink(&hash)?;
    assert_eq!(sink.kind(), Kind::ExchangeSink);
    invalid(sink.output("not allowed"));
    invalid(partial.exchange_sink(&Port {
        states: &[State::CountStar],
        ..hash
    }));
    invalid(PlanNode::exchange_source(&wire, &hash, 4));
    let source = PlanNode::exchange_source(&wire, &hash, 2)?;
    assert_eq!(source.kind(), Kind::ExchangeSource);
    assert!(source.input().is_none());
    invalid(source.aggregate(Phase::Final, &[0], &measures));
    let merged = source.aggregate(
        Phase::Final,
        &[0],
        &[
            measure(Agg::Avg, 1, "mean"),
            measure(Agg::Sum, 3, "total"),
            measure(Agg::CountStar, 4, "rows"),
            measure(Agg::Count, 5, "prices"),
        ],
    )?;
    let single = rows.aggregate(Phase::Single, &[0], &measures)?.schema();
    assert_eq!(merged.schema().field_count(), single.field_count());
    for i in 0..single.field_count() {
        assert_eq!(merged.schema().field(i)?, single.field(i)?);
    }
    let gather = Port {
        edge_id: 2,
        scheme: PartitionScheme::Single,
        partition_count: 1,
        sender_count: 4,
        states: &[],
    };
    let gather_sink = merged.exchange_sink(&gather)?;
    let received = PlanNode::exchange_source(&gather_sink.schema(), &gather, 0)?;
    let order = SortKey {
        column: 1,
        descending: true,
        nulls_first: false,
    };
    assert_eq!(received.sort(&[order])?.kind(), Kind::Sort);
    let top = received.top_n(10, &[order])?;
    assert_eq!(top.kind(), Kind::TopN);
    let plan = Plan::from_root(&top.output("result")?)?;
    assert_eq!(plan.root().kind(), Kind::Output);
    assert_eq!(plan.native_plan().describe(), plan.describe());
    assert!(plan.describe().contains("TopN 10 [mean desc]"));
    Ok(())
}

#[test]
fn right_build_join_retains_both_inputs_and_filter_policies() -> Result<(), PlanError> {
    let probe = PlanNode::scan_parquet(
        "items",
        &Schema::new(&[field("item_id", DataType::Int64, false)])?,
    )?;
    let build_schema = Schema::new(&[field("order_id", DataType::Int64, true)])?;
    let port = Port {
        edge_id: 3,
        scheme: PartitionScheme::Broadcast,
        partition_count: 4,
        sender_count: 4,
        states: &[],
    };
    let build = PlanNode::exchange_source(&build_schema, &port, 1)?;
    invalid(probe.inner_hash_join(&build, &[0, 0], &[0]));
    invalid(probe.inner_hash_join(&build, &[], &[]));
    invalid(probe.runtime_filter_sink(1, 1));
    let sink = build.runtime_filter_sink(5, 0)?;
    let merge = FilterMerge {
        edge_id: 7,
        sender_count: 4,
        build_rows: 12_000_000_000,
    };
    invalid(build.runtime_filter_sink_merge(merge));
    invalid(sink.runtime_filter_sink_merge(FilterMerge {
        build_rows: 0,
        ..merge
    }));
    let merged = sink.runtime_filter_sink_merge(merge)?;
    invalid(merged.runtime_filter_sink_merge(merge));
    for (policy, expected) in [
        (FilterWait::Build, "wait=build"),
        (FilterWait::Never, "wait=never"),
    ] {
        let source = probe.runtime_filter_source(5, 0, policy)?;
        let join = source.inner_hash_join(&merged, &[0], &[0])?;
        assert_eq!(join.kind(), Kind::HashJoin);
        let plan = Plan::from_root(&join)?;
        assert!(plan.describe().contains("build=right"));
        assert!(
            plan.describe()
                .contains("merge=edge 7 senders=4 rows=12000000000")
        );
        assert!(plan.describe().contains(expected));
        let left = join.input().unwrap();
        let right = join.right_input().unwrap();
        drop((plan, join, source));
        assert_eq!(left.kind(), Kind::RuntimeFilterSource);
        assert_eq!(right.kind(), Kind::RuntimeFilterSink);
        assert_eq!(right.schema().field(0)?, build_schema.field(0)?);
    }
    assert!(!Plan::from_root(&sink)?.describe().contains("merge="));
    Ok(())
}

#[test]
fn invalid_contracts_do_not_consume_the_input() -> Result<(), PlanError> {
    let schema = Schema::new(&[field("id", DataType::Int64, false)])?;
    let rows = PlanNode::scan_parquet("file", &schema)?;
    let port = Port {
        edge_id: 1,
        scheme: PartitionScheme::Hash(&[]),
        partition_count: 2,
        sender_count: 1,
        states: &[],
    };
    invalid(rows.exchange_sink(&port));
    invalid(rows.exchange_sink(&Port {
        scheme: PartitionScheme::Single,
        ..port
    }));
    invalid(rows.aggregate(Phase::Single, &[], &[]));
    invalid(rows.aggregate(Phase::Single, &[], &[measure(Agg::Avg, 0, "avg")]));
    invalid(rows.sort(&[]));
    let key = SortKey {
        column: 0,
        descending: false,
        nulls_first: true,
    };
    invalid(rows.sort(&[key, key]));
    invalid(rows.top_n(0, &[key]));
    invalid(rows.output(""));
    let totals = rows.aggregate(Phase::Single, &[], &[measure(Agg::Sum, 0, "total")])?;
    assert_eq!(
        totals.schema().field(0)?,
        field("total", DataType::Int64, true)
    );
    Ok(())
}
