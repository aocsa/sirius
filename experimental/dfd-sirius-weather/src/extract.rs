use datafusion::{
    arrow::datatypes::DataType,
    common::{DataFusionError, Result},
    datasource::{physical_plan::FileScanConfig, source::DataSourceExec},
    physical_plan::{
        ExecutionPlan, ExecutionPlanProperties, Partitioning, PhysicalExpr,
        aggregates::{AggregateExec, AggregateMode},
        coalesce_partitions::CoalescePartitionsExec,
        expressions::{Column, Literal},
        projection::ProjectionExec,
        repartition::RepartitionExec,
    },
};
use datafusion_distributed::{
    DistributedExec, DistributedLeafExec, NetworkBoundary, NetworkCoalesceExec, NetworkShuffleExec,
    Stage,
};
use std::{collections::BTreeMap, path::Path, sync::Arc};

type Node = Arc<dyn ExecutionPlan>;
fn unsupported(msg: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(msg.into())
}

#[derive(Clone, Debug)]
pub struct Split {
    pub path: String,
    pub start: u64,
    pub end: u64,
}
pub struct Stages {
    pub query: String,
    pub inputs: Vec<Vec<Split>>,
    pub merges: usize,
    pub hash_id: usize,
    pub gather_id: usize,
    pub output: [String; 2],
}

fn at(expr: &Arc<dyn PhysicalExpr>, index: usize) -> bool {
    expr.downcast_ref::<Column>()
        .is_some_and(|c| c.index() == index)
}

fn aggregate(node: &Node, mode: AggregateMode) -> Result<&Node> {
    let agg = node
        .downcast_ref::<AggregateExec>()
        .ok_or_else(|| unsupported(format!("expected {mode:?}, got {}", node.name())))?;
    let [count] = agg.aggr_expr() else {
        return Err(unsupported("expected one measure"));
    };
    let groups = agg.group_expr();
    if agg.mode() != &mode
        || !groups.is_single()
        || groups.expr().len() != 1
        || !at(&groups.expr()[0].0, 0)
        || agg.limit_options().is_some()
        || node.fetch().is_some()
        || agg.filter_expr().iter().any(Option::is_some)
        || count.fun().name() != "count"
        || count.is_distinct()
        || !count.order_bys().is_empty()
        || !matches!(count.expressions().as_slice(), [e] if e.downcast_ref::<Literal>().is_some_and(|v| !v.value().is_null()))
    {
        return Err(unsupported(
            "only a simple GROUP BY with COUNT(*) is supported; COUNT(column), filters and limits are not",
        ));
    }
    Ok(agg.input())
}

fn local(stage: &Stage) -> Result<&Node> {
    stage
        .local_plan()
        .ok_or_else(|| unsupported("stage already dispatched"))
}

fn ranges(variant: &Node, root: &Path, weather: bool) -> Result<Vec<Split>> {
    let scan = variant
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| unsupported("expected DataSourceExec"))?;
    let cfg = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| unsupported("expected file scan"))?;
    // For lineitem the explicit FilterExec is translated; Parquet pruning is redundant.
    if cfg.limit.is_some()
        || (weather
            && (cfg.file_source.filter().is_some() || cfg.file_schema().fields().len() != 1))
    {
        return Err(unsupported("unsupported scan limit or weather predicate"));
    }
    let mut splits = vec![];
    for file in cfg.file_groups.iter().flat_map(|g| g.files()) {
        let base: &url::Url = cfg.object_store_url.as_ref();
        let url = base
            .join(file.object_meta.location.as_ref())
            .map_err(|_| unsupported("bad object URL"))?;
        let path = url
            .to_file_path()
            .map_err(|_| unsupported("expected local file"))?
            .canonicalize()?;
        if path.parent() != Some(root) || path.extension().is_none_or(|x| x != "parquet") {
            return Err(unsupported("file outside dataset"));
        }
        let (start, end) = match &file.range {
            None => (0, file.object_meta.size),
            Some(r) if r.start >= 0 && r.end > r.start => (r.start as u64, r.end as u64),
            _ => return Err(unsupported("invalid byte range")),
        };
        splits.push(Split {
            path: path
                .to_str()
                .ok_or_else(|| unsupported("non UTF-8 file"))?
                .into(),
            start,
            end,
        });
    }
    if splits.is_empty() {
        return Err(unsupported("empty scan rank"));
    }
    Ok(splits)
}

fn check_coverage(mut intervals: Vec<(u64, u64)>, length: u64) -> Result<()> {
    intervals.sort_unstable();
    let mut next = 0;
    for (start, end) in intervals {
        if start != next || end <= start || end > length {
            return Err(unsupported("gap or overlap in scan splits"));
        }
        next = end;
    }
    if next != length {
        return Err(unsupported("incomplete scan coverage"));
    }
    Ok(())
}

pub fn inspect(plan: &Node, root: &Path) -> Result<Stages> {
    if !plan.is::<DistributedExec>() {
        return Err(unsupported("expected a distributed plan"));
    }
    let children = plan.children();
    let [head] = children.as_slice() else {
        return Err(unsupported("expected one coordinator head"));
    };
    let head = head
        .downcast_ref::<CoalescePartitionsExec>()
        .ok_or_else(|| unsupported("expected coordinator coalesce"))?;
    if head.fetch().is_some() {
        return Err(unsupported("LIMIT unsupported"));
    }
    let merge = head
        .input()
        .downcast_ref::<NetworkCoalesceExec>()
        .ok_or_else(|| unsupported("expected gather"))?
        .input_stage();
    let mut final_node = local(merge)?;
    if let Some(p) = final_node.downcast_ref::<ProjectionExec>() {
        if p.expr().len() != 2
            || p.expr().iter().enumerate().any(|(i, e)| !at(&e.expr, i))
            || p.fetch().is_some()
        {
            return Err(unsupported(
                "only order-preserving output aliases supported",
            ));
        }
        final_node = p.input();
    }
    let shuffle = aggregate(final_node, AggregateMode::FinalPartitioned)?;
    let source = shuffle
        .downcast_ref::<NetworkShuffleExec>()
        .ok_or_else(|| unsupported("expected hash exchange"))?
        .input_stage();
    let hash = local(source)?
        .downcast_ref::<RepartitionExec>()
        .ok_or_else(|| unsupported("expected producer repartition"))?;
    let Partitioning::Hash(keys, buckets) = hash.partitioning() else {
        return Err(unsupported("not a hash repartition"));
    };
    if keys.len() != 1
        || !at(&keys[0], 0)
        || *buckets != merge.task_count() * shuffle.output_partitioning().partition_count()
    {
        return Err(unsupported("unsupported exchange key or fanout"));
    }
    let leaf = aggregate(hash.input(), AggregateMode::Partial)?;
    let schema = leaf.schema();
    let out = plan.schema();
    if schema.fields().len() != 1
        || schema.field(0).name() != "RainToday"
        || !schema.field(0).is_nullable()
        || !matches!(
            schema.field(0).data_type(),
            DataType::Utf8 | DataType::Utf8View
        )
        || out.fields().len() != 2
        || out.field(0).data_type() != schema.field(0).data_type()
        || out.field(1).data_type() != &DataType::Int64
    {
        return Err(unsupported(
            "expected RainToday: nullable string and count: Int64",
        ));
    }
    let inputs = scan_inputs(leaf, root, source, true)?;
    eprintln!(
        "DataFusion hash buckets={buckets}; consumer tasks={}",
        merge.task_count()
    );
    if source.query_id() != merge.query_id() {
        return Err(unsupported("mixed query ids"));
    }
    Ok(Stages {
        query: source.query_id().to_string(),
        inputs,
        merges: merge.task_count(),
        hash_id: source.num(),
        gather_id: merge.num(),
        output: [out.field(0).name().clone(), out.field(1).name().clone()],
    })
}

pub fn scan_inputs(
    leaf: &Node,
    root: &Path,
    source: &Stage,
    weather: bool,
) -> Result<Vec<Vec<Split>>> {
    task_splits(leaf, root, source.task_count(), weather)
}

pub fn task_splits(
    leaf: &Node,
    root: &Path,
    width: usize,
    weather: bool,
) -> Result<Vec<Vec<Split>>> {
    let tasks = leaf
        .downcast_ref::<DistributedLeafExec>()
        .ok_or_else(|| unsupported("expected distributed scan variants"))?;
    let inputs = tasks
        .variants()
        .iter()
        .map(|t| ranges(t, root, weather))
        .collect::<Result<Vec<_>>>()?;
    if inputs.len() != width {
        return Err(unsupported("scan width mismatch"));
    }
    let mut files = BTreeMap::<&str, Vec<_>>::new();
    for s in inputs.iter().flatten() {
        files.entry(&s.path).or_default().push((s.start, s.end));
    }
    for item in std::fs::read_dir(root)? {
        let path = item?.path();
        if path.extension().is_some_and(|x| x == "parquet") {
            let spans = files
                .remove(path.to_str().unwrap_or_default())
                .ok_or_else(|| unsupported("missing file"))?;
            check_coverage(spans, path.metadata()?.len())?;
        }
    }
    if !files.is_empty() {
        return Err(unsupported("unmatched scan files"));
    }
    Ok(inputs)
}

#[test]
fn duplicate_splits_are_rejected() {
    assert!(check_coverage(vec![(0, 10), (0, 10)], 10).is_err());
    assert!(check_coverage(vec![(0, 4), (5, 10)], 10).is_err());
    check_coverage(vec![(4, 10), (0, 4)], 10).unwrap();
}
