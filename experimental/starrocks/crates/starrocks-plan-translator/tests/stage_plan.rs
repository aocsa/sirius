//! Joins the fragment instances the StarRocks FE sent for one query into its plan of stages.
//!
//! The fixture is `SELECT region, SUM(amount) FROM FILES(...) GROUP BY region` on 2 CNs. The FE
//! ran it as one leaf instance, two merge instances and one gather instance, and the recording
//! holds one instance of each fragment, so the tests rebuild the second merge instance from the
//! first.
//!
//! `weather-4cn` is `SELECT RainToday, count(*) FROM FILES(...) GROUP BY RainToday` on 4 CNs with
//! `parallel_exchange_instance_num = 2`, recorded whole: 4 leaf, 2 merge and 1 gather instance.

use starrocks_plan_translator::stage_plan::{
    StagePlan, StagePlanError, describe_instance, probe_inputs,
};
use starrocks_thrift::data_sinks::TDataStreamSink;
use starrocks_thrift::internal_service::{TExecPlanFragmentParams, TPlanFragmentExecParams};
use starrocks_thrift::partitions::TPartitionType;
use starrocks_thrift::plan_nodes::TPlanNodeType;
use starrocks_thrift::types::TUniqueId;
use thrift::protocol::{TBinaryInputProtocol, TSerializable};

const LEAF: usize = 0;
const MERGE: usize = 1;
const MERGE_SIBLING: usize = 2;

/// Node id of the merge fragment's `EXCHANGE_NODE`, which the leaf sends to.
const LEAF_TO_MERGE: i32 = 2;
/// Node id of the gather fragment's `EXCHANGE_NODE`, which the merge instances send to.
const MERGE_TO_GATHER: i32 = 4;

/// Reads a recorded fragment instance of the 2-CN GROUP BY query.
fn load(name: &str) -> TExecPlanFragmentParams {
    load_from("2cn-files-group-by", name)
}

fn load_from(dir: &str, name: &str) -> TExecPlanFragmentParams {
    let path = format!(
        "{}/tests/fixtures/{dir}/{name}.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    let bytes = std::fs::read(&path).unwrap_or_else(|err| panic!("{path}: {err}"));
    let mut protocol = TBinaryInputProtocol::new(bytes.as_slice(), true);
    TExecPlanFragmentParams::read_from_in_protocol(&mut protocol)
        .unwrap_or_else(|err| panic!("{path}: {err}"))
}

fn exec(instance: &mut TExecPlanFragmentParams) -> &mut TPlanFragmentExecParams {
    instance.params.as_mut().unwrap()
}

fn stream_sink(instance: &mut TExecPlanFragmentParams) -> &mut TDataStreamSink {
    let sink = instance.fragment.as_mut().unwrap().output_sink.as_mut();
    sink.unwrap().stream_sink.as_mut().unwrap()
}

/// Another instance of `instance`'s fragment, as the FE numbers a fragment's instances.
fn sibling(
    instance: &TExecPlanFragmentParams,
    fragment_instance_id: TUniqueId,
) -> TExecPlanFragmentParams {
    let mut sibling = instance.clone();
    sibling.backend_num = instance.backend_num.map(|backend_num| backend_num + 1);
    let exec = exec(&mut sibling);
    exec.fragment_instance_id = fragment_instance_id;
    exec.sender_id = exec.sender_id.map(|sender_id| sender_id + 1);
    sibling
}

/// The four instances the FE sent: `[LEAF, MERGE, MERGE_SIBLING, gather]`. The second merge
/// instance is the other destination the leaf lists.
fn recorded() -> Vec<TExecPlanFragmentParams> {
    let mut leaf = load("leaf");
    let merge = load("merge");
    let other_merge = exec(&mut leaf).destinations.as_ref().unwrap()[1]
        .fragment_instance_id
        .clone();
    let merge_sibling = sibling(&merge, other_merge);
    vec![leaf, merge, merge_sibling, load("gather")]
}

/// [`recorded`] with a second leaf instance, which the FE did not plan: both merge instances
/// are told to expect two senders.
fn with_two_leaves() -> Vec<TExecPlanFragmentParams> {
    let mut instances = recorded();
    for merge in [MERGE, MERGE_SIBLING] {
        let senders = &mut exec(&mut instances[merge]).per_exch_num_senders;
        senders.insert(LEAF_TO_MERGE, 2);
    }
    instances.push(second_leaf(&instances[LEAF]));
    instances
}

fn second_leaf(leaf: &TExecPlanFragmentParams) -> TExecPlanFragmentParams {
    let mut id = leaf.params.as_ref().unwrap().fragment_instance_id.clone();
    id.lo += 100;
    sibling(leaf, id)
}

fn error(instances: &[TExecPlanFragmentParams]) -> StagePlanError {
    StagePlan::from_instances(instances).unwrap_err()
}

#[test]
fn describes_the_recorded_query() {
    let plan = StagePlan::from_instances(&recorded()).unwrap();

    assert_eq!(
        plan.describe(),
        "\
worker sets: frag2[1], frag1[2], frag0[1]
bindings:    frag2 -> [?]   frag1 -> [127.0.0.1:9102, 127.0.0.1:9112]   frag0 -> [127.0.0.1:9102]

Stage S1 on frag2[1]
ExchangeSink x2 hash(region) -> S2 [frag1#0..1]
└─ Aggregate partial keys=[region] measures=[sum(amount)]
   └─ Scan FILES [region, amount]  shards=explicit_splits
Stage S2 on frag1[2]
ExchangeSink x4 gather -> S3 [frag0#0]
└─ Aggregate final keys=[region] measures=[sum(amount)]
   └─ ExchangeSource x2 <- S1 senders=[frag2#0]
Stage S3 on frag0[1]
Output \"result\"
└─ ExchangeSource x4 <- S2 senders=[frag1#0..1]
"
    );
}

#[test]
fn describes_the_weather_query_on_four_cns() {
    let instances: Vec<_> = [
        "leaf-0", "leaf-1", "leaf-2", "leaf-3", "merge-0", "merge-1", "gather",
    ]
    .iter()
    .map(|name| load_from("weather-4cn", name))
    .collect();
    let plan = StagePlan::from_instances(&instances).unwrap();
    assert_eq!(
        plan.describe(),
        "\
worker sets: frag2[4], frag1[2], frag0[1]
bindings:    frag2 -> [?, ?, ?, ?]   frag1 -> [127.0.0.1:8260, 127.0.0.1:8160]   frag0 -> [127.0.0.1:8160]

Stage S1 on frag2[4]
ExchangeSink x2 hash(RainToday) -> S2 [frag1#0..1]
└─ Aggregate partial keys=[RainToday] measures=[count(*)]
   └─ Scan FILES [RainToday]  shards=explicit_splits
Stage S2 on frag1[2]
ExchangeSink x4 gather -> S3 [frag0#0]
└─ Aggregate final keys=[RainToday] measures=[count(*)]
   └─ ExchangeSource x2 <- S1 senders=[frag2#0..3]
Stage S3 on frag0[1]
Output \"result\"
└─ ExchangeSource x4 <- S2 senders=[frag1#0..1]
"
    );
}

#[test]
fn describes_each_weather_instance_on_its_own() {
    let describe = |name: &str| describe_instance(&load_from("weather-4cn", name)).unwrap();
    assert_eq!(
        describe("leaf-0"),
        "\
ExchangeSink x2 hash(RainToday) -> [127.0.0.1:8260, 127.0.0.1:8160]
└─ Aggregate partial keys=[RainToday] measures=[count(*)]
   └─ Scan FILES [RainToday]  shards=explicit_splits
"
    );
    // The merge reads columns that the leaf's aggregation names, and the leaf is not here.
    assert_eq!(
        describe("merge-1"),
        "\
ExchangeSink x4 gather -> [127.0.0.1:8160]
└─ Aggregate final keys=[slot 1] measures=[count(slot 10)]
   └─ ExchangeSource x2 <- 4 senders
"
    );
    assert_eq!(
        describe("gather"),
        "\
Output \"result\"
└─ ExchangeSource x4 <- 2 senders
"
    );
}

#[test]
fn describes_a_stage_of_two_leaf_instances() {
    let plan = StagePlan::from_instances(&with_two_leaves()).unwrap();

    assert_eq!(
        plan.describe(),
        "\
worker sets: frag2[2], frag1[2], frag0[1]
bindings:    frag2 -> [?, ?]   frag1 -> [127.0.0.1:9102, 127.0.0.1:9112]   frag0 -> [127.0.0.1:9102]

Stage S1 on frag2[2]
ExchangeSink x2 hash(region) -> S2 [frag1#0..1]
└─ Aggregate partial keys=[region] measures=[sum(amount)]
   └─ Scan FILES [region, amount]  shards=explicit_splits
Stage S2 on frag1[2]
ExchangeSink x4 gather -> S3 [frag0#0]
└─ Aggregate final keys=[region] measures=[sum(amount)]
   └─ ExchangeSource x2 <- S1 senders=[frag2#0..1]
Stage S3 on frag0[1]
Output \"result\"
└─ ExchangeSource x4 <- S2 senders=[frag1#0..1]
"
    );
}

#[test]
fn instance_order_does_not_change_the_text() {
    let instances = with_two_leaves();
    let expected = StagePlan::from_instances(&instances).unwrap().describe();

    let mut reversed = instances.clone();
    reversed.reverse();
    let mut rotated = instances;
    rotated.rotate_left(2);

    for reordered in [reversed, rotated] {
        let plan = StagePlan::from_instances(&reordered).unwrap();
        assert_eq!(plan.describe(), expected);
    }
}

#[test]
fn a_sender_stage_needs_a_receiver_stage() {
    let mut instances = recorded();
    instances.pop();

    assert_eq!(
        error(&instances),
        StagePlanError::NoReceiver {
            exchange_id: MERGE_TO_GATHER
        }
    );
}

#[test]
fn a_receiver_stage_needs_a_sender_stage() {
    let mut instances = recorded();
    instances.remove(LEAF);

    assert_eq!(
        error(&instances),
        StagePlanError::NoSender {
            exchange_id: LEAF_TO_MERGE
        }
    );
}

#[test]
fn a_receiver_expects_the_senders_present() {
    let mut instances = recorded();
    instances.push(second_leaf(&instances[LEAF]));

    assert_eq!(
        error(&instances),
        StagePlanError::SenderCountMismatch {
            exchange_id: LEAF_TO_MERGE,
            declared: 1,
            present: 2
        }
    );
}

#[test]
fn sender_instances_agree_on_the_mode() {
    let mut instances = with_two_leaves();
    stream_sink(&mut instances[LEAF]).output_partition.type_ = TPartitionType::UNPARTITIONED;

    assert_eq!(
        error(&instances),
        StagePlanError::SenderModesDisagree {
            exchange_id: LEAF_TO_MERGE
        }
    );
}

#[test]
fn sender_instances_agree_on_the_destinations() {
    let mut instances = recorded();
    let destinations = exec(&mut instances[MERGE_SIBLING]).destinations.as_mut();
    destinations.unwrap()[0].brpc_server.as_mut().unwrap().port += 1;

    assert_eq!(
        error(&instances),
        StagePlanError::SenderDestinationsDisagree {
            exchange_id: MERGE_TO_GATHER
        }
    );
}

#[test]
fn senders_address_every_receiver_instance() {
    let mut instances = recorded();
    exec(&mut instances[LEAF])
        .destinations
        .as_mut()
        .unwrap()
        .pop();

    assert_eq!(
        error(&instances),
        StagePlanError::DestinationCountMismatch {
            exchange_id: LEAF_TO_MERGE,
            destinations: 1,
            receivers: 2
        }
    );
}

#[test]
fn senders_address_only_receiver_instances() {
    let mut instances = recorded();
    let destinations = exec(&mut instances[LEAF]).destinations.as_mut().unwrap();
    destinations[1].fragment_instance_id.lo += 100;
    let stray = destinations[1].fragment_instance_id.clone();

    assert_eq!(
        error(&instances),
        StagePlanError::UnknownDestination {
            exchange_id: LEAF_TO_MERGE,
            fragment_instance_id: stray
        }
    );
}

#[test]
fn a_partition_type_the_cn_refuses_has_no_mode() {
    let mut instances = recorded();
    stream_sink(&mut instances[LEAF]).output_partition.type_ = TPartitionType::RANGE_PARTITIONED;

    assert_eq!(
        error(&instances),
        StagePlanError::UnsupportedPartition {
            exchange_id: LEAF_TO_MERGE,
            partition: TPartitionType::RANGE_PARTITIONED
        }
    );
}

/// The merge instance with its plan replaced by nodes of the given `(node id, type, children)`,
/// in preorder.
fn with_plan(shape: &[(i32, TPlanNodeType, i32)]) -> TExecPlanFragmentParams {
    let mut instance = recorded().swap_remove(MERGE);
    let plan = instance.fragment.as_mut().unwrap().plan.as_mut().unwrap();
    let template = plan.nodes[0].clone();
    plan.nodes = shape
        .iter()
        .map(|&(node_id, node_type, num_children)| {
            let mut node = template.clone();
            node.node_id = node_id;
            node.node_type = node_type;
            node.num_children = num_children;
            node
        })
        .collect();
    instance
}

const JOIN: TPlanNodeType = TPlanNodeType::HASH_JOIN_NODE;
const EXCHANGE: TPlanNodeType = TPlanNodeType::EXCHANGE_NODE;
const SCAN: TPlanNodeType = TPlanNodeType::HDFS_SCAN_NODE;
const AGGREGATE: TPlanNodeType = TPlanNodeType::AGGREGATION_NODE;

#[test]
fn a_joins_probe_exchange_waits_for_its_build_exchange() {
    let plan = with_plan(&[
        (20, AGGREGATE, 1),
        (19, JOIN, 2),
        (2, EXCHANGE, 0),
        (10, EXCHANGE, 0),
    ]);
    assert_eq!(probe_inputs(&plan), vec![(2, vec![10])]);
}

#[test]
fn a_probe_exchange_under_several_joins_waits_for_every_build_above_it() {
    let plan = with_plan(&[
        (30, JOIN, 2),
        (29, JOIN, 2),
        (28, JOIN, 2),
        (6, EXCHANGE, 0),
        (8, EXCHANGE, 0),
        (12, EXCHANGE, 0),
        (16, EXCHANGE, 0),
    ]);
    assert_eq!(probe_inputs(&plan), vec![(6, vec![16, 12, 8])]);
}

#[test]
fn a_join_inside_a_build_side_has_its_own_probe_exchange() {
    let plan = with_plan(&[
        (9, JOIN, 2),
        (1, EXCHANGE, 0),
        (8, JOIN, 2),
        (2, EXCHANGE, 0),
        (3, EXCHANGE, 0),
    ]);
    assert_eq!(probe_inputs(&plan), vec![(2, vec![3]), (1, vec![2, 3])]);
}

#[test]
fn only_an_exchange_that_a_join_probes_waits() {
    let scan_probes = with_plan(&[(9, JOIN, 2), (1, SCAN, 0), (2, EXCHANGE, 0)]);
    assert_eq!(probe_inputs(&scan_probes), vec![]);
    let scan_builds = with_plan(&[(9, JOIN, 2), (1, EXCHANGE, 0), (2, SCAN, 0)]);
    assert_eq!(probe_inputs(&scan_builds), vec![]);
    let no_join = with_plan(&[(9, AGGREGATE, 1), (1, EXCHANGE, 0)]);
    assert_eq!(probe_inputs(&no_join), vec![]);
    let union = with_plan(&[
        (9, TPlanNodeType::UNION_NODE, 2),
        (1, EXCHANGE, 0),
        (2, EXCHANGE, 0),
    ]);
    assert_eq!(probe_inputs(&union), vec![]);
}
