//! One query's fragment instances joined into a plan of stages.
//!
//! The FE splits a query into fragments and sends each compute node one
//! `TExecPlanFragmentParams` per fragment instance, so no CN holds the whole query.
//! [`StagePlan::from_instances`] joins every instance of one query into one plan, and
//! [`StagePlan::describe`] prints it in the notation of the libsirius design book:
//!
//! ```text
//! worker sets: frag2[1], frag1[2], frag0[1]
//! bindings:    frag2 -> [?]   frag1 -> [127.0.0.1:9102, 127.0.0.1:9112]   frag0 -> [127.0.0.1:9102]
//!
//! Stage S1 on frag2[1]
//! ExchangeSink x2 hash(region) -> S2 [frag1#0..1]
//! └─ Aggregate partial keys=[region] measures=[sum(amount)]
//!    └─ Scan FILES [region, amount]  shards=explicit_splits
//! Stage S2 on frag1[2]
//! ExchangeSink x4 gather -> S3 [frag0#0]
//! └─ Aggregate final keys=[region] measures=[sum(amount)]
//!    └─ ExchangeSource x2 <- S1 senders=[frag2#0]
//! Stage S3 on frag0[1]
//! Output "result"
//! └─ ExchangeSource x4 <- S2 senders=[frag1#0..1]
//! ```
//!
//! Nothing executes this plan. It explains the query, and building it checks that the two ends
//! of every exchange agree ([`StagePlanError`]).
//!
//! | Notation                    | Read from the instances |
//! |-----------------------------|-------------------------|
//! | stage, worker set           | one FE fragment: the instances whose plans carry the same node ids |
//! | `[n]`                       | how many instances of the fragment are present |
//! | `frag0`, `frag1`, ...       | breadth-first from the fragment without a stream sink |
//! | `x<id>`                     | `stream_sink.dest_node_id` on the sender, the `EXCHANGE_NODE` id on the receiver |
//! | `hash`/`gather`/`broadcast` | `stream_sink.output_partition` and the destination count, as the CN's `sink_mode` |
//! | targets, bindings           | the sender's `params.destinations`, in FE order |
//! | `senders=`                  | the sender fragment's instances, checked against `per_exch_num_senders` |
//! | `shards=explicit_splits`    | the FE gives each instance its own scan ranges |
//!
//! Stages print leaf first, so `S1` is the last worker set. A fragment with a multi-cast or
//! split sink has no `stream_sink` and counts as sending nothing: its receivers fail with
//! [`StagePlanError::NoSender`].

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use starrocks_thrift::data_sinks::{TDataStreamSink, TPlanFragmentDestination};
use starrocks_thrift::exprs::{TExpr, TExprNode};
use starrocks_thrift::internal_service::{TExecPlanFragmentParams, TPlanFragmentExecParams};
use starrocks_thrift::partitions::TPartitionType;
use starrocks_thrift::plan_nodes::{TAggregationNode, TPlanNode, TPlanNodeType};
use starrocks_thrift::types::TUniqueId;

use crate::agg_phase::{self, AggPhase};
use crate::descriptor_table::{DescriptorTable, SlotKey};

/// The stages of one query, root first (`frag0`, `frag1`, ...).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagePlan {
    /// One stage per FE fragment, numbered breadth-first from the root.
    pub stages: Vec<Stage>,
}

/// One FE fragment and the instances that run it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage {
    /// Name of the stage's worker set: `frag<i>`, `frag0` being the root.
    pub worker_set: String,
    /// Number of instances of the fragment.
    pub width: usize,
    /// brpc `host:port` of each worker, in the order the senders address them. `None` where
    /// no sender names the worker, which is every worker of a leaf stage.
    pub endpoints: Vec<Option<String>>,
    /// The exchange the stage sends to. `None` for the root, which returns the result.
    pub output: Option<EdgeOutput>,
    /// The exchanges the stage reads, one per `EXCHANGE_NODE`, in plan order.
    pub inputs: Vec<EdgeInput>,
    /// One printed line per plan node, indented as a tree, without the edges.
    pub body: Vec<String>,
}

/// The sending end of an exchange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdgeOutput {
    /// Node id of the receiver's `EXCHANGE_NODE`.
    pub exchange_id: i32,
    /// How rows spread over the targets.
    pub mode: EdgeMode,
    /// Number of receiver instances each sender addresses.
    pub target_count: usize,
}

/// The receiving end of an exchange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdgeInput {
    /// Node id of the `EXCHANGE_NODE`.
    pub exchange_id: i32,
    /// Number of sender instances feeding the exchange.
    pub sender_count: usize,
    /// Index of the exchange node's line in [`Stage::body`].
    body_line: usize,
}

/// How a sender spreads its rows over an exchange's targets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EdgeMode {
    /// Each row goes to the target its key columns hash to.
    Hash {
        /// Names of the partition key columns.
        keys: Vec<String>,
    },
    /// Every row goes to the one target.
    Gather,
    /// Every row goes to every target.
    Broadcast,
}

impl fmt::Display for EdgeMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hash { keys } => write!(f, "hash({})", keys.join(", ")),
            Self::Gather => f.write_str("gather"),
            Self::Broadcast => f.write_str("broadcast"),
        }
    }
}

/// A way the instances of one query disagree about an exchange.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum StagePlanError {
    /// A stage sends to an exchange that no stage present reads.
    #[error("exchange {exchange_id} has a sender stage but no receiver stage")]
    NoReceiver {
        /// The sink's `dest_node_id`.
        exchange_id: i32,
    },
    /// A stage reads an exchange that no stage present sends to.
    #[error("exchange {exchange_id} has a receiver stage but no sender stage")]
    NoSender {
        /// Node id of the `EXCHANGE_NODE`.
        exchange_id: i32,
    },
    /// A receiver instance expects a sender count other than the sender instances present.
    #[error(
        "exchange {exchange_id}: a receiver expects {declared} senders, but {present} sender \
         instances are present"
    )]
    SenderCountMismatch {
        /// Node id of the `EXCHANGE_NODE`.
        exchange_id: i32,
        /// The receiver's `per_exch_num_senders` entry, 0 when it has none.
        declared: i32,
        /// Number of instances of the sender stage.
        present: usize,
    },
    /// Two instances of the sender stage would spread their rows differently.
    #[error("exchange {exchange_id}: its sender instances disagree on the exchange mode")]
    SenderModesDisagree {
        /// The sink's `dest_node_id`.
        exchange_id: i32,
    },
    /// Two instances of the sender stage list different destinations.
    #[error("exchange {exchange_id}: its sender instances disagree on the destinations")]
    SenderDestinationsDisagree {
        /// The sink's `dest_node_id`.
        exchange_id: i32,
    },
    /// The senders address a number of targets other than the receiver instances present.
    #[error(
        "exchange {exchange_id}: its senders list {destinations} destinations, but {receivers} \
         receiver instances are present"
    )]
    DestinationCountMismatch {
        /// The sink's `dest_node_id`.
        exchange_id: i32,
        /// Number of destinations each sender lists.
        destinations: usize,
        /// Number of instances of the receiver stage.
        receivers: usize,
    },
    /// The senders address a fragment instance that is not an instance of the receiver stage.
    #[error(
        "exchange {exchange_id}: destination {fragment_instance_id:?} is not an instance of the \
         receiver stage"
    )]
    UnknownDestination {
        /// The sink's `dest_node_id`.
        exchange_id: i32,
        /// The destination's fragment instance id.
        fragment_instance_id: TUniqueId,
    },
    /// The sink's partition type is one the CN's `sink_mode` refuses.
    #[error("exchange {exchange_id}: partition type {partition:?} has no exchange mode")]
    UnsupportedPartition {
        /// The sink's `dest_node_id`.
        exchange_id: i32,
        /// The sink's `output_partition.type_`.
        partition: TPartitionType,
    },
}

impl StagePlan {
    /// Joins the fragment instances of one query into its plan of stages, or says how two of
    /// them disagree about an exchange. The order of `instances` does not matter.
    pub fn from_instances(instances: &[TExecPlanFragmentParams]) -> Result<Self, StagePlanError> {
        let mut by_plan: BTreeMap<Vec<i32>, Vec<&TExecPlanFragmentParams>> = BTreeMap::new();
        for instance in instances {
            let node_ids = plan_nodes(instance).iter().map(|node| node.node_id);
            by_plan
                .entry(node_ids.collect())
                .or_default()
                .push(instance);
        }
        let fragments: Vec<Fragment<'_>> = by_plan
            .into_values()
            .map(|instances| Fragment { instances })
            .collect();

        let sender_of: HashMap<i32, usize> = fragments
            .iter()
            .enumerate()
            .filter_map(|(index, fragment)| Some((fragment.sink()?.dest_node_id, index)))
            .collect();
        let receiver_of: HashMap<i32, usize> = fragments
            .iter()
            .enumerate()
            .flat_map(|(index, fragment)| fragment.exchange_ids().map(move |id| (id, index)))
            .collect();
        for fragment in &fragments {
            if let Some(exchange_id) = fragment.sink().map(|sink| sink.dest_node_id)
                && !receiver_of.contains_key(&exchange_id)
            {
                return Err(StagePlanError::NoReceiver { exchange_id });
            }
            if let Some(exchange_id) = fragment
                .exchange_ids()
                .find(|id| !sender_of.contains_key(id))
            {
                return Err(StagePlanError::NoSender { exchange_id });
            }
        }

        let mut order: Vec<usize> = (0..fragments.len())
            .filter(|&index| fragments[index].sink().is_none())
            .collect();
        let mut visited = 0;
        while visited < order.len() {
            let fragment = &fragments[order[visited]];
            order.extend(fragment.exchange_ids().map(|id| sender_of[&id]));
            visited += 1;
        }

        // A slot gets its name from the aggregation below it, which can be in a sender stage.
        let mut names = Names::new(instances);
        for &index in order.iter().rev() {
            for node in fragments[index].nodes().iter().rev() {
                if let Some(agg) = &node.agg_node {
                    names.name_aggregate_outputs(agg);
                }
            }
        }

        let mut edges: HashMap<i32, Edge<'_>> = HashMap::new();
        for sender in &fragments {
            if let Some(sink) = sender.sink() {
                let receiver = &fragments[receiver_of[&sink.dest_node_id]];
                let edge = Edge::check(sink, sender, receiver, &names)?;
                edges.insert(sink.dest_node_id, edge);
            }
        }

        let stages = order.iter().enumerate().map(|(position, &index)| {
            let fragment = &fragments[index];
            let width = fragment.instances.len();
            let nodes = fragment.nodes();
            let inputs: Vec<EdgeInput> = nodes
                .iter()
                .enumerate()
                .filter(|(_, node)| node.node_type == TPlanNodeType::EXCHANGE_NODE)
                .map(|(body_line, node)| EdgeInput {
                    exchange_id: node.node_id,
                    sender_count: edges[&node.node_id].sender_count,
                    body_line,
                })
                .collect();
            let endpoints = match inputs.first() {
                Some(input) => edges[&input.exchange_id]
                    .destinations
                    .iter()
                    .map(|destination| {
                        let address = destination.brpc_server.as_ref()?;
                        Some(format!("{}:{}", address.hostname, address.port))
                    })
                    .collect(),
                None => vec![None; width],
            };
            Stage {
                worker_set: format!("frag{position}"),
                width,
                endpoints,
                output: fragment.sink().map(|sink| {
                    let edge = &edges[&sink.dest_node_id];
                    EdgeOutput {
                        exchange_id: sink.dest_node_id,
                        mode: edge.mode.clone(),
                        target_count: edge.destinations.len(),
                    }
                }),
                inputs,
                body: body(nodes, &names),
            }
        });
        Ok(Self {
            stages: stages.collect(),
        })
    }

    /// Prints the plan in the design book's notation, leaf stage first.
    pub fn describe(&self) -> String {
        let printed = || self.stages.iter().enumerate().rev();
        let label = |index: usize| format!("S{}", self.stages.len() - index);
        let peer = |is_peer: &dyn Fn(&Stage) -> bool, count: usize| {
            let (stage, worker_set) = match self.stages.iter().position(is_peer) {
                Some(index) => (label(index), self.stages[index].worker_set.as_str()),
                None => ("S?".to_string(), "?"),
            };
            let last = count.saturating_sub(1);
            let range = if last == 0 {
                "0".to_string()
            } else {
                format!("0..{last}")
            };
            (stage, format!("{worker_set}#{range}"))
        };

        let worker_sets: Vec<String> = printed()
            .map(|(_, stage)| format!("{}[{}]", stage.worker_set, stage.width))
            .collect();
        let bindings: Vec<String> = printed()
            .map(|(_, stage)| {
                let endpoints: Vec<&str> = stage
                    .endpoints
                    .iter()
                    .map(|endpoint| endpoint.as_deref().unwrap_or("?"))
                    .collect();
                format!("{} -> [{}]", stage.worker_set, endpoints.join(", "))
            })
            .collect();
        let mut lines = vec![
            format!("worker sets: {}", worker_sets.join(", ")),
            format!("bindings:    {}", bindings.join("   ")),
            String::new(),
        ];
        for (index, stage) in printed() {
            lines.push(format!(
                "Stage {} on {}[{}]",
                label(index),
                stage.worker_set,
                stage.width
            ));
            lines.push(match &stage.output {
                Some(output) => {
                    let reads = |receiver: &Stage| {
                        let mut inputs = receiver.inputs.iter();
                        inputs.any(|input| input.exchange_id == output.exchange_id)
                    };
                    let (receiver, targets) = peer(&reads, output.target_count);
                    format!(
                        "ExchangeSink x{} {} -> {receiver} [{targets}]",
                        output.exchange_id, output.mode
                    )
                }
                None => "Output \"result\"".to_string(),
            });
            for (line, text) in stage.body.iter().enumerate() {
                let input = stage.inputs.iter().find(|input| input.body_line == line);
                lines.push(match input {
                    Some(input) => {
                        let sends = |sender: &Stage| {
                            let output = sender.output.as_ref();
                            output.is_some_and(|output| output.exchange_id == input.exchange_id)
                        };
                        let (sender, senders) = peer(&sends, input.sender_count);
                        format!("{text} <- {sender} senders=[{senders}]")
                    }
                    None => text.clone(),
                });
            }
        }
        lines.join("\n") + "\n"
    }
}

/// Prints one fragment instance as a stage, from what that instance alone carries. Against
/// [`StagePlan::describe`], the sink lists its destinations' brpc addresses, a source says how
/// many senders the FE declared, and a column named by a sender stage's aggregation prints as
/// `slot <id>`.
pub fn describe_instance(instance: &TExecPlanFragmentParams) -> Result<String, StagePlanError> {
    let nodes = plan_nodes(instance);
    let mut names = Names::new(std::slice::from_ref(instance));
    for node in nodes.iter().rev() {
        if let Some(agg) = &node.agg_node {
            names.name_aggregate_outputs(agg);
        }
    }
    let mut lines = vec![match stream_sink(instance) {
        Some(sink) => {
            let targets = destinations(instance);
            let mode = edge_mode(sink, targets.len(), &names)?;
            let addresses: Vec<String> = targets
                .iter()
                .map(|target| match &target.brpc_server {
                    Some(address) => format!("{}:{}", address.hostname, address.port),
                    None => "?".to_string(),
                })
                .collect();
            format!(
                "ExchangeSink x{} {mode} -> [{}]",
                sink.dest_node_id,
                addresses.join(", ")
            )
        }
        None => "Output \"result\"".to_string(),
    }];
    for (node, text) in nodes.iter().zip(body(nodes, &names)) {
        lines.push(if node.node_type == TPlanNodeType::EXCHANGE_NODE {
            let declared = exec_params(instance)
                .and_then(|exec| exec.per_exch_num_senders.get(&node.node_id))
                .copied()
                .unwrap_or(0);
            format!("{text} <- {declared} senders")
        } else {
            text
        });
    }
    Ok(lines.join("\n") + "\n")
}

/// The instances of one FE fragment. They carry the same plan, so the first one speaks for
/// the plan and the sink.
struct Fragment<'a> {
    instances: Vec<&'a TExecPlanFragmentParams>,
}

impl<'a> Fragment<'a> {
    fn nodes(&self) -> &'a [TPlanNode] {
        plan_nodes(self.instances[0])
    }

    fn sink(&self) -> Option<&'a TDataStreamSink> {
        stream_sink(self.instances[0])
    }

    fn exchange_ids(&self) -> impl Iterator<Item = i32> {
        self.nodes()
            .iter()
            .filter(|node| node.node_type == TPlanNodeType::EXCHANGE_NODE)
            .map(|node| node.node_id)
    }
}

/// One exchange whose two ends agree.
struct Edge<'a> {
    mode: EdgeMode,
    destinations: &'a [TPlanFragmentDestination],
    sender_count: usize,
}

impl<'a> Edge<'a> {
    /// Checks the instances of `sender`, whose sink is `sink`, against each other and against
    /// those of `receiver`, the fragment holding the `EXCHANGE_NODE` that `sink` names.
    fn check(
        sink: &TDataStreamSink,
        sender: &Fragment<'a>,
        receiver: &Fragment<'_>,
        names: &Names,
    ) -> Result<Self, StagePlanError> {
        let exchange_id = sink.dest_node_id;
        let targets = destinations(sender.instances[0]);
        let mode = edge_mode(sink, targets.len(), names)?;
        for instance in &sender.instances[1..] {
            let other = stream_sink(instance)
                .map(|sink| edge_mode(sink, destinations(instance).len(), names))
                .transpose()?;
            if other.as_ref() != Some(&mode) {
                return Err(StagePlanError::SenderModesDisagree { exchange_id });
            }
            if destinations(instance) != targets {
                return Err(StagePlanError::SenderDestinationsDisagree { exchange_id });
            }
        }

        if targets.len() != receiver.instances.len() {
            return Err(StagePlanError::DestinationCountMismatch {
                exchange_id,
                destinations: targets.len(),
                receivers: receiver.instances.len(),
            });
        }
        let is_receiver = |id: &TUniqueId| {
            let mut instances = receiver.instances.iter();
            instances.any(|instance| {
                exec_params(instance).is_some_and(|exec| exec.fragment_instance_id == *id)
            })
        };
        if let Some(stray) = targets
            .iter()
            .find(|target| !is_receiver(&target.fragment_instance_id))
        {
            return Err(StagePlanError::UnknownDestination {
                exchange_id,
                fragment_instance_id: stray.fragment_instance_id.clone(),
            });
        }

        let present = sender.instances.len();
        for instance in &receiver.instances {
            let declared = exec_params(instance)
                .and_then(|exec| exec.per_exch_num_senders.get(&exchange_id))
                .copied()
                .unwrap_or(0);
            if usize::try_from(declared).ok() != Some(present) {
                return Err(StagePlanError::SenderCountMismatch {
                    exchange_id,
                    declared,
                    present,
                });
            }
        }
        Ok(Self {
            mode,
            destinations: targets,
            sender_count: present,
        })
    }
}

/// The CN's `sink_mode` rule: one destination is a gather whatever the partition type.
fn edge_mode(
    sink: &TDataStreamSink,
    destinations: usize,
    names: &Names,
) -> Result<EdgeMode, StagePlanError> {
    let partition = &sink.output_partition;
    match partition.type_ {
        _ if destinations == 1 => Ok(EdgeMode::Gather),
        TPartitionType::UNPARTITIONED => Ok(EdgeMode::Broadcast),
        TPartitionType::HASH_PARTITIONED => Ok(EdgeMode::Hash {
            keys: partition
                .partition_exprs
                .iter()
                .flatten()
                .map(|expr| names.expr(expr))
                .collect(),
        }),
        other => Err(StagePlanError::UnsupportedPartition {
            exchange_id: sink.dest_node_id,
            partition: other,
        }),
    }
}

/// Names for the slots that expressions reference, for the whole query.
struct Names {
    /// The query's descriptor table; every instance carries the same one.
    desc: Option<DescriptorTable>,
    /// The FE leaves the output slots of an aggregation unnamed. They are named here after the
    /// grouping key or measure they carry.
    aggregated: HashMap<SlotKey, String>,
}

impl Names {
    fn new(instances: &[TExecPlanFragmentParams]) -> Self {
        // The FE can send a CN an empty table marked `is_cached` after the first full one.
        let desc = instances
            .iter()
            .filter_map(|instance| instance.desc_tbl.as_ref())
            .find(|desc| !desc.tuple_descriptors.is_empty())
            .and_then(|desc| DescriptorTable::try_from(desc).ok());
        Self {
            desc,
            aggregated: HashMap::new(),
        }
    }

    /// The slot's column name, or `slot <id>` when neither the descriptor table nor an
    /// aggregation names it.
    fn slot(&self, tuple_id: i32, slot_id: i32) -> String {
        let described = self.desc.as_ref().and_then(|desc| {
            let slot = desc.slot(tuple_id, slot_id).ok()?;
            (!slot.col_name.is_empty()).then(|| slot.col_name.clone())
        });
        described
            .or_else(|| {
                let key = SlotKey::new(tuple_id, slot_id);
                self.aggregated.get(&key).cloned()
            })
            .unwrap_or_else(|| format!("slot {slot_id}"))
    }

    /// A short label for an expression: slot names and function names, `<expr>` for the rest.
    fn expr(&self, expr: &TExpr) -> String {
        self.expr_node(&mut expr.nodes.iter())
    }

    fn expr_node(&self, nodes: &mut std::slice::Iter<'_, TExprNode>) -> String {
        let Some(node) = nodes.next() else {
            return "<expr>".to_string();
        };
        let arguments: Vec<String> = (0..node.num_children)
            .map(|_| self.expr_node(nodes))
            .collect();
        match (&node.slot_ref, &node.fn_) {
            (Some(slot), _) => self.slot(slot.tuple_id, slot.slot_id),
            (None, Some(function)) if node.agg_expr.is_some() && arguments.is_empty() => {
                format!("{}(*)", function.name.function_name)
            }
            (None, Some(function)) => {
                format!("{}({})", function.name.function_name, arguments.join(", "))
            }
            (None, None) => "<expr>".to_string(),
        }
    }

    /// A measure's label. A merge measure reads the partial state of the same measure, so it
    /// prints as that partial measure does when its input slot is a named one.
    fn measure(&self, expr: &TExpr) -> String {
        if let [root, argument] = expr.nodes.as_slice()
            && root.agg_expr.as_ref().is_some_and(|agg| agg.is_merge_agg)
            && let Some(slot) = &argument.slot_ref
            && let Some(partial) = self
                .aggregated
                .get(&SlotKey::new(slot.tuple_id, slot.slot_id))
        {
            return partial.clone();
        }
        self.expr(expr)
    }

    fn keys_and_measures(&self, agg: &TAggregationNode) -> (Vec<String>, Vec<String>) {
        let keys = agg.grouping_exprs.iter().flatten();
        (
            keys.map(|key| self.expr(key)).collect(),
            agg.aggregate_functions
                .iter()
                .map(|measure| self.measure(measure))
                .collect(),
        )
    }

    /// Names the slots an aggregation emits. As in `node_translator`'s aggregation, they are
    /// the materialized slots of its output tuple (its intermediate tuple when it does not
    /// finalize): the grouping keys first, then the measures.
    fn name_aggregate_outputs(&mut self, agg: &TAggregationNode) {
        let tuple_id = if agg.need_finalize {
            agg.output_tuple_id
        } else {
            agg.intermediate_tuple_id
        };
        let Some(slots) = self
            .desc
            .as_ref()
            .and_then(|desc| desc.materialized_slot_ids(tuple_id).ok())
        else {
            return;
        };
        let (keys, measures) = self.keys_and_measures(agg);
        if slots.len() == keys.len() + measures.len() {
            let labels = keys.into_iter().chain(measures);
            self.aggregated.extend(
                slots
                    .into_iter()
                    .map(|slot_id| SlotKey::new(tuple_id, slot_id))
                    .zip(labels),
            );
        }
    }

    /// `Scan <table> [<columns>]`, the columns being the materialized slots of the scan tuple.
    fn scan(&self, table: &str, tuple_id: Option<i32>) -> String {
        let columns = self
            .desc
            .as_ref()
            .zip(tuple_id)
            .and_then(|(desc, tuple_id)| {
                let slots = desc.materialized_slot_ids(tuple_id).ok()?;
                let names = slots
                    .into_iter()
                    .map(|slot_id| self.slot(tuple_id, slot_id));
                Some(names.collect::<Vec<_>>().join(", "))
            });
        format!(
            "Scan {table} [{}]  shards=explicit_splits",
            columns.as_deref().unwrap_or("?")
        )
    }

    /// The printed line of one plan node, without indentation or edge.
    fn node(&self, node: &TPlanNode) -> String {
        if node.node_type == TPlanNodeType::EXCHANGE_NODE {
            format!("ExchangeSource x{}", node.node_id)
        } else if let Some(agg) = &node.agg_node {
            // `classify` refuses the merge-serialize step of a 3/4-phase DISTINCT plan.
            let phase = match agg_phase::classify(node.node_id, node.node_type, agg) {
                Ok(AggPhase::OneShot) => "single",
                Ok(AggPhase::Partial) => "partial",
                Ok(AggPhase::Merge) => "final",
                Err(_) => "unsupported",
            };
            let (keys, measures) = self.keys_and_measures(agg);
            format!(
                "Aggregate {phase} keys=[{}] measures=[{}]",
                keys.join(", "),
                measures.join(", ")
            )
        } else if let Some(scan) = &node.file_scan_node {
            self.scan("FILES", Some(scan.tuple_id))
        } else if let Some(scan) = &node.hdfs_scan_node {
            let tuple_id = scan.tuple_id.or(node.row_tuples.first().copied());
            let table = scan.table_name.clone().or_else(|| {
                let path = self.desc.as_ref()?.table_names_for_tuple(tuple_id?).ok()?;
                Some(path.join("."))
            });
            self.scan(table.as_deref().unwrap_or("?"), tuple_id)
        } else {
            node_type_name(node.node_type)
        }
    }
}

/// The plan's nodes as tree lines. `nodes` is a preorder list, each node followed by its
/// `num_children` subtrees.
fn body(nodes: &[TPlanNode], names: &Names) -> Vec<String> {
    // Children still to come of each ancestor of the next node.
    let mut open: Vec<i32> = Vec::new();
    let mut lines = Vec::with_capacity(nodes.len());
    for node in nodes {
        lines.push(format!(
            "{}└─ {}",
            "   ".repeat(open.len()),
            names.node(node)
        ));
        if let Some(siblings) = open.last_mut() {
            *siblings -= 1;
        }
        if node.num_children > 0 {
            open.push(node.num_children);
        }
        while open.last() == Some(&0) {
            open.pop();
        }
    }
    lines
}

fn node_type_name(node_type: TPlanNodeType) -> String {
    let name = match node_type {
        TPlanNodeType::PROJECT_NODE => "Project",
        TPlanNodeType::SELECT_NODE => "Filter",
        TPlanNodeType::SORT_NODE => "Sort",
        TPlanNodeType::HASH_JOIN_NODE => "HashJoin",
        TPlanNodeType::NESTLOOP_JOIN_NODE => "NestLoopJoin",
        TPlanNodeType::CROSS_JOIN_NODE => "CrossJoin",
        TPlanNodeType::MERGE_JOIN_NODE => "MergeJoin",
        TPlanNodeType::ANALYTIC_EVAL_NODE => "Analytic",
        TPlanNodeType::UNION_NODE => "Union",
        TPlanNodeType::INTERSECT_NODE => "Intersect",
        TPlanNodeType::EXCEPT_NODE => "Except",
        TPlanNodeType::REPEAT_NODE => "Repeat",
        TPlanNodeType::TABLE_FUNCTION_NODE => "TableFunction",
        TPlanNodeType::ASSERT_NUM_ROWS_NODE => "AssertNumRows",
        TPlanNodeType::DECODE_NODE => "Decode",
        TPlanNodeType::EMPTY_SET_NODE => "EmptySet",
        TPlanNodeType::OLAP_SCAN_NODE => "OlapScan",
        other => return format!("{other:?}"),
    };
    name.to_string()
}

/// For each `EXCHANGE_NODE` of `instance`'s plan that a join probes: its node id, and the node
/// ids of the `EXCHANGE_NODE`s the builds of the joins above it read, outermost join first. A join's
/// first child is its probe side. An exchange under a node with several children that is not a
/// join (a union) is nobody's probe input.
pub fn probe_inputs(instance: &TExecPlanFragmentParams) -> Vec<(i32, Vec<i32>)> {
    let mut probes = Vec::new();
    let nodes = plan_nodes(instance);
    if !nodes.is_empty() {
        follow_probe_side(nodes, 0, &mut probes);
    }
    probes
}

/// The index after the subtree that starts at `start` in the preorder list `nodes`.
fn subtree_end(nodes: &[TPlanNode], start: usize) -> usize {
    let mut open = 1;
    let mut at = start;
    while open > 0 && at < nodes.len() {
        open += usize::try_from(nodes[at].num_children).unwrap_or(0);
        open -= 1;
        at += 1;
    }
    at
}

/// Walks from `start` down the probe sides of its joins, and records the exchange at the end
/// with the exchanges under the build sides passed on the way. Each build side is walked the
/// same way for the joins inside it.
fn follow_probe_side(nodes: &[TPlanNode], start: usize, probes: &mut Vec<(i32, Vec<i32>)>) {
    let mut builds = Vec::new();
    let mut at = start;
    while let Some(node) = nodes.get(at) {
        let is_join = matches!(
            node.node_type,
            TPlanNodeType::HASH_JOIN_NODE
                | TPlanNodeType::NESTLOOP_JOIN_NODE
                | TPlanNodeType::CROSS_JOIN_NODE
        );
        if node.node_type == TPlanNodeType::EXCHANGE_NODE {
            if !builds.is_empty() {
                probes.push((node.node_id, builds));
            }
            return;
        }
        if is_join && node.num_children == 2 {
            let build = subtree_end(nodes, at + 1);
            let end = subtree_end(nodes, build).min(nodes.len());
            builds.extend(
                nodes[build.min(end)..end]
                    .iter()
                    .filter(|node| node.node_type == TPlanNodeType::EXCHANGE_NODE)
                    .map(|node| node.node_id),
            );
            follow_probe_side(nodes, build, probes);
            at += 1;
        } else if node.num_children == 1 {
            at += 1;
        } else {
            let mut child = at + 1;
            for _ in 0..node.num_children {
                follow_probe_side(nodes, child, probes);
                child = subtree_end(nodes, child);
            }
            return;
        }
    }
}

fn plan_nodes(instance: &TExecPlanFragmentParams) -> &[TPlanNode] {
    let plan = instance.fragment.as_ref().and_then(|f| f.plan.as_ref());
    plan.map_or(&[], |plan| plan.nodes.as_slice())
}

fn stream_sink(instance: &TExecPlanFragmentParams) -> Option<&TDataStreamSink> {
    let sink = instance.fragment.as_ref()?.output_sink.as_ref()?;
    sink.stream_sink.as_ref()
}

fn exec_params(instance: &TExecPlanFragmentParams) -> Option<&TPlanFragmentExecParams> {
    instance.params.as_ref()
}

fn destinations(instance: &TExecPlanFragmentParams) -> &[TPlanFragmentDestination] {
    let destinations = exec_params(instance).and_then(|exec| exec.destinations.as_deref());
    destinations.unwrap_or_default()
}
