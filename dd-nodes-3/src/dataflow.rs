use crate::graph::{Edge, InputEvent, Node, NodeId, NodeValue};
use crate::topology::topological_sort;
use differential_dataflow::Collection;
use differential_dataflow::operators::*;
use std::collections::HashMap;

/// Helper struct to manage differential inputs for a node
/// This maintains incremental state and handles additions/retractions properly
#[derive(Debug, Clone)]
struct DifferentialNodeInputs {
    current_values: HashMap<u8, (i64, u64)>, // slot -> (value, timestamp)
}

impl DifferentialNodeInputs {
    fn new() -> Self {
        DifferentialNodeInputs {
            current_values: HashMap::new(),
        }
    }

    /// Apply a differential update (addition or retraction)
    fn apply_diff(&mut self, slot: u8, value: i64, timestamp: u64, diff: isize) {
        if diff > 0 {
            // Addition: add or update the input value
            self.current_values.insert(slot, (value, timestamp));
        } else {
            // Retraction: remove the input value
            self.current_values.remove(&slot);
        }
    }

    /// Check if we have all required inputs for computation
    fn is_complete(&self, node: &Node) -> bool {
        match node.input_count() {
            1 => self.current_values.contains_key(&0),
            2 => self.current_values.contains_key(&0) && self.current_values.contains_key(&1),
            _ => false, // For now, we only support 1 or 2 inputs
        }
    }

    /// Get the maximum timestamp of all current inputs
    fn max_timestamp(&self) -> u64 {
        self.current_values
            .values()
            .map(|(_, timestamp)| *timestamp)
            .max()
            .unwrap_or(0)
    }

    /// Compute result if all required inputs are available
    fn compute_if_ready(&self, node: &Node) -> Option<NodeValue> {
        if !self.is_complete(node) {
            return None;
        }

        let input1 = self.current_values.get(&0).map(|(value, _)| *value);
        let input2 = self.current_values.get(&1).map(|(value, _)| *value);

        node.compute(input1.unwrap_or(0), input2)
            .map(|result| NodeValue {
                node_id: node.id,
                value: result,
                timestamp: self.max_timestamp() + 1,
            })
    }
}

/// Processes the node graph using differential dataflow
/// This function implements topology-driven computation using the actual Node.compute() methods
/// and Edge information to route data dynamically.
pub fn process_node_graph<G>(
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    inputs: Collection<G, InputEvent, isize>,
) -> Collection<G, NodeValue, isize>
where
    G: timely::dataflow::Scope<Timestamp = u64>,
{
    // Create lookup maps for efficient access
    let node_map: HashMap<NodeId, Node> = nodes.iter().map(|n| (n.id, n.clone())).collect();

    // Build edge mapping: destination_node -> Vec<(source_node, input_slot)>
    let mut incoming_edges: HashMap<NodeId, Vec<(NodeId, u8)>> = HashMap::new();
    for edge in &edges {
        incoming_edges
            .entry(edge.to)
            .or_insert_with(Vec::new)
            .push((edge.from, edge.input_slot));
    }

    // Get topological order for processing
    let execution_order = topological_sort(&nodes, &edges);

    // Convert input events to node values
    let input_values = inputs.map(|input_event| NodeValue {
        node_id: input_event.node_id,
        value: input_event.new_value,
        timestamp: input_event.timestamp,
    });

    // Start with input values
    let mut all_computed_values = input_values.clone();

    // Create parallel differential operators for each computation node
    // This replaces sequential processing with true differential dataflow
    for &node_id in &execution_order {
        let node = &node_map[&node_id];

        // Skip input nodes as they're already in our collection
        if node.type_name() == "Input" {
            continue;
        }

        // Get the incoming edges for this node
        let incoming = incoming_edges.get(&node_id).cloned().unwrap_or_default();

        if incoming.is_empty() {
            continue; // No inputs, skip this node
        }

        // Create a differential operator for this specific node
        // This operates on the current state of all_computed_values and responds
        // incrementally to changes in its inputs
        let node_computation =
            create_differential_node_operator(node.clone(), incoming, &all_computed_values);

        // Add the computed values to our collection
        all_computed_values = all_computed_values.concat(&node_computation);
    }

    all_computed_values
}

/// Create a differential operator for a single node that responds incrementally to input changes
fn create_differential_node_operator<G>(
    node: Node,
    incoming_edges: Vec<(NodeId, u8)>,
    input_values: &Collection<G, NodeValue, isize>,
) -> Collection<G, NodeValue, isize>
where
    G: timely::dataflow::Scope<Timestamp = u64>,
{
    let incoming_clone1 = incoming_edges.clone();
    let incoming_clone2 = incoming_edges.clone();

    input_values
        .clone()
        .filter(move |nv| {
            // Only include values that are inputs to this node
            incoming_clone1
                .iter()
                .any(|(source_id, _)| *source_id == nv.node_id)
        })
        .map(move |nv| {
            // Find the input slot for this value
            let input_slot = incoming_clone2
                .iter()
                .find(|(source_id, _)| *source_id == nv.node_id)
                .map(|(_, slot)| *slot)
                .unwrap_or(0);

            (node.id, (input_slot, nv.value, nv.timestamp))
        })
        .reduce({
            let node_clone = node.clone();
            move |_dest_node, input_data, output| {
                let mut node_inputs = DifferentialNodeInputs::new();

                // Apply all differential updates (additions and retractions)
                for ((slot, value, timestamp), diff) in input_data.iter() {
                    node_inputs.apply_diff(*slot, *value, *timestamp, *diff);
                }

                // Only compute if we have all required inputs
                if let Some(result) = node_inputs.compute_if_ready(&node_clone) {
                    output.push((result, 1));
                }
            }
        })
        .map(|(_, node_value)| node_value)
}
