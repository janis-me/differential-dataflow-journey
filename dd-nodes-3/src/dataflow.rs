use crate::graph::{Edge, InputEvent, Node, NodeId, NodeType, NodeValue};
use crate::topology::topological_sort;
use differential_dataflow::Collection;
use differential_dataflow::operators::*;
use std::collections::HashMap;

/// Helper struct to organize inputs for a node by input slot
#[derive(Debug)]
struct NodeInputs {
    inputs: HashMap<u8, i64>, // input_slot -> value
    timestamp: u64,
}

impl NodeInputs {
    fn new() -> Self {
        NodeInputs {
            inputs: HashMap::new(),
            timestamp: 0,
        }
    }

    fn add_input(&mut self, slot: u8, value: i64, timestamp: u64) {
        self.inputs.insert(slot, value);
        self.timestamp = self.timestamp.max(timestamp);
    }

    fn is_ready_for_computation(&self, node: &Node) -> bool {
        match &node.node_type {
            NodeType::Input(_) => self.inputs.contains_key(&0),
            NodeType::Output(_) => self.inputs.contains_key(&0),
            NodeType::Add(_)
            | NodeType::Subtract(_)
            | NodeType::Multiply(_)
            | NodeType::Divide(_) => self.inputs.contains_key(&0) && self.inputs.contains_key(&1),
        }
    }

    fn get_computation_inputs(&self) -> (Option<i64>, Option<i64>) {
        let input1 = self.inputs.get(&0).copied();
        let input2 = self.inputs.get(&1).copied();
        (input1, input2)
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

    // Process non-input nodes in topological order
    for &node_id in &execution_order {
        let node = &node_map[&node_id];

        // Skip input nodes as they're already in our collection
        if matches!(node.node_type, NodeType::Input(_)) {
            continue;
        }

        // Get the incoming edges for this node
        let incoming = incoming_edges.get(&node_id).cloned().unwrap_or_default();

        if incoming.is_empty() {
            continue; // No inputs, skip this node
        }

        // Create a new computation for this specific node
        let incoming_clone1 = incoming.clone();
        let incoming_clone2 = incoming.clone();

        let node_computation = all_computed_values
            .clone()
            .filter(move |nv| {
                // Only include values that are inputs to the current node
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

                (node_id, (input_slot, nv.value, nv.timestamp))
            })
            .reduce({
                let node_clone = node.clone();
                move |_dest_node, input_data, output| {
                    let mut node_inputs = NodeInputs::new();

                    // Collect all inputs for this node
                    for ((slot, value, timestamp), _diff) in input_data.iter() {
                        node_inputs.add_input(*slot, *value, *timestamp);
                    }

                    // Check if we have all required inputs
                    if node_inputs.is_ready_for_computation(&node_clone) {
                        let (input1, input2) = node_inputs.get_computation_inputs();

                        // Use the node's compute method
                        if let Some(result) = node_clone.compute(input1.unwrap_or(0), input2) {
                            output.push((
                                NodeValue {
                                    node_id: node_clone.id,
                                    value: result,
                                    timestamp: node_inputs.timestamp + 1,
                                },
                                1,
                            ));
                        }
                    }
                }
            })
            .map(|(_, node_value)| node_value);

        // Add the computed values to our collection
        all_computed_values = all_computed_values.concat(&node_computation);
    }

    all_computed_values
}
