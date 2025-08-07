use differential_dataflow::AsCollection;
use differential_dataflow::Collection;
use differential_dataflow::operators::*;
use std::collections::HashMap;
use timely::dataflow::operators::*;

/// Unique identifier for nodes in the graph
type NodeId = u32;

/// Represents the different types of operations a node can perform
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum NodeType {
    /// Input node that provides initial values to the graph
    Input(String), // Input name for identification
    /// Output node that collects final results
    Output,
    /// Addition operation: output = input1 + input2
    Add,
    /// Subtraction operation: output = input1 - input2
    Subtract,
    /// Multiplication operation: output = input1 * input2
    Multiply,
    /// Division operation: output = input1 / input2 (with zero-division protection)
    Divide,
}

/// Represents a node in the computation graph
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Node {
    id: NodeId,
    node_type: NodeType,
}

/// Represents an edge connecting two nodes in the graph
/// The edge carries data from source node to destination node
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Edge {
    from: NodeId,
    to: NodeId,
    /// Input slot on the destination node (0 for first input, 1 for second input, etc.)
    input_slot: u8,
}

/// Represents a value flowing through the graph at a specific time
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct NodeValue {
    node_id: NodeId,
    value: i64,
    /// Timestamp when this value was computed
    timestamp: u64,
}

/// Represents an input change event in the graph
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct InputEvent {
    node_id: NodeId,
    new_value: i64,
    timestamp: u64,
}

impl Node {
    /// Creates a new node with the given ID and type
    fn new(id: NodeId, node_type: NodeType) -> Self {
        Node { id, node_type }
    }

    /// Determines if this node requires two inputs for computation
    fn requires_two_inputs(&self) -> bool {
        matches!(
            self.node_type,
            NodeType::Add | NodeType::Subtract | NodeType::Multiply | NodeType::Divide
        )
    }

    /// Performs the computation for this node given input values
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        match &self.node_type {
            NodeType::Input(_) => Some(input1), // Input nodes just pass through their value
            NodeType::Output => Some(input1),   // Output nodes just pass through their input
            NodeType::Add => input2.map(|val2| input1 + val2),
            NodeType::Subtract => input2.map(|val2| input1 - val2),
            NodeType::Multiply => input2.map(|val2| input1 * val2),
            NodeType::Divide => input2.and_then(|val2| {
                if val2 != 0 {
                    Some(input1 / val2)
                } else {
                    // Protect against division by zero
                    println!("Warning: Division by zero in node {}, returning 0", self.id);
                    Some(0)
                }
            }),
        }
    }
}

/// Main function demonstrating the node graph system
fn main() {
    // Initialize the timely dataflow computation
    timely::execute_from_args(std::env::args(), |worker| {
        let worker_index = worker.index();
        worker.dataflow::<u64, _, _>(|scope| {
            println!("Starting node graph computation in worker {}", worker_index);

            // Create static input data for demonstration
            let input_data = vec![
                (
                    InputEvent {
                        node_id: 1,
                        new_value: 10,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ),
                (
                    InputEvent {
                        node_id: 2,
                        new_value: 5,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ),
                (
                    InputEvent {
                        node_id: 3,
                        new_value: 3,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ),
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Define the graph topology
            // We'll create a simple computation: (input1 + input2) * input3

            // Create nodes
            let nodes = vec![
                Node::new(1, NodeType::Input("input1".to_string())),
                Node::new(2, NodeType::Input("input2".to_string())),
                Node::new(3, NodeType::Input("input3".to_string())),
                Node::new(4, NodeType::Add),      // Add input1 + input2
                Node::new(5, NodeType::Multiply), // Multiply result with input3
                Node::new(6, NodeType::Output),   // Final output
            ];

            // Create edges defining the computation flow
            let edges = vec![
                Edge {
                    from: 1,
                    to: 4,
                    input_slot: 0,
                }, // input1 -> add (first input)
                Edge {
                    from: 2,
                    to: 4,
                    input_slot: 1,
                }, // input2 -> add (second input)
                Edge {
                    from: 4,
                    to: 5,
                    input_slot: 0,
                }, // add result -> multiply (first input)
                Edge {
                    from: 3,
                    to: 5,
                    input_slot: 1,
                }, // input3 -> multiply (second input)
                Edge {
                    from: 5,
                    to: 6,
                    input_slot: 0,
                }, // multiply result -> output
            ];

            // Process the computation graph
            let computed_values = process_node_graph(nodes, edges, input_collection);

            // Display results
            computed_values.inspect(|(node_value, _time, _diff)| {
                println!(
                    "Computed value: Node {} = {} at time {}",
                    node_value.node_id, node_value.value, node_value.timestamp
                )
            });

            println!("Graph topology created with 6 nodes and 5 edges");
            println!("Expected computation: (10 + 5) * 3 = 45");
        });

        println!("Computation completed!");
    })
    .expect("Timely execution failed");
}

/// Performs topological sort on the node graph to determine execution order
/// Returns nodes sorted in dependency order (inputs first, outputs last)
fn topological_sort(nodes: &[Node], edges: &[Edge]) -> Vec<NodeId> {
    let mut in_degree: HashMap<NodeId, usize> = HashMap::new();
    let mut adj_list: HashMap<NodeId, Vec<NodeId>> = HashMap::new();

    // Initialize in-degree for all nodes
    for node in nodes {
        in_degree.insert(node.id, 0);
        adj_list.insert(node.id, Vec::new());
    }

    // Build adjacency list and calculate in-degrees
    for edge in edges {
        adj_list.get_mut(&edge.from).unwrap().push(edge.to);
        *in_degree.get_mut(&edge.to).unwrap() += 1;
    }

    // Kahn's algorithm for topological sorting
    let mut queue: Vec<NodeId> = in_degree
        .iter()
        .filter(|&(_, &degree)| degree == 0)
        .map(|(&node_id, _)| node_id)
        .collect();

    let mut result = Vec::new();

    while let Some(current) = queue.pop() {
        result.push(current);

        if let Some(neighbors) = adj_list.get(&current) {
            for &neighbor in neighbors {
                let degree = in_degree.get_mut(&neighbor).unwrap();
                *degree -= 1;
                if *degree == 0 {
                    queue.push(neighbor);
                }
            }
        }
    }

    result
}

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
        match node.node_type {
            NodeType::Input(_) => self.inputs.contains_key(&0),
            NodeType::Output => self.inputs.contains_key(&0),
            NodeType::Add | NodeType::Subtract | NodeType::Multiply | NodeType::Divide => {
                self.inputs.contains_key(&0) && self.inputs.contains_key(&1)
            }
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
fn process_node_graph<G>(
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
    println!("Execution order: {:?}", execution_order);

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
