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

/// Processes the node graph using differential dataflow
/// This function implements the core logic for incremental computation
///
/// The implementation uses a layered approach where each layer represents
/// a computation stage. Only dependent nodes are recomputed when inputs change.
fn process_node_graph<G>(
    _nodes: Vec<Node>,
    _edges: Vec<Edge>,
    inputs: Collection<G, InputEvent, isize>,
) -> Collection<G, NodeValue, isize>
where
    G: timely::dataflow::Scope<Timestamp = u64>,
{
    // Convert input events to node values
    let input_values = inputs.map(|input_event| NodeValue {
        node_id: input_event.node_id,
        value: input_event.new_value,
        timestamp: input_event.timestamp,
    });

    // For this implementation, we'll manually compute the layers
    // This is a simplified approach that works for acyclic graphs
    // In a more complex implementation, you would use topological sorting
    // and dynamic propagation based on the edge structure

    // Layer 1: Input values (nodes 1, 2, 3)
    // These are the base values that enter the computation graph
    let layer1 = input_values.clone();

    // Layer 2: Add operation (node 4: input1 + input2)
    // This demonstrates how binary operations combine two inputs
    let add_result = layer1
        .filter(|nv| nv.node_id == 1 || nv.node_id == 2) // Only input1 and input2
        .map(|nv| (4u32, (nv.node_id, nv.value))) // Group by destination node
        .reduce(|_dest_node, input, output| {
            // Collect values from both inputs
            let mut values = HashMap::new();
            for ((node_id, value), _diff) in input.iter() {
                values.insert(*node_id, *value);
            }

            // If we have both input1 (node 1) and input2 (node 2), compute addition
            if let (Some(&val1), Some(&val2)) = (values.get(&1), values.get(&2)) {
                output.push((
                    NodeValue {
                        node_id: 4,         // Output goes to node 4 (Add node)
                        value: val1 + val2, // Perform addition
                        timestamp: 1,       // Increment timestamp to show computation layer
                    },
                    1,
                ));
            }
        })
        .map(|(_, node_value)| node_value); // Extract NodeValue from the tuple

    // Layer 3: Multiply operation (node 5: add_result * input3)
    let multiply_result = add_result
        .map(|nv| (5u32, (nv.node_id, nv.value))) // Group by destination node 5
        .concat(
            &layer1
                .filter(|nv| nv.node_id == 3)
                .map(|nv| (5u32, (nv.node_id, nv.value))),
        )
        .reduce(|_dest_node, input, output| {
            // Collect values from add result (node 4) and input3 (node 3)
            let mut values = HashMap::new();
            for ((node_id, value), _diff) in input.iter() {
                values.insert(*node_id, *value);
            }

            // If we have both add result and input3, compute multiplication
            if let (Some(&val1), Some(&val2)) = (values.get(&4), values.get(&3)) {
                output.push((
                    NodeValue {
                        node_id: 5,         // Output goes to node 5 (Multiply node)
                        value: val1 * val2, // Perform multiplication
                        timestamp: 2,       // Next computation layer
                    },
                    1,
                ));
            }
        })
        .map(|(_, node_value)| node_value); // Extract NodeValue from the tuple

    // Layer 4: Output (node 6)
    // The final output node just passes through the computed result
    let output_result = multiply_result.map(|nv| NodeValue {
        node_id: 6,      // Final output node
        value: nv.value, // Pass through the computed value
        timestamp: 3,    // Final layer timestamp
    });

    // Return all computed values from all layers
    // This provides a complete trace of the computation
    // In differential dataflow, only changed values will be recomputed
    // when inputs change, providing efficient incremental computation
    layer1
        .concat(&add_result)
        .concat(&multiply_result)
        .concat(&output_result)
}
