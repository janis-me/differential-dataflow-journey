use differential_dataflow::AsCollection;
use differential_dataflow::Collection;
use differential_dataflow::operators::*;
use std::collections::HashMap;
use timely::dataflow::operators::*;

// Copy the types and implementation from main.rs for this example
// In a real project, these would be in a separate module

/// Unique identifier for nodes in the graph
type NodeId = u32;

/// Represents the different types of operations a node can perform
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum NodeType {
    Input(String),
    Output,
    Add,
    Subtract,
    Multiply,
    Divide,
}

/// Represents a node in the computation graph
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Node {
    id: NodeId,
    node_type: NodeType,
}

/// Represents an edge connecting two nodes in the graph
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Edge {
    from: NodeId,
    to: NodeId,
    input_slot: u8,
}

/// Represents a value flowing through the graph at a specific time
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct NodeValue {
    node_id: NodeId,
    value: i64,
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
    fn new(id: NodeId, node_type: NodeType) -> Self {
        Node { id, node_type }
    }

    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        match &self.node_type {
            NodeType::Input(_) => Some(input1),
            NodeType::Output => Some(input1),
            NodeType::Add => input2.map(|val2| input1 + val2),
            NodeType::Subtract => input2.map(|val2| input1 - val2),
            NodeType::Multiply => input2.map(|val2| input1 * val2),
            NodeType::Divide => input2.and_then(|val2| {
                if val2 != 0 {
                    Some(input1 / val2)
                } else {
                    println!("Warning: Division by zero in node {}, returning 0", self.id);
                    Some(0)
                }
            }),
        }
    }
}

// Include the helper functions from main.rs
fn topological_sort(nodes: &[Node], edges: &[Edge]) -> Vec<NodeId> {
    let mut in_degree: HashMap<NodeId, usize> = HashMap::new();
    let mut adj_list: HashMap<NodeId, Vec<NodeId>> = HashMap::new();

    for node in nodes {
        in_degree.insert(node.id, 0);
        adj_list.insert(node.id, Vec::new());
    }

    for edge in edges {
        adj_list.get_mut(&edge.from).unwrap().push(edge.to);
        *in_degree.get_mut(&edge.to).unwrap() += 1;
    }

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

#[derive(Debug)]
struct NodeInputs {
    inputs: HashMap<u8, i64>,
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

fn process_node_graph<G>(
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    inputs: Collection<G, InputEvent, isize>,
) -> Collection<G, NodeValue, isize>
where
    G: timely::dataflow::Scope<Timestamp = u64>,
{
    let node_map: HashMap<NodeId, Node> = nodes.iter().map(|n| (n.id, n.clone())).collect();

    let mut incoming_edges: HashMap<NodeId, Vec<(NodeId, u8)>> = HashMap::new();
    for edge in &edges {
        incoming_edges
            .entry(edge.to)
            .or_insert_with(Vec::new)
            .push((edge.from, edge.input_slot));
    }

    let execution_order = topological_sort(&nodes, &edges);

    let input_values = inputs.map(|input_event| NodeValue {
        node_id: input_event.node_id,
        value: input_event.new_value,
        timestamp: input_event.timestamp,
    });

    let mut all_computed_values = input_values.clone();

    for &node_id in &execution_order {
        let node = &node_map[&node_id];

        if matches!(node.node_type, NodeType::Input(_)) {
            continue;
        }

        let incoming = incoming_edges.get(&node_id).cloned().unwrap_or_default();

        if incoming.is_empty() {
            continue;
        }

        let incoming_clone1 = incoming.clone();
        let incoming_clone2 = incoming.clone();

        let node_computation = all_computed_values
            .clone()
            .filter(move |nv| {
                incoming_clone1
                    .iter()
                    .any(|(source_id, _)| *source_id == nv.node_id)
            })
            .map(move |nv| {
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

                    for ((slot, value, timestamp), _diff) in input_data.iter() {
                        node_inputs.add_input(*slot, *value, *timestamp);
                    }

                    if node_inputs.is_ready_for_computation(&node_clone) {
                        let (input1, input2) = node_inputs.get_computation_inputs();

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

        all_computed_values = all_computed_values.concat(&node_computation);
    }

    all_computed_values
}

fn main() {
    timely::execute_from_args(std::env::args(), |worker| {
        let worker_index = worker.index();
        worker.dataflow::<u64, _, _>(|scope| {
            println!(
                "Starting complex node graph computation in worker {}",
                worker_index
            );

            // Create a more complex graph: ((a + b) - c) / (d * e)
            let input_data = vec![
                (
                    InputEvent {
                        node_id: 1,
                        new_value: 20,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // a = 20
                (
                    InputEvent {
                        node_id: 2,
                        new_value: 15,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // b = 15
                (
                    InputEvent {
                        node_id: 3,
                        new_value: 5,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // c = 5
                (
                    InputEvent {
                        node_id: 4,
                        new_value: 2,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // d = 2
                (
                    InputEvent {
                        node_id: 5,
                        new_value: 3,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // e = 3
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Create nodes
            let nodes = vec![
                Node::new(1, NodeType::Input("a".to_string())),
                Node::new(2, NodeType::Input("b".to_string())),
                Node::new(3, NodeType::Input("c".to_string())),
                Node::new(4, NodeType::Input("d".to_string())),
                Node::new(5, NodeType::Input("e".to_string())),
                Node::new(6, NodeType::Add),      // a + b
                Node::new(7, NodeType::Subtract), // (a + b) - c
                Node::new(8, NodeType::Multiply), // d * e
                Node::new(9, NodeType::Divide),   // ((a + b) - c) / (d * e)
                Node::new(10, NodeType::Output),  // Final result
            ];

            // Create edges for: ((a + b) - c) / (d * e)
            let edges = vec![
                Edge {
                    from: 1,
                    to: 6,
                    input_slot: 0,
                }, // a -> add
                Edge {
                    from: 2,
                    to: 6,
                    input_slot: 1,
                }, // b -> add
                Edge {
                    from: 6,
                    to: 7,
                    input_slot: 0,
                }, // add -> subtract
                Edge {
                    from: 3,
                    to: 7,
                    input_slot: 1,
                }, // c -> subtract
                Edge {
                    from: 4,
                    to: 8,
                    input_slot: 0,
                }, // d -> multiply
                Edge {
                    from: 5,
                    to: 8,
                    input_slot: 1,
                }, // e -> multiply
                Edge {
                    from: 7,
                    to: 9,
                    input_slot: 0,
                }, // subtract -> divide
                Edge {
                    from: 8,
                    to: 9,
                    input_slot: 1,
                }, // multiply -> divide
                Edge {
                    from: 9,
                    to: 10,
                    input_slot: 0,
                }, // divide -> output
            ];

            let computed_values = process_node_graph(nodes, edges, input_collection);

            computed_values.inspect(|(node_value, _time, _diff)| {
                println!(
                    "Node {} = {} at time {}",
                    node_value.node_id, node_value.value, node_value.timestamp
                )
            });

            println!("Complex graph topology created");
            println!("Expected computation: ((20 + 15) - 5) / (2 * 3) = 30 / 6 = 5");
        });

        println!("Complex computation completed!");
    })
    .expect("Timely execution failed");
}
