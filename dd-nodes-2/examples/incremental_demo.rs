use differential_dataflow::AsCollection;
use differential_dataflow::Collection;
use differential_dataflow::operators::*;
use std::collections::HashMap;
use timely::dataflow::operators::*;

// Include all the types and implementation from main.rs
// [Same as previous example - types and implementation omitted for brevity]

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
                "Testing incremental computation with input changes in worker {}",
                worker_index
            );

            // Simulate input changes over time: x + y where x and y change
            let input_data = vec![
                // Initial values at time 0
                (
                    InputEvent {
                        node_id: 1,
                        new_value: 10,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // x = 10
                (
                    InputEvent {
                        node_id: 2,
                        new_value: 5,
                        timestamp: 0,
                    },
                    0u64,
                    1isize,
                ), // y = 5
                // x changes to 20 at time 1
                (
                    InputEvent {
                        node_id: 1,
                        new_value: 20,
                        timestamp: 1,
                    },
                    1u64,
                    1isize,
                ),
                // y changes to 15 at time 2
                (
                    InputEvent {
                        node_id: 2,
                        new_value: 15,
                        timestamp: 2,
                    },
                    2u64,
                    1isize,
                ),
                // x changes to 30 at time 3
                (
                    InputEvent {
                        node_id: 1,
                        new_value: 30,
                        timestamp: 3,
                    },
                    3u64,
                    1isize,
                ),
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Simple graph: x + y -> output
            let nodes = vec![
                Node::new(1, NodeType::Input("x".to_string())),
                Node::new(2, NodeType::Input("y".to_string())),
                Node::new(3, NodeType::Add),
                Node::new(4, NodeType::Output),
            ];

            let edges = vec![
                Edge {
                    from: 1,
                    to: 3,
                    input_slot: 0,
                }, // x -> add
                Edge {
                    from: 2,
                    to: 3,
                    input_slot: 1,
                }, // y -> add
                Edge {
                    from: 3,
                    to: 4,
                    input_slot: 0,
                }, // add -> output
            ];

            let computed_values = process_node_graph(nodes, edges, input_collection);

            computed_values.inspect(|(node_value, time, _diff)| match node_value.node_id {
                4 => println!("RESULT at time {}: {}", time, node_value.value),
                _ => println!(
                    "Intermediate: Node {} = {} at time {}",
                    node_value.node_id, node_value.value, time
                ),
            });

            println!("Incremental computation demo:");
            println!("  Time 0: x=10, y=5  -> expected result: 15");
            println!("  Time 1: x=20, y=5  -> expected result: 25");
            println!("  Time 2: x=20, y=15 -> expected result: 35");
            println!("  Time 3: x=30, y=15 -> expected result: 45");
        });

        println!("Incremental computation test completed!");
    })
    .expect("Timely execution failed");
}
