use dd_nodes::{
    AdditionNode, Edge, InputEvent, InputNode, Node, OutputNode, PowerNode, process_node_graph,
};
use differential_dataflow::AsCollection;
use timely::dataflow::operators::*;

/// Demonstration of the new generic node API with a custom PowerNode
/// This example computes: (base + increment) ^ exponent
/// With inputs: base=2, increment=1, exponent=3
/// Expected result: (2 + 1) ^ 3 = 3 ^ 3 = 27
fn main() {
    timely::execute_from_args(std::env::args(), |worker| {
        let worker_index = worker.index();
        worker.dataflow::<u64, _, _>(|scope| {
            println!(
                "Starting advanced computation demo in worker {}",
                worker_index
            );

            // Input data: base=2, increment=1, exponent=3
            let input_data = vec![
                (InputEvent::new(1, 2, 0), 0u64, 1isize), // base
                (InputEvent::new(2, 1, 0), 0u64, 1isize), // increment
                (InputEvent::new(3, 3, 0), 0u64, 1isize), // exponent
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Create nodes using the new generic API
            let nodes = vec![
                Node::new(1, InputNode::new("base".to_string())),
                Node::new(2, InputNode::new("increment".to_string())),
                Node::new(3, InputNode::new("exponent".to_string())),
                Node::new(4, AdditionNode::new()), // base + increment
                Node::new(5, PowerNode::new()),    // (base + increment) ^ exponent
                Node::new(6, OutputNode::new()),   // Final result
            ];

            // Create edges defining the computation flow
            let edges = vec![
                Edge::new(1, 4, 0), // base -> add (first input)
                Edge::new(2, 4, 1), // increment -> add (second input)
                Edge::new(4, 5, 0), // add result -> power (base)
                Edge::new(3, 5, 1), // exponent -> power (exponent)
                Edge::new(5, 6, 0), // power result -> output
            ];

            println!(
                "Graph topology created with {} nodes and {} edges",
                nodes.len(),
                edges.len()
            );
            println!("Expected computation: (2 + 1) ^ 3 = 27");

            // Process the graph
            let computed_values = process_node_graph(nodes, edges, input_collection);

            computed_values.inspect(move |(node_value, _time, _diff)| {
                println!(
                    "Computed value: Node {} = {} at time {}",
                    node_value.node_id, node_value.value, node_value.timestamp
                );

                if node_value.node_id == 6 {
                    println!("Final result: {}", node_value.value);
                    if node_value.value == 27 {
                        println!("✓ Computation successful!");
                    } else {
                        println!("✗ Unexpected result!");
                    }
                }
            });

            println!("Computation completed!");
        });
    })
    .expect("Computation failed");
}
