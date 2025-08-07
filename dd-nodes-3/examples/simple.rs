use dd_nodes::{
    AdditionNode, Edge, InputEvent, InputNode, MultiplicationNode, Node, OutputNode,
    process_node_graph,
};
use differential_dataflow::AsCollection;
use timely::dataflow::operators::*;

/// Main function demonstrating the node graph system
fn main() {
    // Initialize the timely dataflow computation
    timely::execute_from_args(std::env::args(), |worker| {
        let worker_index = worker.index();
        worker.dataflow::<u64, _, _>(|scope| {
            println!("Starting node graph computation in worker {}", worker_index);

            // Create static input data for demonstration
            let input_data = vec![
                (InputEvent::new(1, 10, 0), 0u64, 1isize),
                (InputEvent::new(2, 5, 0), 0u64, 1isize),
                (InputEvent::new(3, 4, 0), 0u64, 1isize),
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Define the graph topology
            // We'll create a simple computation: (input1 + input2) * input3

            // Create nodes
            let nodes = vec![
                Node::new(1, InputNode::new("input1".to_string())),
                Node::new(2, InputNode::new("input2".to_string())),
                Node::new(3, InputNode::new("input3".to_string())),
                Node::new(4, AdditionNode::new()), // Add input1 + input2
                Node::new(5, MultiplicationNode::new()), // Multiply result with input3
                Node::new(6, OutputNode::new()),   // Final output
            ];

            // Create edges defining the computation flow
            let edges = vec![
                Edge::new(1, 4, 0), // input1 -> add (first input)
                Edge::new(2, 4, 1), // input2 -> add (second input)
                Edge::new(4, 5, 0), // add result -> multiply (first input)
                Edge::new(3, 5, 1), // input3 -> multiply (second input)
                Edge::new(5, 6, 0), // multiply result -> output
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
            println!("Expected computation: (10 + 5) * 4 = 60");
        });

        println!("Computation completed!");
    })
    .expect("Timely execution failed");
}
