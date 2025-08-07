use dd_nodes::{
    AdditionNode, DivisionNode, Edge, InputEvent, InputNode, MultiplicationNode, Node, OutputNode,
    SubtractionNode, process_node_graph,
};
use differential_dataflow::AsCollection;
use timely::dataflow::operators::*;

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
                (InputEvent::new(1, 20, 0), 0u64, 1isize), // a = 20
                (InputEvent::new(2, 15, 0), 0u64, 1isize), // b = 15
                (InputEvent::new(3, 5, 0), 0u64, 1isize),  // c = 5
                (InputEvent::new(4, 2, 0), 0u64, 1isize),  // d = 2
                (InputEvent::new(5, 3, 0), 0u64, 1isize),  // e = 3
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Create nodes
            let nodes = vec![
                Node::new(1, InputNode::new("a".to_string())),
                Node::new(2, InputNode::new("b".to_string())),
                Node::new(3, InputNode::new("c".to_string())),
                Node::new(4, InputNode::new("d".to_string())),
                Node::new(5, InputNode::new("e".to_string())),
                Node::new(6, AdditionNode::new()),       // a + b
                Node::new(7, SubtractionNode::new()),    // (a + b) - c
                Node::new(8, MultiplicationNode::new()), // d * e
                Node::new(9, DivisionNode::new(9)),      // ((a + b) - c) / (d * e)
                Node::new(10, OutputNode::new()),        // Final result
            ];

            // Create edges for: ((a + b) - c) / (d * e)
            let edges = vec![
                Edge::new(1, 6, 0),  // a -> add
                Edge::new(2, 6, 1),  // b -> add
                Edge::new(6, 7, 0),  // add -> subtract
                Edge::new(3, 7, 1),  // c -> subtract
                Edge::new(4, 8, 0),  // d -> multiply
                Edge::new(5, 8, 1),  // e -> multiply
                Edge::new(7, 9, 0),  // subtract -> divide
                Edge::new(8, 9, 1),  // multiply -> divide
                Edge::new(9, 10, 0), // divide -> output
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
