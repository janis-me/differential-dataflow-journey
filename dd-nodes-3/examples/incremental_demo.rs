use dd_nodes::{AdditionNode, Edge, InputEvent, InputNode, Node, OutputNode, process_node_graph};
use differential_dataflow::AsCollection;
use timely::dataflow::operators::*;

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
                (InputEvent::new(1, 10, 0), 0u64, 1isize), // x = 10
                (InputEvent::new(2, 5, 0), 0u64, 1isize),  // y = 5
                // x changes to 20 at time 1
                (InputEvent::new(1, 20, 1), 1u64, 1isize),
                // y changes to 15 at time 2
                (InputEvent::new(2, 15, 2), 2u64, 1isize),
                // x changes to 30 at time 3
                (InputEvent::new(1, 30, 3), 3u64, 1isize),
            ];

            let input_collection = input_data.into_iter().to_stream(scope).as_collection();

            // Simple graph: x + y -> output
            let nodes = vec![
                Node::new(1, InputNode::new("x".to_string())),
                Node::new(2, InputNode::new("y".to_string())),
                Node::new(3, AdditionNode::new()),
                Node::new(4, OutputNode::new()),
            ];

            let edges = vec![
                Edge::new(1, 3, 0), // x -> add
                Edge::new(2, 3, 1), // y -> add
                Edge::new(3, 4, 0), // add -> output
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
