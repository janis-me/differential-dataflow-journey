#[cfg(test)]
mod tests {
    use crate::{
        AdditionNode, DivisionNode, Edge, InputEvent, InputNode, MultiplicationNode, Node,
        NodeValue, OutputNode, PowerNode, SubtractionNode, process_node_graph,
    };
    use differential_dataflow::AsCollection;
    use timely::dataflow::operators::ToStream;

    #[test]
    fn test_node_creation() {
        let node = Node::new(1, AdditionNode::new());
        assert_eq!(node.id, 1);
    }

    #[test]
    fn test_node_compute() {
        let add_node = Node::new(1, AdditionNode::new());
        assert_eq!(add_node.compute(5, Some(3)), Some(8));
        assert_eq!(add_node.compute(5, None), None);

        let subtract_node = Node::new(2, SubtractionNode::new());
        assert_eq!(subtract_node.compute(10, Some(3)), Some(7));

        let multiply_node = Node::new(3, MultiplicationNode::new());
        assert_eq!(multiply_node.compute(4, Some(5)), Some(20));

        let divide_node = Node::new(4, DivisionNode::new(4));
        assert_eq!(divide_node.compute(20, Some(4)), Some(5));
        assert_eq!(divide_node.compute(20, Some(0)), Some(0)); // Division by zero protection

        let input_node = Node::new(5, InputNode::new("test".to_string()));
        assert_eq!(input_node.compute(42, None), Some(42));

        let output_node = Node::new(6, OutputNode::new());
        assert_eq!(output_node.compute(99, None), Some(99));
    }

    #[test]
    fn test_edge_creation() {
        let edge = Edge::new(1, 2, 0);
        assert_eq!(edge.from, 1);
        assert_eq!(edge.to, 2);
        assert_eq!(edge.input_slot, 0);
    }

    #[test]
    fn test_input_event_creation() {
        let event = InputEvent::new(1, 42, 100);
        assert_eq!(event.node_id, 1);
        assert_eq!(event.new_value, 42);
        assert_eq!(event.timestamp, 100);
    }

    #[test]
    fn test_node_value_creation() {
        let value = NodeValue::new(3, 99, 200);
        assert_eq!(value.node_id, 3);
        assert_eq!(value.value, 99);
        assert_eq!(value.timestamp, 200);
    }

    /// Test a simple computation: 10 + 5 = 15
    #[test]
    fn test_simple_computation() {
        use std::sync::{Arc, Mutex};
        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        (InputEvent::new(1, 10, 0), 0u64, 1isize),
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        Node::new(1, InputNode::new("a".to_string())),
                        Node::new(2, InputNode::new("b".to_string())),
                        Node::new(3, AdditionNode::new()),
                        Node::new(4, OutputNode::new()),
                    ];

                    let edges = vec![Edge::new(1, 3, 0), Edge::new(2, 3, 1), Edge::new(3, 4, 0)];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, _time, _diff)| {
                        results_clone
                            .lock()
                            .unwrap()
                            .push((node_value.node_id, node_value.value));
                    });
                });
            });
        }

        let mut results = results.lock().unwrap();
        results.sort();

        // Should have: input1=10, input2=5, add=15, output=15
        assert!(results.contains(&(1, 10))); // input a
        assert!(results.contains(&(2, 5))); // input b  
        assert!(results.contains(&(3, 15))); // add result
        assert!(results.contains(&(4, 15))); // output result
    }

    /// Test a complex computation: (10 + 5) * 3 = 45
    #[test]
    fn test_complex_computation() {
        use std::sync::{Arc, Mutex};
        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        (InputEvent::new(1, 10, 0), 0u64, 1isize),
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),
                        (InputEvent::new(3, 3, 0), 0u64, 1isize),
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        Node::new(1, InputNode::new("a".to_string())),
                        Node::new(2, InputNode::new("b".to_string())),
                        Node::new(3, InputNode::new("c".to_string())),
                        Node::new(4, AdditionNode::new()),
                        Node::new(5, MultiplicationNode::new()),
                        Node::new(6, OutputNode::new()),
                    ];

                    let edges = vec![
                        Edge::new(1, 4, 0), // a -> add
                        Edge::new(2, 4, 1), // b -> add
                        Edge::new(4, 5, 0), // add -> multiply
                        Edge::new(3, 5, 1), // c -> multiply
                        Edge::new(5, 6, 0), // multiply -> output
                    ];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, _time, _diff)| {
                        results_clone
                            .lock()
                            .unwrap()
                            .push((node_value.node_id, node_value.value));
                    });
                });
            });
        }

        let mut results = results.lock().unwrap();
        results.sort();

        // Should have: input1=10, input2=5, input3=3, add=15, multiply=45, output=45
        assert!(results.contains(&(1, 10))); // input a
        assert!(results.contains(&(2, 5))); // input b
        assert!(results.contains(&(3, 3))); // input c
        assert!(results.contains(&(4, 15))); // add result (10 + 5)
        assert!(results.contains(&(5, 45))); // multiply result (15 * 3)
        assert!(results.contains(&(6, 45))); // output result
    }

    /// Test all arithmetic operations: ((a + b) - c) / (d * e)
    #[test]
    fn test_all_operations() {
        use std::sync::{Arc, Mutex};
        let final_result = Arc::new(Mutex::new(None));

        {
            let final_result_clone = final_result.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        (InputEvent::new(1, 20, 0), 0u64, 1isize), // a = 20
                        (InputEvent::new(2, 15, 0), 0u64, 1isize), // b = 15
                        (InputEvent::new(3, 5, 0), 0u64, 1isize),  // c = 5
                        (InputEvent::new(4, 2, 0), 0u64, 1isize),  // d = 2
                        (InputEvent::new(5, 3, 0), 0u64, 1isize),  // e = 3
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        Node::new(1, InputNode::new("a".to_string())),
                        Node::new(2, InputNode::new("b".to_string())),
                        Node::new(3, InputNode::new("c".to_string())),
                        Node::new(4, InputNode::new("d".to_string())),
                        Node::new(5, InputNode::new("e".to_string())),
                        Node::new(6, AdditionNode::new()), // a + b
                        Node::new(7, SubtractionNode::new()), // (a + b) - c
                        Node::new(8, MultiplicationNode::new()), // d * e
                        Node::new(9, DivisionNode::new(9)), // ((a + b) - c) / (d * e)
                        Node::new(10, OutputNode::new()),  // Final result
                    ];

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

                    computed_values.inspect(move |(node_value, _time, _diff)| {
                        if node_value.node_id == 10 {
                            // Final output
                            *final_result_clone.lock().unwrap() = Some(node_value.value);
                        }
                    });
                });
            });
        }

        // Expected: ((20 + 15) - 5) / (2 * 3) = 30 / 6 = 5
        assert_eq!(*final_result.lock().unwrap(), Some(5));
    }

    #[test]
    fn test_division_by_zero() {
        use std::sync::{Arc, Mutex};
        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        (InputEvent::new(1, 10, 0), 0u64, 1isize),
                        (InputEvent::new(2, 0, 0), 0u64, 1isize), // Zero divisor
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        Node::new(1, InputNode::new("dividend".to_string())),
                        Node::new(2, InputNode::new("divisor".to_string())),
                        Node::new(3, DivisionNode::new(3)),
                        Node::new(4, OutputNode::new()),
                    ];

                    let edges = vec![Edge::new(1, 3, 0), Edge::new(2, 3, 1), Edge::new(3, 4, 0)];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, _time, _diff)| {
                        if node_value.node_id == 4 {
                            // Output
                            results_clone.lock().unwrap().push(node_value.value);
                        }
                    });
                });
            });
        }

        let results = results.lock().unwrap();
        // Should return 0 for division by zero (with warning)
        assert_eq!(results.get(0), Some(&0));
    }

    #[test]
    fn test_power_node() {
        let power_node = Node::new(1, PowerNode::new());
        assert_eq!(power_node.compute(2, Some(3)), Some(8)); // 2^3 = 8
        assert_eq!(power_node.compute(5, Some(2)), Some(25)); // 5^2 = 25
        assert_eq!(power_node.compute(10, Some(0)), Some(1)); // 10^0 = 1
        assert_eq!(power_node.compute(2, Some(-1)), None); // Negative exponent not supported
        assert_eq!(power_node.compute(2, None), None); // Missing second input
    }

    #[test]
    fn test_builder_integration() {
        use crate::GraphBuilder;
        use std::sync::{Arc, Mutex};
        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    // Use the builder to create the graph
                    let mut builder = GraphBuilder::new();
                    let input1 = builder.add_input("a");
                    let input2 = builder.add_input("b");
                    let power = builder.add_power(); // Test the new PowerNode
                    let output = builder.add_output();

                    builder
                        .add_edge(input1, power, 0) // base
                        .add_edge(input2, power, 1) // exponent
                        .add_edge(power, output, 0);

                    let input_data = vec![
                        (InputEvent::new(input1, 7, 0), 0u64, 1isize), // input1 gets ID 0
                        (InputEvent::new(input2, 3, 0), 0u64, 1isize), // input2 gets ID 1
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let (nodes, edges) = builder.build();
                    let computed_values =
                        process_node_graph(nodes.into_values().collect(), edges, input_collection);

                    computed_values.inspect(move |(node_value, _time, _diff)| {
                        if node_value.node_id == output {
                            results_clone.lock().unwrap().push(node_value.value);
                        }
                    });
                });
            });
        }

        let results = results.lock().unwrap();
        // Expected: 7^3 = 343
        assert_eq!(results.get(0), Some(&343));
    }

    /// Test incremental computation with time-varying inputs
    /// This test verifies that the differential dataflow correctly handles
    /// input changes over multiple time steps and only recomputes affected values
    #[test]
    fn test_incremental_computation() {
        use std::sync::{Arc, Mutex};

        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    // Create input events across multiple time steps
                    let input_data = vec![
                        // Time 0: initial values
                        (InputEvent::new(1, 10, 0), 0u64, 1isize),
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),
                        // Time 1: change first input
                        (InputEvent::new(1, 10, 0), 1u64, -1isize), // Remove old value
                        (InputEvent::new(1, 20, 1), 1u64, 1isize),  // Add new value
                        // Time 2: change second input
                        (InputEvent::new(2, 5, 0), 2u64, -1isize), // Remove old value
                        (InputEvent::new(2, 15, 2), 2u64, 1isize), // Add new value
                        // Time 3: change both inputs
                        (InputEvent::new(1, 20, 1), 3u64, -1isize), // Remove old value
                        (InputEvent::new(1, 30, 3), 3u64, 1isize),  // Add new value
                        (InputEvent::new(2, 15, 2), 3u64, -1isize), // Remove old value
                        (InputEvent::new(2, 10, 3), 3u64, 1isize),  // Add new value
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    // Create graph: input1 + input2 -> multiply by 2 -> output
                    let nodes = vec![
                        Node::new(1, InputNode::new("x".to_string())),
                        Node::new(2, InputNode::new("y".to_string())),
                        Node::new(3, AdditionNode::new()), // x + y
                        Node::new(4, InputNode::new("multiplier".to_string())),
                        Node::new(5, MultiplicationNode::new()), // (x + y) * 2
                        Node::new(6, OutputNode::new()),
                    ];

                    let edges = vec![
                        Edge::new(1, 3, 0), // x -> add
                        Edge::new(2, 3, 1), // y -> add
                        Edge::new(3, 5, 0), // add -> multiply
                        Edge::new(4, 5, 1), // multiplier -> multiply
                        Edge::new(5, 6, 0), // multiply -> output
                    ];

                    // Add constant multiplier value
                    let multiplier_data = vec![(InputEvent::new(4, 2, 0), 0u64, 1isize)];
                    let multiplier_collection =
                        multiplier_data.into_iter().to_stream(scope).as_collection();

                    // Combine input collections
                    let combined_input = input_collection.concat(&multiplier_collection);

                    let computed_values = process_node_graph(nodes, edges, combined_input);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        results_clone.lock().unwrap().push((
                            node_value.node_id,
                            node_value.value,
                            *time,
                            *diff,
                        ));
                    });
                });
            });
        }

        let mut results = results.lock().unwrap();
        results.sort_by(|a, b| a.2.cmp(&b.2).then(a.0.cmp(&b.0))); // Sort by time, then node_id

        // Expected results:
        // Time 0: x=10, y=5, add=15, multiply=30, output=30
        // Time 1: x=20, y=5, add=25, multiply=50, output=50
        // Time 2: x=20, y=15, add=35, multiply=70, output=70
        // Time 3: x=30, y=10, add=40, multiply=80, output=80

        // Verify time 0 results
        let time_0_output: Vec<_> = results
            .iter()
            .filter(|(_, _, time, diff)| *time == 0 && *diff == 1)
            .collect();

        assert!(
            time_0_output
                .iter()
                .any(|(node_id, value, _, _)| *node_id == 6 && *value == 30)
        );

        // Verify time 1 results (only changed nodes should have updates)
        let time_1_output: Vec<_> = results
            .iter()
            .filter(|(_, _, time, diff)| *time == 1 && *diff == 1)
            .collect();

        assert!(
            time_1_output
                .iter()
                .any(|(node_id, value, _, _)| *node_id == 6 && *value == 50)
        );

        // Verify time 2 results
        let time_2_output: Vec<_> = results
            .iter()
            .filter(|(_, _, time, diff)| *time == 2 && *diff == 1)
            .collect();

        assert!(
            time_2_output
                .iter()
                .any(|(node_id, value, _, _)| *node_id == 6 && *value == 70)
        );

        // Verify time 3 results
        let time_3_output: Vec<_> = results
            .iter()
            .filter(|(_, _, time, diff)| *time == 3 && *diff == 1)
            .collect();

        assert!(
            time_3_output
                .iter()
                .any(|(node_id, value, _, _)| *node_id == 6 && *value == 80)
        );
    }

    /// Test that incremental computation handles retraction correctly
    /// This ensures that when values are removed/changed, the old computations are properly retracted
    #[test]
    fn test_incremental_retraction() {
        use std::sync::{Arc, Mutex};

        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        // Time 0: Add initial value
                        (InputEvent::new(1, 100, 0), 0u64, 1isize),
                        // Time 1: Change value (retract old, add new)
                        (InputEvent::new(1, 100, 0), 1u64, -1isize), // Retract old
                        (InputEvent::new(1, 200, 1), 1u64, 1isize),  // Add new
                        // Time 2: Remove value entirely
                        (InputEvent::new(1, 200, 1), 2u64, -1isize), // Retract
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        Node::new(1, InputNode::new("input".to_string())),
                        Node::new(2, OutputNode::new()),
                    ];

                    let edges = vec![
                        Edge::new(1, 2, 0), // input -> output
                    ];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        results_clone.lock().unwrap().push((
                            node_value.node_id,
                            node_value.value,
                            *time,
                            *diff,
                        ));
                    });
                });
            });
        }

        let mut results = results.lock().unwrap();
        results.sort_by(|a, b| a.2.cmp(&b.2).then(a.0.cmp(&b.0)));

        // Should have:
        // Time 0: output=100 (diff=+1)
        // Time 1: output=100 (diff=-1), output=200 (diff=+1)
        // Time 2: output=200 (diff=-1)

        // Check time 0: addition
        assert!(
            results
                .iter()
                .any(|(node_id, value, time, diff)| *node_id == 2
                    && *value == 100
                    && *time == 0
                    && *diff == 1)
        );

        // Check time 1: retraction of 100, addition of 200
        assert!(
            results
                .iter()
                .any(|(node_id, value, time, diff)| *node_id == 2
                    && *value == 100
                    && *time == 1
                    && *diff == -1)
        );
        assert!(
            results
                .iter()
                .any(|(node_id, value, time, diff)| *node_id == 2
                    && *value == 200
                    && *time == 1
                    && *diff == 1)
        );

        // Check time 2: retraction of 200
        assert!(
            results
                .iter()
                .any(|(node_id, value, time, diff)| *node_id == 2
                    && *value == 200
                    && *time == 2
                    && *diff == -1)
        );
    }

    /// Test incremental computation with complex graph topology
    /// Verifies that changes propagate correctly through multi-level computations
    #[test]
    fn test_incremental_complex_topology() {
        use std::sync::{Arc, Mutex};

        let results = Arc::new(Mutex::new(Vec::new()));

        {
            let results_clone = results.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        // Time 0: Initial values - a=10, b=5, c=2
                        (InputEvent::new(1, 10, 0), 0u64, 1isize), // a
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),  // b
                        (InputEvent::new(3, 2, 0), 0u64, 1isize),  // c
                        // Time 1: Change only 'a' to 20
                        (InputEvent::new(1, 10, 0), 1u64, -1isize), // Remove old a
                        (InputEvent::new(1, 20, 1), 1u64, 1isize),  // Add new a
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    // Graph: (a + b) * c = output
                    // This tests that changing 'a' propagates through add then multiply
                    let nodes = vec![
                        Node::new(1, InputNode::new("a".to_string())),
                        Node::new(2, InputNode::new("b".to_string())),
                        Node::new(3, InputNode::new("c".to_string())),
                        Node::new(4, AdditionNode::new()), // a + b
                        Node::new(5, MultiplicationNode::new()), // (a + b) * c
                        Node::new(6, OutputNode::new()),
                    ];

                    let edges = vec![
                        Edge::new(1, 4, 0), // a -> add
                        Edge::new(2, 4, 1), // b -> add
                        Edge::new(4, 5, 0), // add -> multiply
                        Edge::new(3, 5, 1), // c -> multiply
                        Edge::new(5, 6, 0), // multiply -> output
                    ];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        if node_value.node_id == 6 {
                            // Only track final output
                            results_clone
                                .lock()
                                .unwrap()
                                .push((node_value.value, *time, *diff));
                        }
                    });
                });
            });
        }

        let mut results = results.lock().unwrap();
        results.sort_by(|a, b| a.1.cmp(&b.1)); // Sort by time

        // Expected:
        // Time 0: (10 + 5) * 2 = 30
        // Time 1: retract 30, add (20 + 5) * 2 = 50

        assert_eq!(results.len(), 3); // Should have exactly 3 events

        // Time 0: initial result
        assert_eq!(results[0], (30, 0, 1));

        // Time 1: retraction of old result
        assert_eq!(results[1], (30, 1, -1));

        // Time 1: addition of new result
        assert_eq!(results[2], (50, 1, 1));
    }

    /// Test that demonstrates the efficiency of incremental computation
    /// by tracking which nodes actually produce output changes
    #[test]
    fn test_incremental_efficiency() {
        use std::sync::{Arc, Mutex};

        let computation_counts = Arc::new(Mutex::new(std::collections::HashMap::new()));

        {
            let computation_counts_clone = computation_counts.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    let input_data = vec![
                        // Time 0: Initial values
                        (InputEvent::new(1, 10, 0), 0u64, 1isize), // input A
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),  // input B
                        (InputEvent::new(3, 3, 0), 0u64, 1isize),  // input C (independent)
                        // Time 1: Change only input A
                        (InputEvent::new(1, 10, 0), 1u64, -1isize), // Remove old A
                        (InputEvent::new(1, 15, 1), 1u64, 1isize),  // Add new A
                                                                    // B and C remain unchanged
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    // Create two independent computation chains:
                    // Chain 1: A + B -> result1
                    // Chain 2: C * 2 -> result2
                    // Changing A should only affect Chain 1, not Chain 2
                    let nodes = vec![
                        Node::new(1, InputNode::new("A".to_string())),
                        Node::new(2, InputNode::new("B".to_string())),
                        Node::new(3, InputNode::new("C".to_string())),
                        Node::new(4, AdditionNode::new()), // A + B
                        Node::new(5, InputNode::new("two".to_string())),
                        Node::new(6, MultiplicationNode::new()), // C * 2
                        Node::new(7, OutputNode::new()),         // Output for Chain 1
                        Node::new(8, OutputNode::new()),         // Output for Chain 2
                    ];

                    let edges = vec![
                        Edge::new(1, 4, 0), // A -> add
                        Edge::new(2, 4, 1), // B -> add
                        Edge::new(4, 7, 0), // add -> output1
                        Edge::new(3, 6, 0), // C -> multiply
                        Edge::new(5, 6, 1), // 2 -> multiply
                        Edge::new(6, 8, 0), // multiply -> output2
                    ];

                    // Add constant for multiplication
                    let const_data = vec![(InputEvent::new(5, 2, 0), 0u64, 1isize)];
                    let const_collection = const_data.into_iter().to_stream(scope).as_collection();
                    let combined_input = input_collection.concat(&const_collection);

                    let computed_values = process_node_graph(nodes, edges, combined_input);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        if *diff == 1 {
                            // Only count additions, not retractions
                            let mut counts = computation_counts_clone.lock().unwrap();
                            let key = (node_value.node_id, *time);
                            *counts.entry(key).or_insert(0) += 1;
                        }
                    });
                });
            });
        }

        let counts = computation_counts.lock().unwrap();

        // At time 0, all nodes should compute
        assert!(
            counts.contains_key(&(7, 0)),
            "Chain 1 output should compute at time 0"
        );
        assert!(
            counts.contains_key(&(8, 0)),
            "Chain 2 output should compute at time 0"
        );

        // At time 1, only Chain 1 should recompute (nodes 1,4,7)
        // Chain 2 (nodes 6,8) should NOT recompute since C didn't change
        assert!(
            counts.contains_key(&(7, 1)),
            "Chain 1 output should recompute at time 1"
        );
        assert!(
            !counts.contains_key(&(8, 1)),
            "Chain 2 output should NOT recompute at time 1 - this proves incremental efficiency"
        );
        assert!(
            !counts.contains_key(&(6, 1)),
            "Chain 2 multiply should NOT recompute at time 1"
        );

        // Verify expected computations happened
        assert!(
            counts.contains_key(&(1, 1)),
            "Input A should update at time 1"
        );
        assert!(
            counts.contains_key(&(4, 1)),
            "Chain 1 addition should recompute at time 1"
        );
    }

    /// Test incremental computation efficiency with larger graph
    /// Verifies that computational work scales with change scope, not graph size
    #[test]
    fn test_incremental_performance_characteristics() {
        use std::sync::{Arc, Mutex};

        let computation_counts = Arc::new(Mutex::new(std::collections::HashMap::new()));

        {
            let counts_clone = computation_counts.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    // Create a larger graph to test scalability
                    let mut input_data = vec![];

                    // Time 0: Initialize 20 input nodes
                    for i in 1..=20 {
                        input_data.push((InputEvent::new(i, i as i64 * 10, 0), 0u64, 1isize));
                    }

                    // Time 1: Change only ONE input (should trigger minimal recomputation)
                    input_data.push((InputEvent::new(1, 10, 0), 1u64, -1isize));
                    input_data.push((InputEvent::new(1, 110, 1), 1u64, 1isize));

                    // Time 2: Change ALL inputs (should trigger extensive recomputation)
                    for i in 1..=20 {
                        let old_value = if i == 1 { 110 } else { i as i64 * 10 };
                        let new_value = old_value + 1000;
                        input_data.push((
                            InputEvent::new(i, old_value, if i == 1 { 1 } else { 0 }),
                            2u64,
                            -1isize,
                        ));
                        input_data.push((InputEvent::new(i, new_value, 2), 2u64, 1isize));
                    }

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    // Create computation graph: inputs -> pairs -> final sum
                    let mut nodes = vec![];
                    let mut edges = vec![];

                    // Input nodes (1-20)
                    for i in 1..=20 {
                        nodes.push(Node::new(i, InputNode::new(format!("input_{}", i))));
                    }

                    // Addition nodes (21-30) - each adds two inputs
                    for i in 21..=30 {
                        nodes.push(Node::new(i, AdditionNode::new()));
                        let input1 = ((i - 21) * 2) + 1;
                        let input2 = input1 + 1;
                        edges.push(Edge::new(input1, i, 0));
                        edges.push(Edge::new(input2, i, 1));
                    }

                    // Final sum node (31)
                    nodes.push(Node::new(31, AdditionNode::new()));
                    for i in 21..=25 {
                        edges.push(Edge::new(i, 31, (i - 21) as u8));
                    }

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        if *diff == 1 {
                            // Only count new computations
                            let mut counts = counts_clone.lock().unwrap();
                            let key = (*time, node_value.node_id);
                            *counts.entry(key).or_insert(0) += 1;
                        }
                    });
                });
            });
        }

        let counts = computation_counts.lock().unwrap();

        // Count computations at each time step
        let time_0_computations = (1..=31).filter(|&i| counts.contains_key(&(0, i))).count();
        let time_1_computations = (1..=31).filter(|&i| counts.contains_key(&(1, i))).count();
        let time_2_computations = (1..=31).filter(|&i| counts.contains_key(&(2, i))).count();

        // Time 0: All nodes should compute (initial state)
        assert_eq!(
            time_0_computations, 31,
            "All 31 nodes should compute at time 0"
        );

        // Time 1: Only nodes affected by input1 change should recompute
        // Expected: input1, add_node_21 (uses input1+input2), final_sum
        assert!(
            time_1_computations >= 3,
            "At least 3 nodes should recompute when input1 changes"
        );
        assert!(
            time_1_computations <= 6,
            "At most 6 nodes should recompute for single input change"
        );

        // Time 2: Most nodes should recompute due to widespread changes
        assert!(
            time_2_computations >= 25,
            "Most nodes should recompute when all inputs change"
        );

        // Verify incremental efficiency: single change causes much less work than batch change
        let incremental_ratio = time_1_computations as f64 / time_0_computations as f64;
        let batch_ratio = time_2_computations as f64 / time_0_computations as f64;

        assert!(
            incremental_ratio < 0.5,
            "Single input change should cause <50% of initial work, got {:.2}",
            incremental_ratio
        );
        assert!(
            batch_ratio > 0.8,
            "Batch change should cause >80% of initial work, got {:.2}",
            batch_ratio
        );
        assert!(
            time_1_computations < time_2_computations,
            "Incremental update should do less work than batch update"
        );
    }

    /// Comprehensive test for incremental computation efficiency
    /// Verifies that only affected computation paths recompute when inputs change
    #[test]
    fn test_comprehensive_incremental_efficiency() {
        use std::collections::{HashMap, HashSet};
        use std::sync::{Arc, Mutex};

        let computation_log = Arc::new(Mutex::new(Vec::new()));

        {
            let log_clone = computation_log.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    // Create two completely independent computational paths
                    // Path A: input1 -> double -> output1
                    // Path B: input2 -> triple -> output2
                    let input_data = vec![
                        // Time 0: Initialize both paths
                        (InputEvent::new(1, 10, 0), 0u64, 1isize), // Path A input
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),  // Path B input
                        (InputEvent::new(3, 2, 0), 0u64, 1isize),  // Constant for doubling
                        (InputEvent::new(4, 3, 0), 0u64, 1isize),  // Constant for tripling
                        // Time 1: Change only Path A input
                        (InputEvent::new(1, 10, 0), 1u64, -1isize),
                        (InputEvent::new(1, 15, 1), 1u64, 1isize),
                        // Time 2: Change only Path B input
                        (InputEvent::new(2, 5, 0), 2u64, -1isize),
                        (InputEvent::new(2, 8, 2), 2u64, 1isize),
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        // Path A: 1 -> 5 -> 7
                        Node::new(1, InputNode::new("input1".to_string())),
                        Node::new(3, InputNode::new("const_2".to_string())),
                        Node::new(5, MultiplicationNode::new()), // input1 * 2
                        Node::new(7, OutputNode::new()),         // output1
                        // Path B: 2 -> 6 -> 8
                        Node::new(2, InputNode::new("input2".to_string())),
                        Node::new(4, InputNode::new("const_3".to_string())),
                        Node::new(6, MultiplicationNode::new()), // input2 * 3
                        Node::new(8, OutputNode::new()),         // output2
                    ];

                    let edges = vec![
                        // Path A connections
                        Edge::new(1, 5, 0),
                        Edge::new(3, 5, 1), // input1, const_2 -> multiply
                        Edge::new(5, 7, 0), // multiply -> output1
                        // Path B connections
                        Edge::new(2, 6, 0),
                        Edge::new(4, 6, 1), // input2, const_3 -> multiply
                        Edge::new(6, 8, 0), // multiply -> output2
                    ];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        log_clone
                            .lock()
                            .unwrap()
                            .push((node_value.node_id, *time, *diff));
                    });
                });
            });
        }

        let log = computation_log.lock().unwrap();

        // Group computations by time and type
        let mut time_computations: HashMap<u64, HashSet<u64>> = HashMap::new();
        for (node_id, time, diff) in log.iter() {
            if *diff > 0 {
                // Only count additions
                time_computations
                    .entry(*time)
                    .or_insert_with(HashSet::new)
                    .insert(*node_id as u64);
            }
        }

        // Define path node sets
        let path_a_nodes: HashSet<u64> = [1, 3, 5, 7].iter().cloned().collect();
        let path_b_nodes: HashSet<u64> = [2, 4, 6, 8].iter().cloned().collect();

        // Test 1: Time 0 - Both paths should compute initially
        let time_0_nodes = time_computations.get(&0).unwrap();
        assert!(
            time_0_nodes.len() >= 6,
            "At least 6 nodes should compute at time 0, got {}",
            time_0_nodes.len()
        );

        // Test 2: Time 1 - Only Path A should recompute (input1 change)
        let empty_set = HashSet::new();
        let time_1_nodes = time_computations.get(&1).unwrap_or(&empty_set);
        let time_1_path_a = time_1_nodes.intersection(&path_a_nodes).count();
        let time_1_path_b = time_1_nodes.intersection(&path_b_nodes).count();

        assert!(
            time_1_path_a >= 2,
            "At least 2 Path A nodes should recompute at time 1"
        );
        assert_eq!(
            time_1_path_b, 0,
            "No Path B nodes should recompute at time 1 - this proves path isolation"
        );

        // Test 3: Time 2 - Only Path B should recompute (input2 change)
        let time_2_nodes = time_computations.get(&2).unwrap_or(&empty_set);
        let time_2_path_a = time_2_nodes.intersection(&path_a_nodes).count();
        let time_2_path_b = time_2_nodes.intersection(&path_b_nodes).count();

        assert_eq!(
            time_2_path_a, 0,
            "No Path A nodes should recompute at time 2 - this proves path isolation"
        );
        assert!(
            time_2_path_b >= 2,
            "At least 2 Path B nodes should recompute at time 2"
        );

        // Test 4: Efficiency - incremental updates should be much smaller than initial computation
        let initial_work = time_0_nodes.len();
        let incremental_work_1 = time_1_nodes.len();
        let incremental_work_2 = time_2_nodes.len();

        assert!(
            (incremental_work_1 as f64 / initial_work as f64) < 0.6,
            "Time 1 work should be <60% of initial work"
        );
        assert!(
            (incremental_work_2 as f64 / initial_work as f64) < 0.6,
            "Time 2 work should be <60% of initial work"
        );

        // Test 5: Path isolation - verify no cross-contamination
        assert!(
            !time_1_nodes.iter().any(|n| path_b_nodes.contains(n)),
            "Path A change should not affect Path B nodes"
        );
        assert!(
            !time_2_nodes.iter().any(|n| path_a_nodes.contains(n)),
            "Path B change should not affect Path A nodes"
        );
    }

    /// Test incremental computation with diamond dependency pattern
    /// Verifies that changes propagate only through affected paths
    #[test]
    fn test_incremental_diamond_pattern() {
        use std::collections::HashSet;
        use std::sync::{Arc, Mutex};

        let computation_log = Arc::new(Mutex::new(Vec::new()));

        {
            let log_clone = computation_log.clone();
            timely::execute_directly(move |worker| {
                worker.dataflow::<u64, _, _>(|scope| {
                    // Diamond pattern: input1 + input2 (shared) + input3
                    //     input1   input2   input3
                    //         \     |     /
                    //          \    |    /
                    //           add_left  add_right
                    //              \    /
                    //               \  /
                    //             multiply
                    let input_data = vec![
                        // Time 0: Initial values
                        (InputEvent::new(1, 10, 0), 0u64, 1isize), // input1
                        (InputEvent::new(2, 5, 0), 0u64, 1isize),  // input2 (shared)
                        (InputEvent::new(3, 3, 0), 0u64, 1isize),  // input3
                        // Time 1: Change only input1
                        (InputEvent::new(1, 10, 0), 1u64, -1isize),
                        (InputEvent::new(1, 20, 1), 1u64, 1isize),
                        // Time 2: Change only input3
                        (InputEvent::new(3, 3, 0), 2u64, -1isize),
                        (InputEvent::new(3, 7, 2), 2u64, 1isize),
                    ];

                    let input_collection = input_data.into_iter().to_stream(scope).as_collection();

                    let nodes = vec![
                        Node::new(1, InputNode::new("input1".to_string())),
                        Node::new(2, InputNode::new("input2".to_string())),
                        Node::new(3, InputNode::new("input3".to_string())),
                        Node::new(4, AdditionNode::new()), // input1 + input2
                        Node::new(5, AdditionNode::new()), // input2 + input3
                        Node::new(6, MultiplicationNode::new()), // left * right
                    ];

                    let edges = vec![
                        Edge::new(1, 4, 0), // input1 -> add_left
                        Edge::new(2, 4, 1), // input2 -> add_left
                        Edge::new(2, 5, 0), // input2 -> add_right
                        Edge::new(3, 5, 1), // input3 -> add_right
                        Edge::new(4, 6, 0), // add_left -> multiply
                        Edge::new(5, 6, 1), // add_right -> multiply
                    ];

                    let computed_values = process_node_graph(nodes, edges, input_collection);

                    computed_values.inspect(move |(node_value, time, diff)| {
                        log_clone
                            .lock()
                            .unwrap()
                            .push((node_value.node_id, *time, *diff));
                    });
                });
            });
        }

        let log = computation_log.lock().unwrap();

        // Group by time and filter for additions only
        let time_0_nodes: HashSet<_> = log
            .iter()
            .filter(|(_, time, diff)| *time == 0 && *diff > 0)
            .map(|(node_id, _, _)| *node_id)
            .collect();

        let time_1_nodes: HashSet<_> = log
            .iter()
            .filter(|(_, time, diff)| *time == 1 && *diff > 0)
            .map(|(node_id, _, _)| *node_id)
            .collect();

        let time_2_nodes: HashSet<_> = log
            .iter()
            .filter(|(_, time, diff)| *time == 2 && *diff > 0)
            .map(|(node_id, _, _)| *node_id)
            .collect();

        // Time 0: All nodes should compute
        assert_eq!(
            time_0_nodes.len(),
            6,
            "All 6 nodes should compute at time 0"
        );

        // Time 1: Only left path should recompute (input1 change affects: 1,4,6)
        assert!(time_1_nodes.contains(&1), "Input1 should update at time 1");
        assert!(
            time_1_nodes.contains(&4),
            "Left addition should recompute at time 1"
        );
        assert!(
            time_1_nodes.contains(&6),
            "Final multiply should recompute at time 1"
        );
        assert!(
            !time_1_nodes.contains(&5),
            "Right addition should NOT recompute at time 1 - proves incremental efficiency"
        );
        assert!(
            time_1_nodes.len() <= 4,
            "At most 4 nodes should recompute for left path change"
        );

        // Time 2: Only right path should recompute (input3 change affects: 3,5,6)
        assert!(time_2_nodes.contains(&3), "Input3 should update at time 2");
        assert!(
            time_2_nodes.contains(&5),
            "Right addition should recompute at time 2"
        );
        assert!(
            time_2_nodes.contains(&6),
            "Final multiply should recompute at time 2"
        );
        assert!(
            !time_2_nodes.contains(&4),
            "Left addition should NOT recompute at time 2 - proves path isolation"
        );
        assert!(
            time_2_nodes.len() <= 4,
            "At most 4 nodes should recompute for right path change"
        );
    }
}
