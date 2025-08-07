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
}
