#[cfg(test)]
mod tests {
    use crate::{
        AdditionNode, DivisionNode, Edge, InputEvent, InputNode, MultiplicationNode, NodeValue,
        OutputNode, SubtractionNode, process_node_graph,
    };
    use differential_dataflow::AsCollection;
    use timely::dataflow::operators::ToStream;

    #[test]
    fn test_node_creation() {
        let node = AdditionNode::new().to_node(1);
        assert_eq!(node.id, 1);
    }

    #[test]
    fn test_node_compute() {
        let add_node = AdditionNode::new().to_node(1);
        assert_eq!(add_node.compute(5, Some(3)), Some(8));
        assert_eq!(add_node.compute(5, None), None);

        let subtract_node = SubtractionNode::new().to_node(2);
        assert_eq!(subtract_node.compute(10, Some(3)), Some(7));

        let multiply_node = MultiplicationNode::new().to_node(3);
        assert_eq!(multiply_node.compute(4, Some(5)), Some(20));

        let divide_node = DivisionNode::new(4).to_node(4);
        assert_eq!(divide_node.compute(20, Some(4)), Some(5));
        assert_eq!(divide_node.compute(20, Some(0)), Some(0)); // Division by zero protection

        let input_node = InputNode::new("test".to_string()).to_node(5);
        assert_eq!(input_node.compute(42, None), Some(42));

        let output_node = OutputNode::new().to_node(6);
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
                        InputNode::new("a".to_string()).to_node(1),
                        InputNode::new("b".to_string()).to_node(2),
                        AdditionNode::new().to_node(3),
                        OutputNode::new().to_node(4),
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
                        InputNode::new("a".to_string()).to_node(1),
                        InputNode::new("b".to_string()).to_node(2),
                        InputNode::new("c".to_string()).to_node(3),
                        AdditionNode::new().to_node(4),
                        MultiplicationNode::new().to_node(5),
                        OutputNode::new().to_node(6),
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
                        InputNode::new("a".to_string()).to_node(1),
                        InputNode::new("b".to_string()).to_node(2),
                        InputNode::new("c".to_string()).to_node(3),
                        InputNode::new("d".to_string()).to_node(4),
                        InputNode::new("e".to_string()).to_node(5),
                        AdditionNode::new().to_node(6),       // a + b
                        SubtractionNode::new().to_node(7),    // (a + b) - c
                        MultiplicationNode::new().to_node(8), // d * e
                        DivisionNode::new(9).to_node(9),      // ((a + b) - c) / (d * e)
                        OutputNode::new().to_node(10),        // Final result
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
                        InputNode::new("dividend".to_string()).to_node(1),
                        InputNode::new("divisor".to_string()).to_node(2),
                        DivisionNode::new(3).to_node(3),
                        OutputNode::new().to_node(4),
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
}
