use dd_nodes::{GraphBuilder, graph_to_dot_detailed};

fn main() {
    println!("=== Graph Builder and Visualization Demo ===\n");

    // Build a simple graph using the fluent builder API
    let mut builder = GraphBuilder::new();

    // Create a simple computation graph: two inputs connected to an addition node
    let input1 = builder.add_input("x");
    let input2 = builder.add_input("y");
    let add_node = builder.add_add();
    let output = builder.add_output();

    // Connect the graph: input1 and input2 -> add -> output
    builder
        .add_edge(input1, add_node, 0) // input1 to add node's first input
        .add_edge(input2, add_node, 1) // input2 to add node's second input
        .add_edge(add_node, output, 0); // add result to output

    println!(
        "Built graph with {} nodes and {} edges",
        builder.node_count(),
        builder.edge_count()
    );

    let (nodes, edges) = builder.build();

    // Generate DOT visualization
    println!("\n=== Graph Structure (DOT format) ===");
    let dot = graph_to_dot_detailed(&nodes, &edges);
    println!("{}", dot);

    // Save the graph visualization
    if let Err(e) = std::fs::write("graph_structure.dot", &dot) {
        eprintln!("Warning: Could not save graph_structure.dot: {}", e);
    } else {
        println!("Saved graph to 'graph_structure.dot'");
    }

    // Create a more complex graph
    println!("\n=== Building More Complex Graph ===");
    let mut builder2 = GraphBuilder::new();

    let a = builder2.add_input("a");
    let b = builder2.add_input("b");
    let c = builder2.add_input("c");

    let mult1 = builder2.add_multiply(); // a * b
    let add1 = builder2.add_add(); // (a * b) + c
    let output2 = builder2.add_output();

    builder2
        .add_edge(a, mult1, 0)
        .add_edge(b, mult1, 1)
        .add_edge(mult1, add1, 0)
        .add_edge(c, add1, 1)
        .add_edge(add1, output2, 0);

    println!(
        "Built complex graph with {} nodes and {} edges",
        builder2.node_count(),
        builder2.edge_count()
    );

    let (nodes2, edges2) = builder2.build();

    let dot2 = graph_to_dot_detailed(&nodes2, &edges2);
    println!("\n=== Complex Graph Structure (DOT format) ===");
    println!("{}", dot2);

    if let Err(e) = std::fs::write("complex_graph.dot", &dot2) {
        eprintln!("Warning: Could not save complex_graph.dot: {}", e);
    } else {
        println!("Saved complex graph to 'complex_graph.dot'");
    }

    println!("\n=== Visualization Instructions ===");
    println!("To visualize the graphs:");
    println!("1. Install Graphviz: sudo apt install graphviz (Ubuntu/Debian)");
    println!("2. Generate images:");
    println!("   dot -Tpng graph_structure.dot -o graph_structure.png");
    println!("   dot -Tpng complex_graph.dot -o complex_graph.png");
    println!("3. Open the PNG files to see the graph visualization");

    println!("\n=== Graph Analysis ===");
    println!("Simple graph represents: x + y");
    println!("Complex graph represents: (a * b) + c");
    println!("\nThe graphs show the flow of data through computation nodes,");
    println!("with input slots labeled on the edges for multi-input operations.");
}
