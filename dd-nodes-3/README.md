# Generic Node Graph System with Differential Dataflow

A **modular, topology-driven node graph computation system** built with Rust and Differential Dataflow. This library provides a clean separation of concerns with a generic framework for building computational graphs that support incremental updates.

## 🏗️ Project Structure

```
src/
├── lib.rs          # Library entry point and re-exports
├── main.rs         # Simple demo application
├── graph.rs        # Core node/edge types and abstractions
├── topology.rs     # Topological sorting utilities
├── dataflow.rs     # Differential dataflow processing engine
└── tests.rs        # Comprehensive test suite

examples/
├── complex_graph.rs       # Complex arithmetic expression demo
└── incremental_demo.rs    # Incremental computation with input changes
```

## 🎯 Key Features

- **Modular Architecture**: Clean separation between graph definition, topology, and dataflow processing
- **Library + Binary**: Reusable library with demo applications and examples
- **Topology-Driven**: Uses actual node/edge topology for routing data
- **Generic Computation**: Uses each node's `compute()` method instead of hardcoded logic
- **Incremental Updates**: Only recomputes affected nodes when inputs change
- **Type Safety**: Strong typing for nodes, edges, and values
- **Comprehensive Tests**: Full test coverage for all functionality

## � Usage as a Library

Add to your `Cargo.toml`:

```toml
[dependencies]
dd-nodes = { path = "path/to/dd-nodes-3" }
```

Basic usage:

```rust
use dd_nodes::{Edge, InputEvent, Node, NodeType, process_node_graph};
use differential_dataflow::AsCollection;
use timely::dataflow::operators::*;

// Create nodes
let nodes = vec![
    Node::new(1, NodeType::Input("x".to_string())),
    Node::new(2, NodeType::Input("y".to_string())),
    Node::new(3, NodeType::Add),
    Node::new(4, NodeType::Output),
];

// Define connections
let edges = vec![
    Edge::new(1, 3, 0), // x -> add (first input)
    Edge::new(2, 3, 1), // y -> add (second input)
    Edge::new(3, 4, 0), // add result -> output
];

// Run computation within a timely dataflow
timely::execute_directly(|worker| {
    worker.dataflow(|scope| {
        let input_data = vec![
            (InputEvent::new(1, 10, 0), 0u64, 1isize),
            (InputEvent::new(2, 5, 0), 0u64, 1isize),
        ];

        let input_collection = input_data.into_iter().to_stream(scope).as_collection();
        let results = process_node_graph(nodes, edges, input_collection);

        results.inspect(|(node_value, _time, _diff)| {
            println!("Node {} = {}", node_value.node_id, node_value.value);
        });
    });
});
```

## 🚀 Running Examples

### Basic Demo

```bash
cargo run
# Output: (10 + 5) * 4 = 60
```

### Complex Expression

```bash
cargo run --example complex_graph
# Computes: ((20 + 15) - 5) / (2 * 3) = 5
```

### Incremental Computation

```bash
cargo run --example incremental_demo
# Shows how results update as inputs change over time
```

## 🧪 Running Tests

```bash
cargo test
# Runs comprehensive test suite covering:
# - Node creation and computation
# - Edge routing
# - Simple and complex computations
# - Division by zero handling
# - All arithmetic operations
```

## 📊 Architecture Overview

### Core Types (`graph.rs`)

```rust
pub enum NodeType {
    Input(String),  // Named input nodes
    Output,         // Output collection nodes
    Add,           // Addition: a + b
    Subtract,      // Subtraction: a - b
    Multiply,      // Multiplication: a * b
    Divide,        // Division: a / b (with zero protection)
}

pub struct Node {
    pub id: NodeId,
    pub node_type: NodeType,
}

pub struct Edge {
    pub from: NodeId,        // Source node
    pub to: NodeId,          // Destination node
    pub input_slot: u8,      // Which input (0=first, 1=second)
}
```

### Topology Processing (`topology.rs`)

- **Topological Sort**: Determines execution order based on dependencies
- **Kahn's Algorithm**: Efficient cycle-free ordering

### Dataflow Engine (`dataflow.rs`)

- **Edge-Based Routing**: Routes values to correct input slots dynamically
- **Node Computation**: Uses each node's `compute()` method
- **Incremental Updates**: Leverages differential dataflow for efficiency

## ✨ Benefits of Modular Design

1. **Library Reusability**: Import as a library in other projects
2. **Testability**: Comprehensive test coverage for all components
3. **Maintainability**: Clear separation of concerns
4. **Extensibility**: Easy to add new node types and operations
5. **Performance**: Incremental computation via differential dataflow

## 🔧 Adding New Node Types

1. **Extend the enum** in `graph.rs`:

```rust
pub enum NodeType {
    // ...existing types...
    Power,    // a^b
    Modulo,   // a % b
    Max,      // max(a, b)
}
```

2. **Implement computation** in the `Node::compute()` method:

```rust
NodeType::Power => input2.map(|val2| input1.pow(val2 as u32)),
NodeType::Modulo => input2.and_then(|val2| {
    if val2 != 0 { Some(input1 % val2) } else { None }
}),
NodeType::Max => input2.map(|val2| input1.max(val2)),
```

3. **Add tests** in `tests.rs`:

```rust
#[test]
fn test_new_operations() {
    let power_node = Node::new(1, NodeType::Power);
    assert_eq!(power_node.compute(2, Some(3)), Some(8)); // 2^3 = 8
}
```

## 🎨 Example: Custom Graph Builder

```rust
use dd_nodes::*;

struct GraphBuilder {
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    next_id: NodeId,
}

impl GraphBuilder {
    fn new() -> Self {
        Self { nodes: Vec::new(), edges: Vec::new(), next_id: 1 }
    }

    fn add_input(&mut self, name: &str) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.push(Node::new(id, NodeType::Input(name.to_string())));
        id
    }

    fn add_operation(&mut self, op: NodeType) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.push(Node::new(id, op));
        id
    }

    fn connect(&mut self, from: NodeId, to: NodeId, slot: u8) {
        self.edges.push(Edge::new(from, to, slot));
    }

    fn build(self) -> (Vec<Node>, Vec<Edge>) {
        (self.nodes, self.edges)
    }
}

// Usage:
let mut builder = GraphBuilder::new();
let x = builder.add_input("x");
let y = builder.add_input("y");
let add = builder.add_operation(NodeType::Add);
let output = builder.add_operation(NodeType::Output);

builder.connect(x, add, 0);
builder.connect(y, add, 1);
builder.connect(add, output, 0);

let (nodes, edges) = builder.build();
```

## 🔮 Future Extensions

- **Cyclic Graphs**: Support for feedback loops and state
- **Dynamic Graphs**: Runtime topology changes and node insertion
- **More Node Types**: String operations, conditionals, comparisons
- **Graph Serialization**: Save/load graph definitions
- **Visual Editor**: GUI for graph construction
- **Performance Monitoring**: Execution time and memory tracking
- **Distributed Processing**: Multi-worker graph execution

## 📈 Performance Characteristics

- **Initial Computation**: O(V + E) where V=nodes, E=edges
- **Incremental Updates**: Only affected subgraph recomputed
- **Memory Usage**: Minimal state maintained for change detection
- **Scalability**: Horizontal scaling via timely dataflow workers

---

This modular architecture provides a solid foundation for building sophisticated computational graph systems with the flexibility to grow and adapt to diverse use cases. The separation between graph definition, topology processing, and dataflow execution makes the system both powerful and maintainable.
