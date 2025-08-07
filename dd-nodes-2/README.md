# Generic Node Graph System with Differential Dataflow

This project demonstrates a **generic, topology-driven node graph computation system** using Rust and Differential Dataflow. Unlike hardcoded implementations, this system can handle arbitrary graph topologies and node types through dynamic edge routing and node-specific computation methods.

## 🎯 Key Features

- **Topology-Driven**: Uses actual node/edge topology for routing data
- **Generic Computation**: Uses each node's `compute()` method instead of hardcoded logic
- **Incremental Updates**: Only recomputes affected nodes when inputs change
- **Type Safety**: Strong typing for nodes, edges, and values
- **Flexible Architecture**: Easy to add new node types and operations

## 📊 Comparison: Before vs After Refactor

### Before (Hardcoded)

```rust
// Hardcoded for specific nodes
let add_result = input1_values.join(&input2_values)
    .map(|(_, (val1, val2))| NodeValue {
        node_id: 4, // Hardcoded node ID
        value: val1 + val2, // Hardcoded operation
        timestamp: 1,
    });
```

### After (Generic)

```rust
// Generic, topology-driven
for &node_id in &execution_order {
    let node = &node_map[&node_id];
    // ... dynamic edge routing ...
    if let Some(result) = node.compute(input1, input2) {
        // Uses actual node's compute method
    }
}
```

## 🏗️ Architecture

### Core Types

```rust
enum NodeType {
    Input(String),  // Input nodes with names
    Output,         // Output collection nodes
    Add,           // Addition: a + b
    Subtract,      // Subtraction: a - b
    Multiply,      // Multiplication: a * b
    Divide,        // Division: a / b (with zero protection)
}

struct Node {
    id: NodeId,
    node_type: NodeType,
}

struct Edge {
    from: NodeId,        // Source node
    to: NodeId,          // Destination node
    input_slot: u8,      // Which input (0=first, 1=second)
}
```

### Topology-Driven Processing

1. **Topological Sort**: Determines execution order based on dependencies
2. **Edge Routing**: Routes values to correct input slots dynamically
3. **Node Computation**: Uses each node's `compute()` method
4. **Incremental Updates**: Differential dataflow handles change propagation

## 🚀 Usage Examples

### Simple Addition Graph

```rust
// Graph: input1 + input2 -> output
let nodes = vec![
    Node::new(1, NodeType::Input("x".to_string())),
    Node::new(2, NodeType::Input("y".to_string())),
    Node::new(3, NodeType::Add),
    Node::new(4, NodeType::Output),
];

let edges = vec![
    Edge { from: 1, to: 3, input_slot: 0 }, // x -> add (first input)
    Edge { from: 2, to: 3, input_slot: 1 }, // y -> add (second input)
    Edge { from: 3, to: 4, input_slot: 0 }, // result -> output
];
```

### Complex Expression Graph

```rust
// Graph: ((a + b) - c) / (d * e)
let nodes = vec![
    Node::new(1, NodeType::Input("a".to_string())),  // a = 20
    Node::new(2, NodeType::Input("b".to_string())),  // b = 15
    Node::new(3, NodeType::Input("c".to_string())),  // c = 5
    Node::new(4, NodeType::Input("d".to_string())),  // d = 2
    Node::new(5, NodeType::Input("e".to_string())),  // e = 3
    Node::new(6, NodeType::Add),      // a + b = 35
    Node::new(7, NodeType::Subtract), // 35 - 5 = 30
    Node::new(8, NodeType::Multiply), // d * e = 6
    Node::new(9, NodeType::Divide),   // 30 / 6 = 5
    Node::new(10, NodeType::Output),  // Final result = 5
];
```

## 🧪 Running the Examples

### Basic Demo

```bash
cargo run
# Expected: (10 + 5) * 3 = 45
```

### Complex Graph

```bash
cargo run --example complex_graph
# Expected: ((20 + 15) - 5) / (2 * 3) = 5
```

### Incremental Computation

```bash
cargo run --example incremental_demo
# Shows incremental updates as inputs change over time
```

## 🔧 How It Works

### 1. Topological Sorting

```rust
fn topological_sort(nodes: &[Node], edges: &[Edge]) -> Vec<NodeId>
```

Orders nodes for execution based on dependencies.

### 2. Edge-Based Routing

```rust
// Build mapping: destination -> Vec<(source, input_slot)>
let mut incoming_edges: HashMap<NodeId, Vec<(NodeId, u8)>> = HashMap::new();
```

Routes values to correct input slots dynamically.

### 3. Node Computation

```rust
impl Node {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        match &self.node_type {
            NodeType::Add => input2.map(|val2| input1 + val2),
            NodeType::Multiply => input2.map(|val2| input1 * val2),
            // ... other operations
        }
    }
}
```

### 4. Differential Updates

The system only recomputes nodes affected by input changes, not the entire graph.

## ✨ Benefits of Generic Design

1. **Extensible**: Add new node types without changing core logic
2. **Reusable**: Same system handles any DAG topology
3. **Maintainable**: No hardcoded node IDs or operations
4. **Efficient**: Incremental computation via differential dataflow
5. **Type Safe**: Compile-time guarantees about graph structure

## 🎨 Adding New Node Types

```rust
// 1. Add to NodeType enum
enum NodeType {
    // ... existing types ...
    Power,  // a^b
    Modulo, // a % b
}

// 2. Implement in compute method
NodeType::Power => input2.map(|val2| input1.pow(val2 as u32)),
NodeType::Modulo => input2.and_then(|val2| {
    if val2 != 0 { Some(input1 % val2) } else { None }
}),
```

## 🔮 Future Extensions

- **Cyclic Graphs**: Support for feedback loops
- **Dynamic Graphs**: Runtime topology changes
- **More Node Types**: String operations, conditionals, etc.
- **Graph Visualization**: Export to GraphViz/D3
- **Performance Monitoring**: Execution time tracking

## 📈 Performance

The system leverages Differential Dataflow's incremental computation:

- **Initial computation**: O(V + E) where V=nodes, E=edges
- **Updates**: Only affected subgraph recomputed
- **Memory**: Maintains minimal state for change detection

---

This system demonstrates how **generic, topology-driven design** creates more maintainable and extensible computational graph systems compared to hardcoded approaches.
