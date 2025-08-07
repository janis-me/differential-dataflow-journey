pub mod builder;
pub mod dataflow;
pub mod graph;
pub mod topology;
pub mod visualization;

#[cfg(test)]
mod tests;

// Re-export commonly used types and functions
pub use builder::GraphBuilder;
pub use dataflow::process_node_graph;
pub use graph::{
    AdditionNode, DivisionNode, Edge, InputEvent, InputNode, MultiplicationNode, Node, NodeId,
    NodeType, NodeValue, OutputNode, SubtractionNode,
};
pub use topology::topological_sort;
pub use visualization::{
    graph_to_dot, graph_to_dot_detailed, save_graph_as_dot, save_graph_as_dot_detailed,
};
