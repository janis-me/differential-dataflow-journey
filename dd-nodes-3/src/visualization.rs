use crate::graph::{Edge, Node, NodeId};
use std::collections::HashMap;
use std::fmt::Write;

/// Generate a DOT format representation of the graph for visualization
pub fn graph_to_dot(nodes: &HashMap<NodeId, Node>, edges: &[Edge]) -> String {
    let mut dot = String::new();

    writeln!(dot, "digraph NodeGraph {{").unwrap();
    writeln!(dot, "    rankdir=TB;").unwrap();
    writeln!(dot, "    node [shape=box, style=rounded];").unwrap();
    writeln!(dot, "").unwrap();

    // Add nodes
    for (id, node) in nodes {
        let (label, color) = match node.type_name() {
            "Input" => ("Input".to_string(), "lightblue"),
            "Output" => ("Output".to_string(), "lightgreen"),
            "Add" => ("Add".to_string(), "lightcoral"),
            "Subtract" => ("Subtract".to_string(), "lightcoral"),
            "Multiply" => ("Multiply".to_string(), "lightcoral"),
            "Divide" => ("Divide".to_string(), "lightcoral"),
            "Power" => ("Power".to_string(), "lightcoral"),
            _ => ("Unknown".to_string(), "lightgray"),
        };

        writeln!(
            dot,
            "    {} [label=\"{}\", fillcolor={}, style=filled];",
            id, label, color
        )
        .unwrap();
    }

    writeln!(dot, "").unwrap();

    // Add edges with input slot labels
    for edge in edges {
        writeln!(
            dot,
            "    {} -> {} [label=\"slot {}\"];",
            edge.from, edge.to, edge.input_slot
        )
        .unwrap();
    }

    writeln!(dot, "}}").unwrap();
    dot
}

/// Generate a more detailed DOT representation with node IDs
pub fn graph_to_dot_detailed(nodes: &HashMap<NodeId, Node>, edges: &[Edge]) -> String {
    let mut dot = String::new();

    writeln!(dot, "digraph NodeGraph {{").unwrap();
    writeln!(dot, "    rankdir=TB;").unwrap();
    writeln!(dot, "    node [shape=box, style=rounded];").unwrap();
    writeln!(dot, "").unwrap();

    // Add nodes with IDs
    for (id, node) in nodes {
        let (label, color) = match node.type_name() {
            "Input" => (format!("Input [{}]", id), "lightblue"),
            "Output" => (format!("Output [{}]", id), "lightgreen"),
            "Add" => (format!("Add [{}]", id), "lightcoral"),
            "Subtract" => (format!("Subtract [{}]", id), "lightcoral"),
            "Multiply" => (format!("Multiply [{}]", id), "lightcoral"),
            "Divide" => (format!("Divide [{}]", id), "lightcoral"),
            _ => (format!("Unknown [{}]", id), "lightgray"),
        };

        writeln!(
            dot,
            "    {} [label=\"{}\", fillcolor={}, style=filled];",
            id, label, color
        )
        .unwrap();
    }

    writeln!(dot, "").unwrap();

    // Add edges with input slot labels
    for edge in edges {
        writeln!(
            dot,
            "    {} -> {} [label=\"slot {}\"];",
            edge.from, edge.to, edge.input_slot
        )
        .unwrap();
    }

    writeln!(dot, "}}").unwrap();
    dot
}

/// Save DOT representation to a file
pub fn save_graph_as_dot(
    nodes: &HashMap<NodeId, Node>,
    edges: &[Edge],
    filename: &str,
) -> std::io::Result<()> {
    let dot_content = graph_to_dot(nodes, edges);
    std::fs::write(filename, dot_content)
}

/// Save detailed DOT representation to a file
pub fn save_graph_as_dot_detailed(
    nodes: &HashMap<NodeId, Node>,
    edges: &[Edge],
    filename: &str,
) -> std::io::Result<()> {
    let dot_content = graph_to_dot_detailed(nodes, edges);
    std::fs::write(filename, dot_content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{Edge, Node};
    use crate::nodes::{AdditionNode, InputNode, MultiplicationNode};

    #[test]
    fn test_dot_generation() {
        let mut nodes = HashMap::new();
        nodes.insert(0, Node::new(0, InputNode::new("input1".to_string())));
        nodes.insert(1, Node::new(1, InputNode::new("input2".to_string())));
        nodes.insert(2, Node::new(2, AdditionNode::new()));

        let edges = vec![Edge::new(0, 2, 0), Edge::new(1, 2, 1)];

        let dot = graph_to_dot(&nodes, &edges);

        assert!(dot.contains("digraph NodeGraph"));
        assert!(dot.contains("Input"));
        assert!(dot.contains("Add"));
        assert!(dot.contains("0 -> 2"));
        assert!(dot.contains("1 -> 2"));
    }

    #[test]
    fn test_dot_detailed() {
        let mut nodes = HashMap::new();
        nodes.insert(0, Node::new(0, InputNode::new("x".to_string())));
        nodes.insert(1, Node::new(1, MultiplicationNode::new()));

        let edges = vec![Edge::new(0, 1, 0)];

        let dot = graph_to_dot_detailed(&nodes, &edges);

        assert!(dot.contains("Input [0]"));
        assert!(dot.contains("Multiply [1]"));
        assert!(dot.contains("slot 0"));
    }
}
