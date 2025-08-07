use crate::graph::{Edge, Node, NodeId};
use std::collections::HashMap;

/// Performs topological sort on the node graph to determine execution order
/// Returns nodes sorted in dependency order (inputs first, outputs last)
pub fn topological_sort(nodes: &[Node], edges: &[Edge]) -> Vec<NodeId> {
    let mut in_degree: HashMap<NodeId, usize> = HashMap::new();
    let mut adj_list: HashMap<NodeId, Vec<NodeId>> = HashMap::new();

    // Initialize in-degree for all nodes
    for node in nodes {
        in_degree.insert(node.id, 0);
        adj_list.insert(node.id, Vec::new());
    }

    // Build adjacency list and calculate in-degrees
    for edge in edges {
        adj_list.get_mut(&edge.from).unwrap().push(edge.to);
        *in_degree.get_mut(&edge.to).unwrap() += 1;
    }

    // Kahn's algorithm for topological sorting
    let mut queue: Vec<NodeId> = in_degree
        .iter()
        .filter(|&(_, &degree)| degree == 0)
        .map(|(&node_id, _)| node_id)
        .collect();

    let mut result = Vec::new();

    while let Some(current) = queue.pop() {
        result.push(current);

        if let Some(neighbors) = adj_list.get(&current) {
            for &neighbor in neighbors {
                let degree = in_degree.get_mut(&neighbor).unwrap();
                *degree -= 1;
                if *degree == 0 {
                    queue.push(neighbor);
                }
            }
        }
    }

    result
}
