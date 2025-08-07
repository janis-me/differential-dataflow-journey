use crate::graph::{Edge, Node, NodeId};
use crate::nodes::{
    AdditionNode, DivisionNode, InputNode, MultiplicationNode, OutputNode, PowerNode,
    SubtractionNode,
};
use std::collections::HashMap;

/// A builder for constructing node graphs with a fluent API
pub struct GraphBuilder {
    nodes: HashMap<NodeId, Node>,
    edges: Vec<Edge>,
    next_id: NodeId,
}

impl GraphBuilder {
    /// Create a new graph builder
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
            edges: Vec::new(),
            next_id: 0,
        }
    }

    /// Add an input node with the given name
    pub fn add_input(&mut self, name: &str) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes
            .insert(id, Node::new(id, InputNode::new(name.to_string())));
        id
    }

    /// Add an output node
    pub fn add_output(&mut self) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.insert(id, Node::new(id, OutputNode::new()));
        id
    }

    /// Add an addition operation node
    pub fn add_add(&mut self) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.insert(id, Node::new(id, AdditionNode::new()));
        id
    }

    /// Add a subtraction operation node
    pub fn add_subtract(&mut self) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.insert(id, Node::new(id, SubtractionNode::new()));
        id
    }

    /// Add a multiplication operation node
    pub fn add_multiply(&mut self) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes
            .insert(id, Node::new(id, MultiplicationNode::new()));
        id
    }

    /// Add a division operation node
    pub fn add_divide(&mut self) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.insert(id, Node::new(id, DivisionNode::new(id)));
        id
    }

    /// Add a power operation node
    pub fn add_power(&mut self) -> NodeId {
        let id = self.next_id;
        self.next_id += 1;
        self.nodes.insert(id, Node::new(id, PowerNode::new()));
        id
    }

    /// Add an edge between two nodes with specified input slot
    pub fn add_edge(&mut self, from: NodeId, to: NodeId, input_slot: u8) -> &mut Self {
        self.edges.push(Edge::new(from, to, input_slot));
        self
    }

    /// Add an edge between two nodes (uses input slot 0)
    pub fn add_simple_edge(&mut self, from: NodeId, to: NodeId) -> &mut Self {
        self.edges.push(Edge::new(from, to, 0));
        self
    }

    /// Add multiple edges from one node to multiple targets
    pub fn add_edges_from(&mut self, from: NodeId, to_nodes: &[(NodeId, u8)]) -> &mut Self {
        for &(to, slot) in to_nodes {
            self.edges.push(Edge::new(from, to, slot));
        }
        self
    }

    /// Build and return the final graph
    pub fn build(self) -> (HashMap<NodeId, Node>, Vec<Edge>) {
        (self.nodes, self.edges)
    }

    /// Get the number of nodes in the graph
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Get the number of edges in the graph
    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }
}

impl Default for GraphBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_basic() {
        let mut builder = GraphBuilder::new();

        let input1 = builder.add_input("input1");
        let input2 = builder.add_input("input2");
        let add_node = builder.add_add();

        builder
            .add_edge(input1, add_node, 0)
            .add_edge(input2, add_node, 1);

        let (nodes, edges) = builder.build();

        assert_eq!(nodes.len(), 3);
        assert_eq!(edges.len(), 2);
        assert_eq!(input1, 0);
        assert_eq!(input2, 1);
        assert_eq!(add_node, 2);
    }

    #[test]
    fn test_builder_fluent_api() {
        let mut builder = GraphBuilder::new();

        let input1 = builder.add_input("input1");
        let input2 = builder.add_input("input2");
        let mult_node = builder.add_multiply();

        builder.add_edges_from(mult_node, &[(input1, 0), (input2, 1)]);

        let (nodes, edges) = builder.build();

        assert_eq!(nodes.len(), 3);
        assert_eq!(edges.len(), 2);
    }
}
