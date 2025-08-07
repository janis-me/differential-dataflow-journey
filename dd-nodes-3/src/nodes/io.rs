//! Input/Output node types for the computation graph

use crate::graph::NodeCompute;

/// Input node that provides initial values to the graph
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InputNode {
    pub name: String,
}

impl InputNode {
    pub fn new(name: String) -> Self {
        Self { name }
    }
}

impl NodeCompute for InputNode {
    fn compute(&self, input1: i64, _input2: Option<i64>) -> Option<i64> {
        Some(input1) // Input nodes just pass through their value
    }

    fn node_type_name(&self) -> &'static str {
        "Input"
    }

    fn input_count(&self) -> u8 {
        1 // Input nodes only need one input value
    }
}

/// Output node that collects final results
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OutputNode;

impl OutputNode {
    pub fn new() -> Self {
        Self
    }
}

impl NodeCompute for OutputNode {
    fn compute(&self, input1: i64, _input2: Option<i64>) -> Option<i64> {
        Some(input1) // Output nodes just pass through their input
    }

    fn node_type_name(&self) -> &'static str {
        "Output"
    }

    fn input_count(&self) -> u8 {
        1 // Output nodes only need one input
    }
}
