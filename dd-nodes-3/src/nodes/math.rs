//! Mathematical operation node types

use crate::graph::{NodeCompute, NodeId};

/// Addition operation node: output = input1 + input2
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AdditionNode;

impl AdditionNode {
    pub fn new() -> Self {
        Self
    }
}

impl NodeCompute for AdditionNode {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        input2.map(|val2| input1 + val2)
    }

    fn node_type_name(&self) -> &'static str {
        "Add"
    }
}

/// Subtraction operation node: output = input1 - input2
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SubtractionNode;

impl SubtractionNode {
    pub fn new() -> Self {
        Self
    }
}

impl NodeCompute for SubtractionNode {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        input2.map(|val2| input1 - val2)
    }

    fn node_type_name(&self) -> &'static str {
        "Subtract"
    }
}

/// Multiplication operation node: output = input1 * input2
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MultiplicationNode;

impl MultiplicationNode {
    pub fn new() -> Self {
        Self
    }
}

impl NodeCompute for MultiplicationNode {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        input2.map(|val2| input1 * val2)
    }

    fn node_type_name(&self) -> &'static str {
        "Multiply"
    }
}

/// Division operation node: output = input1 / input2 (with zero-division protection)
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DivisionNode {
    pub node_id: NodeId,
}

impl DivisionNode {
    pub fn new(node_id: NodeId) -> Self {
        Self { node_id }
    }
}

impl NodeCompute for DivisionNode {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        input2.and_then(|val2| {
            if val2 != 0 {
                Some(input1 / val2)
            } else {
                // Protect against division by zero
                println!(
                    "Warning: Division by zero in node {}, returning 0",
                    self.node_id
                );
                Some(0)
            }
        })
    }

    fn node_type_name(&self) -> &'static str {
        "Divide"
    }
}

/// Power operation node: output = input1 ^ input2
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PowerNode;

impl PowerNode {
    pub fn new() -> Self {
        Self
    }
}

impl NodeCompute for PowerNode {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        input2.and_then(|val2| {
            if val2 < 0 {
                // We don't support negative exponents for integers
                None
            } else if val2 == 0 {
                Some(1) // Any number to the power of 0 is 1
            } else {
                input1.checked_pow(val2 as u32) // Use checked_pow to prevent overflow
            }
        })
    }

    fn node_type_name(&self) -> &'static str {
        "Power"
    }
}
