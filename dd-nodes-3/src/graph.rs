/// Unique identifier for nodes in the graph
pub type NodeId = u32;

/// Trait for all node types to implement computation behavior
pub trait NodeCompute {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64>;
    fn requires_two_inputs(&self) -> bool;
    fn node_type_name(&self) -> &'static str;
}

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

    fn requires_two_inputs(&self) -> bool {
        false
    }

    fn node_type_name(&self) -> &'static str {
        "Input"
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

    fn requires_two_inputs(&self) -> bool {
        false
    }

    fn node_type_name(&self) -> &'static str {
        "Output"
    }
}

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

    fn requires_two_inputs(&self) -> bool {
        true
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

    fn requires_two_inputs(&self) -> bool {
        true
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

    fn requires_two_inputs(&self) -> bool {
        true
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

    fn requires_two_inputs(&self) -> bool {
        true
    }

    fn node_type_name(&self) -> &'static str {
        "Divide"
    }
}

/// Represents the different types of operations a node can perform
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum NodeType {
    Input(InputNode),
    Output(OutputNode),
    Add(AdditionNode),
    Subtract(SubtractionNode),
    Multiply(MultiplicationNode),
    Divide(DivisionNode),
}

impl NodeType {
    /// Get the computation trait object for this node type
    pub fn as_compute(&self) -> &dyn NodeCompute {
        match self {
            NodeType::Input(node) => node,
            NodeType::Output(node) => node,
            NodeType::Add(node) => node,
            NodeType::Subtract(node) => node,
            NodeType::Multiply(node) => node,
            NodeType::Divide(node) => node,
        }
    }
}

/// Represents a node in the computation graph
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Node {
    pub id: NodeId,
    pub node_type: NodeType,
}

/// Represents an edge connecting two nodes in the graph
/// The edge carries data from source node to destination node
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Edge {
    pub from: NodeId,
    pub to: NodeId,
    /// Input slot on the destination node (0 for first input, 1 for second input, etc.)
    pub input_slot: u8,
}

/// Represents a value flowing through the graph at a specific time
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeValue {
    pub node_id: NodeId,
    pub value: i64,
    /// Timestamp when this value was computed
    pub timestamp: u64,
}

/// Represents an input change event in the graph
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InputEvent {
    pub node_id: NodeId,
    pub new_value: i64,
    pub timestamp: u64,
}

impl Node {
    /// Creates a new node with the given ID and type
    pub fn new(id: NodeId, node_type: NodeType) -> Self {
        Node { id, node_type }
    }

    /// Creates a new input node
    pub fn new_input(id: NodeId, name: String) -> Self {
        Node {
            id,
            node_type: NodeType::Input(InputNode::new(name)),
        }
    }

    /// Creates a new output node
    pub fn new_output(id: NodeId) -> Self {
        Node {
            id,
            node_type: NodeType::Output(OutputNode::new()),
        }
    }

    /// Creates a new addition node
    pub fn new_add(id: NodeId) -> Self {
        Node {
            id,
            node_type: NodeType::Add(AdditionNode::new()),
        }
    }

    /// Creates a new subtraction node
    pub fn new_subtract(id: NodeId) -> Self {
        Node {
            id,
            node_type: NodeType::Subtract(SubtractionNode::new()),
        }
    }

    /// Creates a new multiplication node
    pub fn new_multiply(id: NodeId) -> Self {
        Node {
            id,
            node_type: NodeType::Multiply(MultiplicationNode::new()),
        }
    }

    /// Creates a new division node
    pub fn new_divide(id: NodeId) -> Self {
        Node {
            id,
            node_type: NodeType::Divide(DivisionNode::new(id)),
        }
    }

    /// Determines if this node requires two inputs for computation
    pub fn requires_two_inputs(&self) -> bool {
        self.node_type.as_compute().requires_two_inputs()
    }

    /// Performs the computation for this node given input values
    pub fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        self.node_type.as_compute().compute(input1, input2)
    }

    /// Get the type name for this node
    pub fn type_name(&self) -> &'static str {
        self.node_type.as_compute().node_type_name()
    }
}

impl InputEvent {
    /// Creates a new input event
    pub fn new(node_id: NodeId, new_value: i64, timestamp: u64) -> Self {
        InputEvent {
            node_id,
            new_value,
            timestamp,
        }
    }
}

impl NodeValue {
    /// Creates a new node value
    pub fn new(node_id: NodeId, value: i64, timestamp: u64) -> Self {
        NodeValue {
            node_id,
            value,
            timestamp,
        }
    }
}

impl Edge {
    /// Creates a new edge
    pub fn new(from: NodeId, to: NodeId, input_slot: u8) -> Self {
        Edge {
            from,
            to,
            input_slot,
        }
    }
}
