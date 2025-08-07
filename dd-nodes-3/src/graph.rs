use dyn_clone::DynClone;

/// Unique identifier for nodes in the graph
pub type NodeId = u32;

/// Trait for all node types to implement computation behavior
pub trait NodeCompute: std::fmt::Debug + DynClone {
    fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64>;
    fn node_type_name(&self) -> &'static str;

    /// Number of required inputs for this node type
    fn input_count(&self) -> u8 {
        2 // Default to 2 inputs for most operations
    }

    /// Number of outputs for this node type
    fn output_count(&self) -> u8 {
        1 // Default to 1 output for most operations
    }
}

dyn_clone::clone_trait_object!(NodeCompute);

/// Type-erased node for storage in collections
pub type AnyNode = Box<dyn NodeCompute + Send + Sync>;

/// Represents a node in the computation graph
#[derive(Clone)]
pub struct Node {
    pub id: NodeId,
    pub compute: AnyNode,
}

impl Node {
    /// Creates a new node with the given ID and computation type
    pub fn new<T: NodeCompute + Send + Sync + 'static>(id: NodeId, compute: T) -> Self {
        Node {
            id,
            compute: Box::new(compute),
        }
    }

    /// Performs the computation for this node given input values
    pub fn compute(&self, input1: i64, input2: Option<i64>) -> Option<i64> {
        self.compute.compute(input1, input2)
    }

    /// Get the type name for this node
    pub fn type_name(&self) -> &'static str {
        self.compute.node_type_name()
    }

    /// Get the number of inputs this node expects
    pub fn input_count(&self) -> u8 {
        self.compute.input_count()
    }

    /// Get the number of outputs this node produces
    pub fn output_count(&self) -> u8 {
        self.compute.output_count()
    }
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
