//! Node types organized by functionality

pub mod io;
pub mod math;

// Re-export all node types for convenience
pub use io::{InputNode, OutputNode};
pub use math::{AdditionNode, DivisionNode, MultiplicationNode, PowerNode, SubtractionNode};
