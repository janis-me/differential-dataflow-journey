use depends::{UpdateInput, derives::Value};

pub trait NumberLike {
    fn value(&self) -> i32;
}

/// A unit of data within a graph.
#[derive(Value, Default, Hash)]
pub struct NumberValueI32 {
    pub value: i32,
}

#[derive(Value, Default, Hash)]
pub struct NumberValueI8 {
    pub value: i8,
}

impl NumberValueI32 {
    pub fn new(value: i32) -> Self {
        Self { value }
    }
}

impl NumberValueI8 {
    pub fn new(value: i8) -> Self {
        Self { value }
    }
}

impl NumberLike for NumberValueI32 {
    fn value(&self) -> i32 {
        self.value
    }
}

impl NumberLike for NumberValueI8 {
    fn value(&self) -> i32 {
        self.value as i32
    }
}

// By implementing UpdateInput, we can change the value of this node from
// outside of the graph.
impl UpdateInput for NumberValueI32 {
    type Update = i32;

    fn update_mut(&mut self, update: Self::Update) {
        self.value = update;
    }
}

impl UpdateInput for NumberValueI8 {
    type Update = i8;

    fn update_mut(&mut self, update: Self::Update) {
        self.value = update;
    }
}
