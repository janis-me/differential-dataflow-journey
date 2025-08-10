use depends::{UpdateInput, derives::Value};
use std::hash::{Hash, Hasher};

#[derive(Clone, Debug)]
pub struct Vector2<T> {
    pub x: T,
    pub y: T,
}

#[derive(Clone, Debug)]
pub struct Vector3<T> {
    pub x: T,
    pub y: T,
    pub z: T,
}

#[derive(Clone, Debug)]
pub enum Vector<T> {
    Vector2(Vector2<T>),
    Vector3(Vector3<T>),
}

impl<T: Default> Default for Vector<T> {
    fn default() -> Self {
        Vector::Vector3(Vector3 {
            x: T::default(),
            y: T::default(),
            z: T::default(),
        })
    }
}

impl<T: Hash> Hash for Vector<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Vector::Vector2(v) => {
                0u8.hash(state);
                v.x.hash(state);
                v.y.hash(state);
            }
            Vector::Vector3(v) => {
                1u8.hash(state);
                v.x.hash(state);
                v.y.hash(state);
                v.z.hash(state);
            }
        }
    }
}

impl<T: Hash> Hash for Vector2<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.x.hash(state);
        self.y.hash(state);
    }
}

impl<T: Hash> Hash for Vector3<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.x.hash(state);
        self.y.hash(state);
        self.z.hash(state);
    }
}

pub trait VectorLike {
    fn value<T, U>(&self) -> Vector<T>
    where
        U: Into<T>,
        Self: AsRef<Vector<U>>;
}

#[derive(Value, Default, Hash)]
pub struct VectorValueI32 {
    pub value: Vector<i32>,
}

#[derive(Value, Default)]
pub struct VectorValueF32 {
    pub value: Vector<f32>,
}

impl Hash for VectorValueF32 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Convert f32 values to their bit representation for hashing
        match &self.value {
            Vector::Vector2(v) => {
                v.x.to_bits().hash(state);
                v.y.to_bits().hash(state);
            }
            Vector::Vector3(v) => {
                v.x.to_bits().hash(state);
                v.y.to_bits().hash(state);
                v.z.to_bits().hash(state);
            }
        }
    }
}

impl VectorLike for VectorValueI32 {
    fn value<T, U>(&self) -> Vector<T>
    where
        U: Into<T>,
        Self: AsRef<Vector<U>>,
    {
        // This approach requires implementing AsRef<Vector<U>> first
        let vector_ref = self.as_ref();
        match vector_ref {
            Vector::Vector2(v) => Vector::Vector2(Vector2 {
                x: v.x.into(),
                y: v.y.into(),
            }),
            Vector::Vector3(v) => Vector::Vector3(Vector3 {
                x: v.x.into(),
                y: v.y.into(),
                z: v.z.into(),
            }),
        }
    }
}

impl VectorLike for VectorValueI32 {
    fn value<T, U>(&self) -> Vector<T>
    where
        U: Into<T>,
        Self: AsRef<Vector<U>>,
    {
        // This approach requires implementing AsRef<Vector<U>> first
        let vector_ref = self.as_ref();
        match vector_ref {
            Vector::Vector2(v) => Vector::Vector2(Vector2 {
                x: v.x.into(),
                y: v.y.into(),
            }),
            Vector::Vector3(v) => Vector::Vector3(Vector3 {
                x: v.x.into(),
                y: v.y.into(),
                z: v.z.into(),
            }),
        }
    }
}

impl UpdateInput for VectorValueI32 {
    type Update = Vector<i32>;

    fn update_mut(&mut self, update: Self::Update) {
        self.value = update;
    }
}

impl UpdateInput for VectorValueF32 {
    type Update = Vector<f32>;

    fn update_mut(&mut self, update: Self::Update) {
        self.value = update;
    }
}
