use depends::{DepRef2, DepRef3, UpdateDerived, derives::Operation, error::EarlyExit};

use crate::internal::{NumberLike, NumberValueI32, Vector, VectorLike, VectorValueF32};

#[derive(Operation)]
pub struct Add;

impl<A: NumberLike, B: NumberLike> UpdateDerived<DepRef2<'_, A, B>, Add> for NumberValueI32 {
    fn update(&mut self, value: DepRef2<'_, A, B>) -> Result<(), EarlyExit> {
        self.value = value.0.data().value() + value.1.data().value();
        Ok(())
    }
}

impl<A: NumberLike, B: NumberLike, C: NumberLike> UpdateDerived<DepRef3<'_, A, B, C>, Add>
    for NumberValueI32
{
    fn update(&mut self, value: DepRef3<'_, A, B, C>) -> Result<(), EarlyExit> {
        self.value = value.0.data().value() + value.1.data().value() + value.2.data().value();
        Ok(())
    }
}

impl<A: VectorLike, B: NumberLike> UpdateDerived<DepRef2<'_, A, B>, Add> for VectorValueF32 {
    fn update(&mut self, value: DepRef2<'_, A, B>) -> Result<(), EarlyExit> {
        let vector = value.0.data().value::<f32>() as Vector<f32>; // convert i32 to f32
        let number = value.1.data();

        // Update the Add operation result or store it somewhere
        // This depends on what Add is supposed to represent
        Ok(())
    }
}
