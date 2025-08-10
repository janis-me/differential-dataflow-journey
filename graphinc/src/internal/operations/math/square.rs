use depends::{DepRef, UpdateDerived, derives::Operation, error::EarlyExit};

use crate::internal::{NumberLike, NumberValueI32};

#[derive(Operation)]
pub struct Square;

impl<A: NumberLike> UpdateDerived<DepRef<'_, A>, Square> for NumberValueI32 {
    fn update(&mut self, value: DepRef<'_, A>) -> Result<(), EarlyExit> {
        self.value = value.data().value().pow(2);
        Ok(())
    }
}
