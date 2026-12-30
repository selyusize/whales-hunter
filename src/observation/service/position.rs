use crate::observation::entity::position::position::{PositionChange, PositionChangeKind};
use rust_decimal::Decimal;

pub fn classify(before: Decimal, after: Decimal) -> PositionChange {
    let (kind, closed_qty, opened_qty) = if before == after {
        (PositionChangeKind::Unchanged, Decimal::ZERO, Decimal::ZERO)
    } else if before.is_zero() {
        (PositionChangeKind::Opened, Decimal::ZERO, after.abs())
    } else if after.is_zero() {
        (PositionChangeKind::Closed, before.abs(), Decimal::ZERO)
    } else if before.is_sign_negative() != after.is_sign_negative() {
        (PositionChangeKind::Flipped, before.abs(), after.abs())
    } else if after.abs() > before.abs() {
        (
            PositionChangeKind::Increased,
            Decimal::ZERO,
            after.abs() - before.abs(),
        )
    } else {
        (
            PositionChangeKind::Reduced,
            before.abs() - after.abs(),
            Decimal::ZERO,
        )
    };
    PositionChange {
        kind,
        before_qty: before,
        after_qty: after,
        closed_qty,
        opened_qty,
    }
}
