use crate::observation::entity::delivery_signal::delivery_signal::Mode;
use time::OffsetDateTime;

pub struct Command {
    pub mode: Mode,
    pub limit: usize,
    pub now: OffsetDateTime,
}
