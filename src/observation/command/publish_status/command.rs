pub use crate::observation::entity::delivery_signal::delivery_signal::SourceGeneration;
pub use crate::observation::entity::subscription::watermark::{
    Binding, Instrument, State, StatusInput,
};
pub struct Command {
    pub input: StatusInput,
}
