pub use crate::observation::entity::recent_trade::recent_trade::ReconcileReport;
use std::path::PathBuf;

pub struct Command {
    pub symbol: String,
    pub before_id: String,
    pub after_id: String,
    pub recent_json: PathBuf,
    pub segments: Vec<PathBuf>,
}
