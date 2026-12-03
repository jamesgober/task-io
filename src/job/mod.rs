//! Jobs: ids and failures; the job a handler sees and the handler registry
//! follow with the pool.

mod fail;
mod id;

pub use fail::Fail;
pub use id::{JobId, ParseJobIdError};
