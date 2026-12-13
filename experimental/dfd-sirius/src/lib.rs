pub mod pb {
    tonic::include_proto!("sirius.worker.v1");
}

pub mod cohort;
pub mod compile;
pub mod planner;
pub mod server;

pub const VERSION: u32 = 1;
pub const WORLD: usize = 4;
pub const MAX_MESSAGE: usize = 1024 * 1024;
pub const MAX_RESULT: usize = 64 * 1024 * 1024;
