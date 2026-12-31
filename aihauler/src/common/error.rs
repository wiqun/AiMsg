use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("not leader (group={group_id}, leader={leader_id:?}, addr={leader_addr:?}, epoch={route_epoch})")]
    NotLeader {
        group_id: u32,
        leader_id: Option<u64>,
        leader_addr: Option<String>,
        route_epoch: u64,
    },

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("write stall: {0}")]
    WriteStall(String),

    #[error("unavailable: {0}")]
    Unavailable(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

impl From<aidb::Error> for Error {
    fn from(err: aidb::Error) -> Self {
        let msg = err.to_string();
        if msg.contains("TryAgain") || msg.contains("stall") || msg.contains("Busy") {
            Self::WriteStall(msg)
        } else {
            Self::Storage(msg)
        }
    }
}
