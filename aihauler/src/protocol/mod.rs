#[allow(clippy::result_large_err)]
pub mod pb {
    tonic::include_proto!("tl.aihauler.v1");
}

use tonic::Status;
use tonic::metadata::MetadataValue;

use crate::codec::MsgStatus;
use crate::common::Error;

pub const HDR_ERR_KIND: &str = "x-aihauler-err";
pub const HDR_LEADER_ADDR: &str = "x-aihauler-leader";
pub const HDR_ROUTE_EPOCH: &str = "x-aihauler-epoch";

pub fn msg_status_from_proto(v: i32) -> MsgStatus {
    match pb::MsgStatusProto::try_from(v).unwrap_or(pb::MsgStatusProto::MsgStatusNormal) {
        pb::MsgStatusProto::MsgStatusDead => MsgStatus::Dead,
        pb::MsgStatusProto::MsgStatusTrans => MsgStatus::Trans,
        _ => MsgStatus::Normal,
    }
}

pub fn msg_status_to_proto(s: MsgStatus) -> i32 {
    match s {
        MsgStatus::Normal => pb::MsgStatusProto::MsgStatusNormal as i32,
        MsgStatus::Dead => pb::MsgStatusProto::MsgStatusDead as i32,
        MsgStatus::Trans => pb::MsgStatusProto::MsgStatusTrans as i32,
    }
}

/// Map domain `Error` to gRPC `Status` with structured redirect/backpressure trailers.
pub fn err_to_status(err: Error) -> Status {
    match err {
        Error::InvalidArgument(m) => Status::invalid_argument(m),
        Error::AlreadyExists(m) => Status::already_exists(m),
        Error::NotFound(m) => Status::not_found(m),
        Error::PermissionDenied(m) => Status::permission_denied(m),
        Error::WriteStall(m) => {
            let mut st = Status::resource_exhausted(m);
            st.metadata_mut()
                .insert(HDR_ERR_KIND, MetadataValue::from_static("write-stall"));
            st
        }
        Error::NotLeader { leader_id: _, leader_addr, route_epoch, .. } => {
            let mut st = Status::failed_precondition("not leader");
            st.metadata_mut()
                .insert(HDR_ERR_KIND, MetadataValue::from_static("not-leader"));
            if let Some(addr) = leader_addr
                && let Ok(val) = MetadataValue::try_from(addr)
            {
                st.metadata_mut().insert(HDR_LEADER_ADDR, val);
            }
            if let Ok(val) = MetadataValue::try_from(route_epoch.to_string()) {
                st.metadata_mut().insert(HDR_ROUTE_EPOCH, val);
            }
            st
        }
        Error::Unavailable(m) => Status::unavailable(m),
        Error::Storage(m) | Error::Protocol(m) | Error::Internal(m) => Status::internal(m),
        Error::Io(e) => Status::internal(e.to_string()),
    }
}
