//! Access decisions and content-use restrictions shared by every network lane.
//!
//! Decisions live in [`policy`]. Document TDM checks live in [`tdm_document`].
//! This module only declares those pieces and re-exports them.

mod policy;
mod tdm_document;

pub use policy::*;
pub(crate) use policy::{
    APPROVED_JSON_BODY_LIMIT, validate_network_policy, verify_approval_expiry,
};
