//! Fresh CLI v1 domain and Registry contracts.
//!
//! This module is intentionally isolated from the legacy runtime. It does not
//! parse legacy task IDs or migrate legacy Registry databases.

pub mod config;
pub mod contract;
pub mod control;
pub mod domain;
pub mod ipc;
pub mod local;
pub mod pull;
pub mod registry;
pub mod remote_manifest;
pub mod request;
pub mod view;
