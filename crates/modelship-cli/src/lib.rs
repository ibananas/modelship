//! Fresh CLI v1 parsing and IPC client boundary.
//!
//! The v1 client talks only to the daemon IPC socket and never opens the
//! Registry directly.

pub mod v1;
