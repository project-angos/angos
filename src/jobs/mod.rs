//! The job-queue subsystem: [`store`] persists and claims durable jobs over the
//! shared object store, and [`runner`] drives one claimed job through its
//! handler.
//!
//! Domain handlers (cache fill, replication push) stay with their domains.

pub mod runner;
pub mod store;

pub use angos_extension_service::{JobState, Queue};
