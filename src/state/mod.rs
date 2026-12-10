//! Shared request state: live backend set + per-request guards.
//!
//! `Registry` is the only mutable global: written by discovery watchers,
//! read on every request by policies. `Guard` pairs with it for RAII
//! inflight accounting. See `registry.rs` for the mechanics.

pub mod registry;

pub use registry::{BackendState, Guard, Registry, SharedRegistry};
