//! The client against a server on the loopback. No test uses another network.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "a test fails with a panic"
)]

mod client;
mod conformance;
mod stream;
mod support;
