//! Protect an HTTP endpoint using a credential supplied by the host broker.
mod auth;
#[cfg(target_family = "wasm")]
mod component;
