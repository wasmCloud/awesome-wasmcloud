//! OpenBao / Vault KV v2 source. The host supplies the verified owner;
//! a workload's replica name or catalog key can never select another owner.
pub mod api;
#[cfg(target_family = "wasm")]
mod plugin;
