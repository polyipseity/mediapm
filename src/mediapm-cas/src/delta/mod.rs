//! CAS codec layer for delta and object-wire encoding.
//!
//! Keeps payload representation isolated from storage orchestration: [`codec`]
//! owns patch production/application, [`patch`] wraps patch bytes and resolves
//! delta chains, and [`object`] handles `.diff` envelope framing. Files outside
//! `delta/versions/` must use versioned envelopes only through `delta::versions`
//! APIs, never `delta::versions::vX` imports.

pub(crate) mod codec;
#[cfg(test)]
pub(crate) mod measurement_gate;
pub(crate) mod object;
pub(crate) mod patch;
pub(crate) mod versions;
