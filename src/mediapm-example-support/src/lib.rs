//! Shared invocation contract for mediapm examples.
//!
//! Examples parse [`ExampleArgs`] alongside their own flags, resolve
//! [`ExampleRoots`] from their own `CARGO_MANIFEST_DIR`, and parse credentials
//! commands with [`auth::AuthArgs`].

mod args;
pub mod auth;
mod error;
mod roots;
pub mod self_binary;

pub use args::ExampleArgs;
pub use error::ExampleResult;
pub use roots::{
    AUTH_FILE_ENV, CACHE_ROOT_ENV, ExampleRoots, OUTPUT_ROOT_ENV, resolve_example_auth_file,
};
pub use self_binary::{SELF_BINARY_DIR_ENV, install_self_binary_payloads};
