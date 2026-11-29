//! Result alias shared by example-support helpers.

/// Result type used by examples and their shared helpers.
pub type ExampleResult<T> = Result<T, Box<dyn std::error::Error>>;
