//! Report of container-aware tag writes.

/// Describes how a tag write was adapted to the target container.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TagWriteReport {
    /// Tag names that were written as repeated container fields.
    pub repeated: Vec<String>,
    /// Tag names whose multiple values were joined into one container field.
    pub joined: Vec<String>,
    /// Tag names and reasons for values that could not be written.
    ///
    /// No current write path intentionally drops values; invalid payloads are
    /// rejected before writing. This remains empty unless a backend reports a
    /// lossy skip.
    pub dropped: Vec<(String, String)>,
}
