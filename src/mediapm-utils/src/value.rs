//! Two-layer carriers for document-config field presence and default origin.
//!
//! Document config has two facts that must not collapse into one type:
//! - whether the source stated a field at all (`Raw`), and
//! - whether the effective runtime value came from a default or an explicit
//!   statement (`Resolved`).
//!
//! `Raw<T>` is the wire/parse layer. `Missing` means the field was absent.
//! `Stated(T)` means the field was present, including an explicit `null` for a
//! nullable field (`Raw<Option<U>>::Stated(None)`) and an explicit empty string
//! (`Raw<String>::Stated(String::new())`). Absence is never encoded as `null`
//! or as an empty string.
//!
//! `Resolved<T>` is the runtime layer. It always carries the effective value
//! and records origin: `Default(T)` when the value came from a typed default,
//! `Explicit(T)` when the source stated it. Boundary code resolves `Raw` into
//! `Resolved` and maps `Resolved` back to `Raw` for user-document saves.
//! Generated/materialized documents explicitize defaults with
//! [`Resolved::into_explicit`].
//!
//! # Serde
//!
//! `Raw<T>` deserializes a present value as `Stated(T)` and is absent only
//! through [`Default`] (`Missing`). Use it on fields as:
//!
//! ```ignore
//! #[serde(default, skip_serializing_if = "mediapm_utils::value::Raw::is_missing")]
//! pub field: mediapm_utils::value::Raw<u32>,
//! ```
//!
//! `Raw::Missing` serializes as JSON `null` only as a defensive fallback;
//! field-level `skip_serializing_if` is the normal contract so missing stays
//! absent rather than becoming an explicit null.

use std::fmt;

/// Wire/parse presence for a document-config field.
///
/// `Missing` means the field was not stated. `Stated(T)` means it was stated,
/// even when the stated value equals the current default, is `null` for a
/// nullable field, or is an empty string.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Raw<T> {
    /// The field was absent from the source document.
    #[default]
    Missing,
    /// The field was present in the source document.
    Stated(T),
}

impl<T: fmt::Debug> fmt::Debug for Raw<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("Missing"),
            Self::Stated(value) => f.debug_tuple("Stated").field(value).finish(),
        }
    }
}

impl<T> Raw<T> {
    /// Returns `true` when the field was absent.
    #[must_use]
    pub const fn is_missing(&self) -> bool {
        matches!(self, Self::Missing)
    }

    /// Returns `true` when the field was stated.
    #[must_use]
    pub const fn is_stated(&self) -> bool {
        matches!(self, Self::Stated(_))
    }

    /// Returns the stated value, if present.
    #[must_use]
    pub const fn as_stated(&self) -> Option<&T> {
        match self {
            Self::Missing => None,
            Self::Stated(value) => Some(value),
        }
    }

    /// Returns the mutable stated value, if present.
    #[must_use]
    pub fn as_stated_mut(&mut self) -> Option<&mut T> {
        match self {
            Self::Missing => None,
            Self::Stated(value) => Some(value),
        }
    }

    /// Returns the stated value, consuming `self`.
    #[must_use]
    pub fn into_stated(self) -> Option<T> {
        match self {
            Self::Missing => None,
            Self::Stated(value) => Some(value),
        }
    }

    /// Maps a stated value while preserving absence.
    #[must_use]
    pub fn map_stated<U>(self, f: impl FnOnce(T) -> U) -> Raw<U> {
        match self {
            Self::Missing => Raw::Missing,
            Self::Stated(value) => Raw::Stated(f(value)),
        }
    }

    /// Maps a stated value through a fallible operation while preserving absence.
    ///
    /// # Errors
    ///
    /// Returns the error produced by `f` when the value is stated.
    pub fn try_map_stated<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<Raw<U>, E> {
        match self {
            Self::Missing => Ok(Raw::Missing),
            Self::Stated(value) => f(value).map(Raw::Stated),
        }
    }

    /// Resolves presence into an effective value with origin.
    ///
    /// An absent field becomes [`Resolved::Default`] with the value produced by
    /// `default`. A stated field becomes [`Resolved::Explicit`] with its stated
    /// value, even when that value equals the default.
    #[must_use]
    pub fn resolve(self, default: impl FnOnce() -> T) -> Resolved<T> {
        match self {
            Self::Missing => Resolved::Default(default()),
            Self::Stated(value) => Resolved::Explicit(value),
        }
    }

    /// Resolves presence into an effective value, parsing or validating a
    /// stated value before accepting it.
    ///
    /// An absent field becomes [`Resolved::Default`] with the value produced by
    /// `default`. A stated field is parsed by `parse`; on success it becomes
    /// [`Resolved::Explicit`].
    ///
    /// # Errors
    ///
    /// Returns the error produced by `parse` when the field is stated and the
    /// stated value is invalid.
    pub fn resolve_with<U, E>(
        self,
        parse: impl FnOnce(T) -> Result<U, E>,
        default: impl FnOnce() -> U,
    ) -> Result<Resolved<U>, E> {
        match self {
            Self::Missing => Ok(Resolved::Default(default())),
            Self::Stated(value) => parse(value).map(Resolved::Explicit),
        }
    }
}

impl<T> From<Resolved<T>> for Raw<T> {
    fn from(value: Resolved<T>) -> Self {
        match value {
            Resolved::Default(_) => Self::Missing,
            Resolved::Explicit(value) => Self::Stated(value),
        }
    }
}

impl<T: serde::Serialize> serde::Serialize for Raw<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Stated(value) => value.serialize(serializer),
            // Field-level `skip_serializing_if = "Raw::is_missing"` is the
            // normal path. Serializing as `None` keeps direct serialization
            // from silently inventing an explicit value.
            Self::Missing => serializer.serialize_none(),
        }
    }
}

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Raw<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        T::deserialize(deserializer).map(Self::Stated)
    }
}

/// Effective runtime value plus whether it came from a default or an explicit
/// source statement.
///
/// Both variants carry the actual value. `Default(T)` means the source omitted
/// the field and the typed default was applied. `Explicit(T)` means the source
/// stated the field, even when the stated value equals the default.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Resolved<T> {
    /// The value was filled from a typed default because the source omitted it.
    Default(T),
    /// The value was stated explicitly by the source.
    Explicit(T),
}

impl<T: fmt::Debug> fmt::Debug for Resolved<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default(value) => f.debug_tuple("Default").field(value).finish(),
            Self::Explicit(value) => f.debug_tuple("Explicit").field(value).finish(),
        }
    }
}

impl<T> Resolved<T> {
    /// Wraps an explicitly stated value.
    #[must_use]
    pub const fn explicit(value: T) -> Self {
        Self::Explicit(value)
    }

    /// Wraps a defaulted value.
    #[must_use]
    pub const fn defaulted(value: T) -> Self {
        Self::Default(value)
    }

    /// Returns `true` when the value came from a typed default.
    #[must_use]
    pub const fn is_default(&self) -> bool {
        matches!(self, Self::Default(_))
    }

    /// Returns `true` when the value was stated explicitly.
    #[must_use]
    pub const fn is_explicit(&self) -> bool {
        matches!(self, Self::Explicit(_))
    }

    /// Returns the effective value regardless of origin.
    #[must_use]
    pub const fn value(&self) -> &T {
        match self {
            Self::Default(value) | Self::Explicit(value) => value,
        }
    }

    /// Returns the mutable effective value, promoting a default to explicit.
    ///
    /// Mutable access means the value is no longer an untouched default, so a
    /// `Default` is promoted to `Explicit` before the mutable reference is
    /// returned. Reads ([`Self::value`], [`Self::is_default`]) are unchanged.
    #[must_use]
    pub fn value_mut(&mut self) -> &mut T {
        if matches!(self, Self::Default(_)) {
            // Promote in place. Moving the inner `T` out requires reading
            // `self` before writing the promoted variant back; the read and
            // write are paired and the moved-out `T` is stored in the new
            // variant, so it is not dropped twice.
            //
            // SAFETY: `self` is a valid, aligned, initialized `Resolved<T>`.
            // The old value is read once, its `T` is moved into the new
            // `Explicit` variant, and that variant is written back before this
            // function returns or panics.
            unsafe {
                let ptr: *mut Self = self;
                let old = std::ptr::read(ptr);
                let value = match old {
                    Self::Default(v) | Self::Explicit(v) => v,
                };
                std::ptr::write(ptr, Self::Explicit(value));
            }
        }
        match self {
            Self::Explicit(value) => value,
            Self::Default(_) => unreachable!("default was promoted to explicit"),
        }
    }

    /// Consumes `self` and returns the effective value.
    #[must_use]
    pub fn into_value(self) -> T {
        match self {
            Self::Default(value) | Self::Explicit(value) => value,
        }
    }

    /// Returns the explicit value, if this was explicitly stated.
    #[must_use]
    pub const fn as_explicit(&self) -> Option<&T> {
        match self {
            Self::Default(_) => None,
            Self::Explicit(value) => Some(value),
        }
    }

    /// Marks this value as explicit while keeping its effective value.
    ///
    /// Use this for generated/materialized documents that must record every
    /// effective value.
    #[must_use]
    pub fn into_explicit(self) -> Self {
        Self::Explicit(self.into_value())
    }

    /// Materializes this value as explicit.
    ///
    /// This is the same operation as [`Self::into_explicit`] with a name that
    /// reads clearly at generated-document boundaries.
    #[must_use]
    pub fn materialized(self) -> Self {
        self.into_explicit()
    }

    /// Maps the effective value while preserving origin.
    #[must_use]
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Resolved<U> {
        match self {
            Self::Default(value) => Resolved::Default(f(value)),
            Self::Explicit(value) => Resolved::Explicit(f(value)),
        }
    }

    /// Maps the effective value through a fallible operation while preserving
    /// origin.
    ///
    /// # Errors
    ///
    /// Returns the error produced by `f`.
    pub fn try_map<U, E>(self, f: impl FnOnce(T) -> Result<U, E>) -> Result<Resolved<U>, E> {
        match self {
            Self::Default(value) => f(value).map(Resolved::Default),
            Self::Explicit(value) => f(value).map(Resolved::Explicit),
        }
    }

    /// Converts to the wire/parse presence layer for user-document saves.
    ///
    /// `Default` becomes `Missing` so a defaulted field stays omitted.
    /// `Explicit` becomes `Stated` so an explicit field stays explicit, even
    /// when it equals the current default.
    #[must_use]
    pub fn into_raw(self) -> Raw<T> {
        Raw::from(self)
    }
}

impl<T: Default> Resolved<T> {
    /// Resolves an absent raw value to the type's default and preserves an
    /// explicit raw value.
    #[must_use]
    pub fn from_raw_or_type_default(raw: Raw<T>) -> Self {
        raw.resolve(T::default)
    }
}

impl<T: serde::Serialize> serde::Serialize for Resolved<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.value().serialize(serializer)
    }
}

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Resolved<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        T::deserialize(deserializer).map(Self::Explicit)
    }
}

/// Rejects an empty or whitespace-only string used as a required path/value.
///
/// Empty strings are not a sentinel for "missing" or "use default". A field
/// that accepts a path or other required string must reject an explicit empty
/// string at parse/validation time.
///
/// # Errors
///
/// Returns [`RawParseError::EmptyString`] when `value` is empty or contains
/// only whitespace.
pub fn reject_empty_required_string(
    field: impl Into<String>,
    value: String,
) -> Result<String, RawParseError> {
    if value.trim().is_empty() {
        return Err(RawParseError::EmptyString { field: field.into() });
    }
    Ok(value)
}

/// Validation/parsing errors for raw config values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawParseError {
    /// A required string field was explicitly set to an empty/whitespace value.
    EmptyString {
        /// The field or path label being validated.
        field: String,
    },
}

impl fmt::Display for RawParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyString { field } => {
                write!(f, "{field} must not be empty; omit the field to use the default")
            }
        }
    }
}

impl std::error::Error for RawParseError {}

#[cfg(test)]
mod tests {
    use super::{Raw, RawParseError, Resolved, reject_empty_required_string};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
    struct RawU32Doc {
        #[serde(default, skip_serializing_if = "Raw::is_missing")]
        field: Raw<u32>,
    }

    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
    struct RawOptU32Doc {
        #[serde(default, skip_serializing_if = "Raw::is_missing")]
        field: Raw<Option<u32>>,
    }

    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
    struct RawStringDoc {
        #[serde(default, skip_serializing_if = "Raw::is_missing")]
        field: Raw<String>,
    }

    #[test]
    fn missing_round_trips_through_field_serde() {
        let doc: RawU32Doc = serde_json::from_str("{}").expect("deserialize missing");
        assert_eq!(doc.field, Raw::Missing);

        let json = serde_json::to_value(&doc).expect("serialize missing");
        assert_eq!(json, serde_json::json!({}));
    }

    #[test]
    fn stated_round_trips_through_field_serde() {
        let doc: RawU32Doc = serde_json::from_str("{\"field\": 7}").expect("deserialize stated");
        assert_eq!(doc.field, Raw::Stated(7));

        let json = serde_json::to_value(&doc).expect("serialize stated");
        assert_eq!(json, serde_json::json!({"field": 7}));
    }

    #[test]
    fn explicit_equal_to_default_stays_stated() {
        let default_value = 5_u32;
        let raw: Raw<u32> = serde_json::from_str("5").expect("deserialize explicit");
        let resolved = raw.resolve(|| default_value);
        assert_eq!(resolved, Resolved::Explicit(5));

        let round_tripped = resolved.into_raw();
        assert_eq!(round_tripped, Raw::Stated(5));
        let json = serde_json::to_value(RawU32Doc { field: round_tripped }).expect("serialize");
        assert_eq!(json, serde_json::json!({"field": 5}));
    }

    #[test]
    fn defaulted_value_omits_when_serialized_as_raw() {
        let resolved: Resolved<u32> = Raw::Missing.resolve(|| 5);
        assert_eq!(resolved, Resolved::Default(5));
        let json =
            serde_json::to_value(RawU32Doc { field: resolved.into_raw() }).expect("serialize");
        assert_eq!(json, serde_json::json!({}));
    }

    #[test]
    fn explicit_null_is_stated_none_not_missing_for_nullable_field() {
        let doc: RawOptU32Doc =
            serde_json::from_str("{\"field\": null}").expect("deserialize explicit null");
        assert_eq!(doc.field, Raw::Stated(None));
        assert!(!doc.field.is_missing());

        let json = serde_json::to_value(&doc).expect("serialize explicit null");
        assert_eq!(json, serde_json::json!({"field": null}));
    }

    #[test]
    fn absent_nullable_field_is_missing_not_stated_none() {
        let doc: RawOptU32Doc = serde_json::from_str("{}").expect("deserialize absent");
        assert_eq!(doc.field, Raw::Missing);
    }

    #[test]
    fn empty_string_is_stated_not_missing() {
        let doc: RawStringDoc =
            serde_json::from_str("{\"field\": \"\"}").expect("deserialize empty string");
        assert_eq!(doc.field, Raw::Stated(String::new()));
        assert!(!doc.field.is_missing());
    }

    #[test]
    fn resolve_maps_missing_to_default_and_stated_to_explicit() {
        let missing: Raw<u32> = Raw::Missing;
        let stated: Raw<u32> = Raw::Stated(9);

        let resolved_missing = missing.resolve(|| 1);
        let resolved_stated = stated.resolve(|| 1);

        assert_eq!(resolved_missing, Resolved::Default(1));
        assert!(resolved_missing.is_default());
        assert!(!resolved_missing.is_explicit());
        assert_eq!(resolved_missing.value(), &1);

        assert_eq!(resolved_stated, Resolved::Explicit(9));
        assert!(resolved_stated.is_explicit());
        assert!(!resolved_stated.is_default());
        assert_eq!(resolved_stated.value(), &9);
    }

    #[test]
    fn resolve_with_validates_stated_and_defaults_missing() {
        let missing: Raw<String> = Raw::Missing;
        let stated_empty: Raw<String> = Raw::Stated(String::new());
        let stated_value: Raw<String> = Raw::Stated("x".to_owned());

        let resolved_missing = missing
            .resolve_with(
                |value| reject_empty_required_string("field", value),
                || "default".to_owned(),
            )
            .expect("missing uses default");
        assert_eq!(resolved_missing, Resolved::Default("default".to_owned()));

        let err = stated_empty
            .resolve_with(
                |value| reject_empty_required_string("field", value),
                || "default".to_owned(),
            )
            .expect_err("empty stated value must fail");
        assert_eq!(err, RawParseError::EmptyString { field: "field".to_owned() });

        let resolved_stated = stated_value
            .resolve_with(
                |value| reject_empty_required_string("field", value),
                || "default".to_owned(),
            )
            .expect("non-empty stated value");
        assert_eq!(resolved_stated, Resolved::Explicit("x".to_owned()));
    }

    #[test]
    fn value_mut_promotes_default_to_explicit() {
        let mut resolved: Resolved<Vec<u32>> = Raw::Missing.resolve(Vec::new);
        assert!(resolved.is_default());

        resolved.value_mut().push(1);

        assert!(resolved.is_explicit());
        assert_eq!(resolved.value(), &vec![1]);
    }

    #[test]
    fn value_mut_keeps_explicit_and_promoted_default_becomes_stated() {
        let mut explicit: Resolved<u32> = Resolved::Explicit(1);
        *explicit.value_mut() = 2;
        assert!(explicit.is_explicit());
        assert_eq!(explicit.into_raw(), Raw::Stated(2));

        let mut defaulted: Resolved<u32> = Raw::Missing.resolve(|| 1);
        *defaulted.value_mut() = 2;
        assert!(defaulted.is_explicit());
        assert_eq!(defaulted.into_raw(), Raw::Stated(2));
    }

    #[test]
    fn materialize_makes_default_explicit() {
        let resolved = Resolved::Default(3_u32);
        let materialized = resolved.materialized();
        assert_eq!(materialized, Resolved::Explicit(3));
        assert_eq!(materialized.into_raw(), Raw::Stated(3));
    }

    #[test]
    fn into_explicit_preserves_explicit_value() {
        let resolved = Resolved::Explicit(4_u32);
        assert_eq!(resolved.into_explicit(), Resolved::Explicit(4));
    }

    #[test]
    fn reject_empty_required_string_rejects_whitespace() {
        let err = reject_empty_required_string("paths.cas_store_dir", "   ".to_owned())
            .expect_err("whitespace-only string must be rejected");
        assert_eq!(
            err.to_string(),
            "paths.cas_store_dir must not be empty; omit the field to use the default"
        );
    }

    #[test]
    fn raw_try_map_stated_preserves_missing() {
        let missing: Raw<u32> = Raw::Missing;
        let mapped = missing
            .try_map_stated(|value| reject_empty_required_string("n", value.to_string()))
            .expect("missing maps without parsing");
        assert_eq!(mapped, Raw::<String>::Missing);
    }

    #[test]
    fn resolved_map_preserves_origin() {
        let defaulted = Resolved::Default(2_u32).map(|value| value + 1);
        let explicit = Resolved::Explicit(2_u32).map(|value| value + 1);
        assert_eq!(defaulted, Resolved::Default(3));
        assert_eq!(explicit, Resolved::Explicit(3));
    }

    #[test]
    fn value_namespace_alias_is_reachable() {
        let missing: crate::Value::Raw<u32> = crate::Value::Raw::Missing;
        let resolved: crate::Value::Resolved<u32> = missing.resolve(|| 1);
        assert_eq!(resolved, crate::Value::Resolved::Default(1));
    }
}
