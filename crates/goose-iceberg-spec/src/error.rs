// Copyright 2026 GeeseLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Zero-`anyhow` structured error type for `goose-iceberg-spec`.

use std::fmt;

use crate::manifest::HistoryValidationError;

/// Broad semantic category of a [`SpecError`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SpecErrorKind {
    /// Malformed or spec-violating Iceberg table metadata JSON or state transition.
    InvalidMetadata,
    /// Invalid Iceberg schema, field definition, type promotion, or default literal.
    InvalidSchema,
    /// Malformed or inconsistent Avro manifest list or manifest file.
    InvalidManifest,
    /// Malformed or out-of-bounds Puffin v1 container or `deletion-vector-v1` Roaring64 blob.
    InvalidPuffin,
    /// Unsupported or overflowing Iceberg partition transform.
    InvalidTransform,
    /// Invalid local path or `file://` URI.
    InvalidLocation,
    /// Malformed or spec-violating Iceberg View v1 metadata or transition.
    InvalidView,
    /// Invalid equality/position delete planning rule or row position.
    InvalidDelete,
    /// Optimistic concurrency conflict (stale snapshot, incompatible concurrent mutation, or
    /// overlapping row-level delete).
    Conflict,
    /// Incremental history validation encountered an unpublished ancestor reference requiring
    /// full-history validation.
    HistoryValidation,
}

/// Structured error returned by sans-IO `goose-iceberg-spec` parsers, validators, and codecs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpecError {
    kind: SpecErrorKind,
    message: String,
}

impl SpecError {
    /// Construct a [`SpecError`] with an explicit [`SpecErrorKind`] and diagnostic message.
    pub fn new(kind: SpecErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// Construct an [`SpecErrorKind::InvalidMetadata`] error.
    pub fn metadata(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidMetadata, message)
    }

    /// Construct an [`SpecErrorKind::InvalidSchema`] error.
    pub fn schema(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidSchema, message)
    }

    /// Construct an [`SpecErrorKind::InvalidManifest`] error.
    pub fn manifest(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidManifest, message)
    }

    /// Construct an [`SpecErrorKind::InvalidPuffin`] error.
    pub fn puffin(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidPuffin, message)
    }

    /// Construct an [`SpecErrorKind::InvalidTransform`] error.
    pub fn transform(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidTransform, message)
    }

    /// Construct an [`SpecErrorKind::InvalidLocation`] error.
    pub fn location(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidLocation, message)
    }

    /// Construct an [`SpecErrorKind::InvalidView`] error.
    pub fn view(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidView, message)
    }

    /// Construct an [`SpecErrorKind::InvalidDelete`] error.
    pub fn delete(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::InvalidDelete, message)
    }

    /// Construct a [`SpecErrorKind::Conflict`] error.
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::Conflict, message)
    }

    /// Construct an [`SpecErrorKind::HistoryValidation`] error.
    pub fn history_validation(message: impl Into<String>) -> Self {
        Self::new(SpecErrorKind::HistoryValidation, message)
    }

    /// Return the structured [`SpecErrorKind`].
    pub const fn kind(&self) -> SpecErrorKind {
        self.kind
    }

    /// Return the human-readable diagnostic message.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Return `true` when this error signals [`SpecErrorKind::Conflict`].
    pub const fn is_conflict(&self) -> bool {
        matches!(self.kind, SpecErrorKind::Conflict)
    }

    /// Return `true` when this error signals [`SpecErrorKind::HistoryValidation`].
    pub const fn is_history_validation(&self) -> bool {
        matches!(self.kind, SpecErrorKind::HistoryValidation)
    }

    /// Override the [`SpecErrorKind`] while keeping the existing message.
    pub const fn with_kind(mut self, kind: SpecErrorKind) -> Self {
        self.kind = kind;
        self
    }

    /// Prepend contextual detail while preserving [`SpecErrorKind`].
    pub fn with_context_msg(mut self, context: impl fmt::Display) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
}

impl fmt::Display for SpecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SpecError {}

/// Result alias for `goose-iceberg-spec` operations.
pub type Result<T, E = SpecError> = std::result::Result<T, E>;

impl From<HistoryValidationError> for SpecError {
    fn from(err: HistoryValidationError) -> Self {
        Self::history_validation(err.to_string())
    }
}

impl From<serde_json::Error> for SpecError {
    fn from(err: serde_json::Error) -> Self {
        Self::metadata(err.to_string())
    }
}

impl From<apache_avro::Error> for SpecError {
    fn from(err: apache_avro::Error) -> Self {
        Self::manifest(err.to_string())
    }
}

impl From<std::io::Error> for SpecError {
    fn from(err: std::io::Error) -> Self {
        Self::puffin(err.to_string())
    }
}

impl From<std::str::Utf8Error> for SpecError {
    fn from(err: std::str::Utf8Error) -> Self {
        Self::location(err.to_string())
    }
}

impl From<std::num::TryFromIntError> for SpecError {
    fn from(err: std::num::TryFromIntError) -> Self {
        Self::metadata(err.to_string())
    }
}

impl From<std::num::ParseIntError> for SpecError {
    fn from(err: std::num::ParseIntError) -> Self {
        Self::metadata(err.to_string())
    }
}

impl From<std::array::TryFromSliceError> for SpecError {
    fn from(err: std::array::TryFromSliceError) -> Self {
        Self::puffin(err.to_string())
    }
}

impl From<uuid::Error> for SpecError {
    fn from(err: uuid::Error) -> Self {
        Self::metadata(err.to_string())
    }
}

impl From<time::error::Parse> for SpecError {
    fn from(err: time::error::Parse) -> Self {
        Self::schema(err.to_string())
    }
}

impl From<time::error::ComponentRange> for SpecError {
    fn from(err: time::error::ComponentRange) -> Self {
        Self::schema(err.to_string())
    }
}

pub(crate) trait Context<T> {
    fn context<C: fmt::Display>(self, context: C) -> Result<T>;
    fn with_context<C: fmt::Display, F: FnOnce() -> C>(self, f: F) -> Result<T>;
}

impl<T> Context<T> for Option<T> {
    fn context<C: fmt::Display>(self, context: C) -> Result<T> {
        match self {
            Some(v) => Ok(v),
            None => Err(SpecError::metadata(context.to_string())),
        }
    }

    fn with_context<C: fmt::Display, F: FnOnce() -> C>(self, f: F) -> Result<T> {
        match self {
            Some(v) => Ok(v),
            None => Err(SpecError::metadata(f().to_string())),
        }
    }
}

impl<T, E: Into<SpecError>> Context<T> for std::result::Result<T, E> {
    fn context<C: fmt::Display>(self, context: C) -> Result<T> {
        self.map_err(|err| err.into().with_context_msg(context))
    }

    fn with_context<C: fmt::Display, F: FnOnce() -> C>(self, f: F) -> Result<T> {
        self.map_err(|err| err.into().with_context_msg(f()))
    }
}

macro_rules! bail {
    ($fmt:literal $(,)?) => {
        return Err($crate::error::SpecError::metadata(format!($fmt)))
    };
    ($fmt:literal, $($arg:tt)+) => {
        return Err($crate::error::SpecError::metadata(format!($fmt, $($arg)+)))
    };
    ($kind:expr, $fmt:literal $(, $($arg:tt)*)?) => {
        return Err($crate::error::SpecError::new($kind, format!($fmt $(, $($arg)*)?)))
    };
}

macro_rules! ensure {
    ($cond:expr, $fmt:literal $(,)?) => {
        if !($cond) {
            return Err($crate::error::SpecError::metadata(format!($fmt)));
        }
    };
    ($cond:expr, $fmt:literal, $($arg:tt)+) => {
        if !($cond) {
            return Err($crate::error::SpecError::metadata(format!($fmt, $($arg)+)));
        }
    };
    ($cond:expr, $kind:expr, $fmt:literal $(, $($arg:tt)*)?) => {
        if !($cond) {
            return Err($crate::error::SpecError::new($kind, format!($fmt $(, $($arg)*)?)));
        }
    };
}

pub(crate) use bail;
pub(crate) use ensure;
