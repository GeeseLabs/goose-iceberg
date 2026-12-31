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

//! Zero-`anyhow` structured error hierarchy for `goose-iceberg-catalog`.
//!
//! [`CatalogStoreError`] preserves structured [`CatalogStoreErrorKind`] classifications,
//! caller-assigned opaque numeric error codes (`Option<u32>`), and typed catalog/CAS/spec causes
//! across [`crate::ObjectIO`], [`crate::CasObjectStore`], [`crate::S3CasCatalog`], and REST
//! protocol helpers without string smuggling or thread-local side channels.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use goose_iceberg_spec::SpecError;
use goose_iceberg_spec::SpecErrorKind;

use crate::CatalogError;
use crate::Conflict;
use crate::DurabilityUncertain;
use crate::S3CasError;

/// Semantic error classification carried by [`CatalogStoreError`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CatalogStoreErrorKind {
    /// Invalid SQL, identifier, location, request payload, or precondition (`HTTP 400`).
    InvalidInput,
    /// Object, table, view, or namespace not found (`HTTP 404`).
    NotFound,
    /// Missing or rejected authentication credentials (`HTTP 401`).
    AuthRequired,
    /// Disallowed by location policy, permissions, or `goose.managed_by` ownership fence (`HTTP
    /// 403`).
    AccessDenied,
    /// Optimistic CAS precondition failure or duplicate catalog entity (`HTTP 409`).
    Conflict,
    /// Expired credential, token, or delegation grant (`HTTP 410`).
    Expired,
    /// Rate limit or storage quota exceeded (`HTTP 429`).
    QuotaExceeded,
    /// Operation timed out (`HTTP 504`).
    Timeout,
    /// Operation cancelled (`HTTP 409`).
    Cancelled,
    /// Memory allocation or budget limit exceeded (`HTTP 507`).
    MemoryLimitExceeded,
    /// Transient transport or upstream I/O failure (`HTTP 503`).
    Transport,
    /// Corrupt catalog pointer, invalid metadata/manifest/Puffin bytes, or missing referenced
    /// table metadata (`HTTP 500`).
    DataCorruption,
    /// Publication or durability outcome is uncertain; caller must reconcile against the catalog
    /// before retrying (`HTTP 500`, non-retryable).
    CommitUnknown,
    /// Unclassified internal or storage failure (`HTTP 500`).
    Internal,
}

impl CatalogStoreErrorKind {
    /// Canonical snake_case identifier for diagnostics and telemetry.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::NotFound => "not_found",
            Self::AuthRequired => "auth_required",
            Self::AccessDenied => "access_denied",
            Self::Conflict => "cas_conflict",
            Self::Expired => "expired",
            Self::QuotaExceeded => "quota_exceeded",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::MemoryLimitExceeded => "memory_limit_exceeded",
            Self::Transport => "transport",
            Self::DataCorruption => "data_corruption",
            Self::CommitUnknown => "commit_unknown",
            Self::Internal => "internal",
        }
    }

    /// Canonical HTTP status code corresponding to this error kind.
    pub const fn http_status(self) -> u16 {
        match self {
            Self::InvalidInput => 400,
            Self::AuthRequired => 401,
            Self::AccessDenied => 403,
            Self::NotFound => 404,
            Self::Conflict | Self::Cancelled => 409,
            Self::Expired => 410,
            Self::QuotaExceeded => 429,
            Self::Transport => 503,
            Self::Timeout => 504,
            Self::MemoryLimitExceeded => 507,
            Self::DataCorruption | Self::CommitUnknown | Self::Internal => 500,
        }
    }

    /// Whether blindly retrying the operation on a fresh attempt is safe.
    ///
    /// [`Self::CommitUnknown`] is explicitly non-retryable because the mutation may already have
    /// taken effect on storage.
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Transport | Self::Conflict | Self::QuotaExceeded)
    }

    /// Whether this error kind proves a mutating publish request was definitively rejected before
    /// taking effect.
    pub const fn is_definite_publish_rejection(self) -> bool {
        matches!(
            self,
            Self::Conflict
                | Self::AccessDenied
                | Self::AuthRequired
                | Self::Expired
                | Self::InvalidInput
                | Self::NotFound
        )
    }
}

impl fmt::Display for CatalogStoreErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structured error returned by `goose-iceberg-catalog` traits, catalog drivers, and REST
/// protocol helpers.
///
/// The payload is heap-allocated behind a single pointer (`size_of::<CatalogStoreError>() == 8`)
/// so `Result<T, CatalogStoreError>` adds zero stack bloat on the happy path.
#[derive(Clone, Debug)]
pub struct CatalogStoreError(Box<CatalogStoreErrorInner>);

#[derive(Clone, Debug)]
struct CatalogStoreErrorInner {
    kind: CatalogStoreErrorKind,
    code: Option<u32>,
    message: String,
    is_raw_conflict: bool,
    catalog: Option<CatalogError>,
    s3_cas: Option<S3CasError>,
    spec: Option<SpecError>,
    source: Option<Arc<dyn std::error::Error + Send + Sync + 'static>>,
}

impl CatalogStoreError {
    /// Construct a structured store error with an explicit [`CatalogStoreErrorKind`] and message.
    pub fn new(kind: CatalogStoreErrorKind, message: impl Into<String>) -> Self {
        Self(Box::new(CatalogStoreErrorInner {
            kind,
            code: None,
            message: message.into(),
            is_raw_conflict: false,
            catalog: None,
            s3_cas: None,
            spec: None,
            source: None,
        }))
    }

    /// Construct a structured store error carrying an opaque caller-defined numeric `code` (for
    /// example an engine `ErrorCode` discriminant) preserved across catalog layers.
    pub fn with_code(kind: CatalogStoreErrorKind, code: u32, message: impl Into<String>) -> Self {
        let mut err = Self::new(kind, message);
        err.0.code = Some(code);
        err
    }

    /// Construct a [`CatalogStoreError`] wrapping an arbitrary external `std::error::Error`.
    pub fn from_source<E>(kind: CatalogStoreErrorKind, err: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        let message = err.to_string();
        let mut out = Self::new(kind, message);
        out.0.source = Some(Arc::new(err));
        out
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::InvalidInput, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::NotFound, message)
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::AuthRequired, message)
    }

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::AccessDenied, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::Conflict, message)
    }

    pub fn expired(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::Expired, message)
    }

    pub fn quota_exceeded(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::QuotaExceeded, message)
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::Timeout, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::Cancelled, message)
    }

    pub fn memory_limit_exceeded(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::MemoryLimitExceeded, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::Transport, message)
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::DataCorruption, message)
    }

    pub fn commit_unknown(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::CommitUnknown, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(CatalogStoreErrorKind::Internal, message)
    }

    /// Attach or override the caller-specific opaque numeric error code.
    pub fn set_code(mut self, code: u32) -> Self {
        self.0.code = Some(code);
        self
    }

    /// Return the structured [`CatalogStoreErrorKind`].
    pub fn kind(&self) -> CatalogStoreErrorKind {
        self.0.kind
    }

    /// Return the caller-assigned opaque numeric code, if one was attached.
    pub fn code(&self) -> Option<u32> {
        self.0.code
    }

    /// Return the human-readable diagnostic message.
    pub fn message(&self) -> &str {
        &self.0.message
    }

    /// Return `true` when publication durability is uncertain
    /// ([`CatalogStoreErrorKind::CommitUnknown`] / [`DurabilityUncertain`]).
    pub fn is_uncertain(&self) -> bool {
        matches!(self.0.kind, CatalogStoreErrorKind::CommitUnknown)
    }

    /// Return `true` when this error represents an optimistic concurrency or duplicate-object
    /// conflict.
    pub fn is_conflict(&self) -> bool {
        matches!(self.0.kind, CatalogStoreErrorKind::Conflict)
    }

    /// Return `true` when caused by [`SpecErrorKind::HistoryValidation`].
    pub fn is_history_validation(&self) -> bool {
        self.0
            .spec
            .as_ref()
            .is_some_and(SpecError::is_history_validation)
    }

    /// Borrow the underlying [`CatalogError`], if present.
    pub fn as_catalog_error(&self) -> Option<&CatalogError> {
        if let Some(cat) = &self.0.catalog {
            return Some(cat);
        }
        if let Some(S3CasError::Ownership(cat)) = &self.0.s3_cas {
            return Some(cat);
        }
        None
    }

    /// Borrow the underlying [`S3CasError`], if present.
    pub fn as_s3_cas_error(&self) -> Option<&S3CasError> {
        self.0.s3_cas.as_ref()
    }

    /// Borrow the underlying [`SpecError`], if present.
    pub fn as_spec_error(&self) -> Option<&SpecError> {
        self.0.spec.as_ref()
    }

    /// Promote this error into [`CatalogStoreErrorKind::CommitUnknown`] ([`DurabilityUncertain`]),
    /// clearing any retryable caller code so callers never blindly replay an uncertain mutation.
    pub fn into_uncertain(mut self) -> Self {
        self.0.kind = CatalogStoreErrorKind::CommitUnknown;
        self.0.code = None;
        self.0.is_raw_conflict = false;
        if !self
            .0
            .message
            .contains("metadata publication or durability is uncertain")
        {
            self.0.message = format!(
                "metadata publication or durability is uncertain: {}",
                self.0.message
            );
        }
        self
    }

    /// Prepend contextual detail while preserving structured kind, numeric code, and typed causes.
    pub fn with_context_msg(mut self, context: impl fmt::Display) -> Self {
        self.0.message = format!("{context}: {}", self.0.message);
        self
    }

    pub(crate) fn context<C: ApplyContext>(self, ctx: C) -> Self {
        ctx.apply_error(self)
    }

    /// Backward-compatible typed inspection matching `anyhow::Error::downcast_ref`.
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E> {
        if self.is_uncertain()
            && let Some(u) = (&DurabilityUncertain as &dyn Any).downcast_ref::<E>()
        {
            return Some(u);
        }
        if self.0.is_raw_conflict
            && let Some(c) = (&Conflict as &dyn Any).downcast_ref::<E>()
        {
            return Some(c);
        }
        if let Some(cat) = self.as_catalog_error()
            && let Some(e) = (cat as &dyn Any).downcast_ref::<E>()
        {
            return Some(e);
        }
        if let Some(cas) = &self.0.s3_cas
            && let Some(e) = (cas as &dyn Any).downcast_ref::<E>()
        {
            return Some(e);
        }
        if let Some(spec) = &self.0.spec
            && let Some(e) = (spec as &dyn Any).downcast_ref::<E>()
        {
            return Some(e);
        }
        if let Some(src) = &self.0.source
            && let Some(e) = (&**src as &(dyn std::error::Error + 'static)).downcast_ref::<E>()
        {
            return Some(e);
        }
        None
    }

    /// Backward-compatible type check matching `anyhow::Error::is`.
    pub fn is<E: std::error::Error + 'static>(&self) -> bool {
        self.downcast_ref::<E>().is_some()
    }
}

impl fmt::Display for CatalogStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.message)
    }
}

impl std::error::Error for CatalogStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Some(src) = &self.0.source {
            return Some(&**src);
        }
        if let Some(cat) = &self.0.catalog {
            return Some(cat);
        }
        if let Some(cas) = &self.0.s3_cas {
            return Some(cas);
        }
        if let Some(spec) = &self.0.spec {
            return Some(spec);
        }
        None
    }
}

/// Result alias for `goose-iceberg-catalog` operations.
pub type Result<T, E = CatalogStoreError> = std::result::Result<T, E>;

impl From<Conflict> for CatalogStoreError {
    fn from(err: Conflict) -> Self {
        let mut out = Self::conflict(err.to_string());
        out.0.is_raw_conflict = true;
        out
    }
}

impl From<DurabilityUncertain> for CatalogStoreError {
    fn from(err: DurabilityUncertain) -> Self {
        Self::commit_unknown(err.to_string())
    }
}

impl From<CatalogError> for CatalogStoreError {
    fn from(err: CatalogError) -> Self {
        let kind = match &err {
            CatalogError::AlreadyExists(_) | CatalogError::CommitConflict { .. } => {
                CatalogStoreErrorKind::Conflict
            }
            CatalogError::AmbiguousIdentifier(_) => CatalogStoreErrorKind::InvalidInput,
            CatalogError::NotFound(_) => CatalogStoreErrorKind::NotFound,
            CatalogError::OwnershipConflict { .. } => CatalogStoreErrorKind::AccessDenied,
        };
        let mut out = Self::new(kind, err.to_string());
        out.0.catalog = Some(err);
        out
    }
}

impl From<S3CasError> for CatalogStoreError {
    fn from(err: S3CasError) -> Self {
        let kind = err.kind();
        let code = err.code();
        let message = err.to_string();
        let catalog = match &err {
            S3CasError::Ownership(c) => Some(c.clone()),
            _ => None,
        };
        Self(Box::new(CatalogStoreErrorInner {
            kind,
            code,
            message,
            is_raw_conflict: false,
            catalog,
            s3_cas: Some(err),
            spec: None,
            source: None,
        }))
    }
}

impl From<SpecError> for CatalogStoreError {
    fn from(err: SpecError) -> Self {
        let kind = match err.kind() {
            SpecErrorKind::InvalidLocation
            | SpecErrorKind::InvalidTransform
            | SpecErrorKind::InvalidView => CatalogStoreErrorKind::InvalidInput,
            SpecErrorKind::Conflict => CatalogStoreErrorKind::Conflict,
            SpecErrorKind::InvalidMetadata
            | SpecErrorKind::InvalidSchema
            | SpecErrorKind::InvalidManifest
            | SpecErrorKind::InvalidPuffin
            | SpecErrorKind::InvalidDelete
            | SpecErrorKind::HistoryValidation => CatalogStoreErrorKind::DataCorruption,
        };
        let mut out = Self::new(kind, err.to_string());
        out.0.spec = Some(err);
        out
    }
}

impl From<goose_iceberg_spec::manifest::HistoryValidationError> for CatalogStoreError {
    fn from(err: goose_iceberg_spec::manifest::HistoryValidationError) -> Self {
        SpecError::from(err).into()
    }
}

impl From<serde_json::Error> for CatalogStoreError {
    fn from(err: serde_json::Error) -> Self {
        Self::from_source(CatalogStoreErrorKind::DataCorruption, err)
    }
}

impl From<std::io::Error> for CatalogStoreError {
    fn from(err: std::io::Error) -> Self {
        let kind = match err.kind() {
            std::io::ErrorKind::NotFound => CatalogStoreErrorKind::NotFound,
            std::io::ErrorKind::PermissionDenied => CatalogStoreErrorKind::AccessDenied,
            std::io::ErrorKind::AlreadyExists => CatalogStoreErrorKind::Conflict,
            std::io::ErrorKind::TimedOut => CatalogStoreErrorKind::Timeout,
            std::io::ErrorKind::InvalidInput | std::io::ErrorKind::InvalidData => {
                CatalogStoreErrorKind::InvalidInput
            }
            _ => CatalogStoreErrorKind::Internal,
        };
        Self::from_source(kind, err)
    }
}

impl From<std::str::Utf8Error> for CatalogStoreError {
    fn from(err: std::str::Utf8Error) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

impl From<std::num::TryFromIntError> for CatalogStoreError {
    fn from(err: std::num::TryFromIntError) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

impl From<std::num::ParseIntError> for CatalogStoreError {
    fn from(err: std::num::ParseIntError) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

impl From<std::path::StripPrefixError> for CatalogStoreError {
    fn from(err: std::path::StripPrefixError) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

impl From<uuid::Error> for CatalogStoreError {
    fn from(err: uuid::Error) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

#[cfg(feature = "local")]
impl From<tempfile::PersistError> for CatalogStoreError {
    fn from(err: tempfile::PersistError) -> Self {
        let kind = if err.error.kind() == std::io::ErrorKind::AlreadyExists {
            CatalogStoreErrorKind::Conflict
        } else {
            CatalogStoreErrorKind::Internal
        };
        Self::from_source(kind, err)
    }
}

#[cfg(any(feature = "rest", feature = "s3-tables"))]
impl From<reqwest::Error> for CatalogStoreError {
    fn from(err: reqwest::Error) -> Self {
        let kind = if err.is_timeout() {
            CatalogStoreErrorKind::Timeout
        } else if err.is_builder() {
            CatalogStoreErrorKind::InvalidInput
        } else {
            CatalogStoreErrorKind::Transport
        };
        Self::from_source(kind, err)
    }
}

#[cfg(any(feature = "rest", feature = "s3-tables"))]
impl From<reqwest::header::InvalidHeaderValue> for CatalogStoreError {
    fn from(err: reqwest::header::InvalidHeaderValue) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

#[cfg(any(feature = "rest", feature = "s3-tables"))]
impl From<reqwest::header::InvalidHeaderName> for CatalogStoreError {
    fn from(err: reqwest::header::InvalidHeaderName) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

#[cfg(any(feature = "rest", feature = "s3-tables"))]
impl From<reqwest::header::ToStrError> for CatalogStoreError {
    fn from(err: reqwest::header::ToStrError) -> Self {
        Self::from_source(CatalogStoreErrorKind::InvalidInput, err)
    }
}

#[cfg(feature = "s3-tables")]
impl From<time::error::Format> for CatalogStoreError {
    fn from(err: time::error::Format) -> Self {
        Self::from_source(CatalogStoreErrorKind::Internal, err)
    }
}

pub(crate) trait ApplyContext {
    fn apply_error(self, err: CatalogStoreError) -> CatalogStoreError;
    fn into_none_error(self) -> CatalogStoreError;
}

impl ApplyContext for DurabilityUncertain {
    fn apply_error(self, err: CatalogStoreError) -> CatalogStoreError {
        err.into_uncertain()
    }

    fn into_none_error(self) -> CatalogStoreError {
        CatalogStoreError::from(DurabilityUncertain)
    }
}

impl ApplyContext for Conflict {
    fn apply_error(self, err: CatalogStoreError) -> CatalogStoreError {
        let mut out = CatalogStoreError::conflict(format!("catalog version changed: {err}"));
        out.0.is_raw_conflict = true;
        out
    }

    fn into_none_error(self) -> CatalogStoreError {
        CatalogStoreError::from(Conflict)
    }
}

impl ApplyContext for &str {
    fn apply_error(self, err: CatalogStoreError) -> CatalogStoreError {
        err.with_context_msg(self)
    }

    fn into_none_error(self) -> CatalogStoreError {
        CatalogStoreError::internal(self)
    }
}

impl ApplyContext for String {
    fn apply_error(self, err: CatalogStoreError) -> CatalogStoreError {
        err.with_context_msg(self)
    }

    fn into_none_error(self) -> CatalogStoreError {
        CatalogStoreError::internal(self)
    }
}

pub(crate) trait Context<T> {
    fn context<C: ApplyContext>(self, ctx: C) -> Result<T>;
    fn with_context<C: ApplyContext, F: FnOnce() -> C>(self, f: F) -> Result<T>;
}

impl<T> Context<T> for Option<T> {
    fn context<C: ApplyContext>(self, ctx: C) -> Result<T> {
        match self {
            Some(v) => Ok(v),
            None => Err(ctx.into_none_error()),
        }
    }

    fn with_context<C: ApplyContext, F: FnOnce() -> C>(self, f: F) -> Result<T> {
        match self {
            Some(v) => Ok(v),
            None => Err(f().into_none_error()),
        }
    }
}

impl<T, E: Into<CatalogStoreError>> Context<T> for std::result::Result<T, E> {
    fn context<C: ApplyContext>(self, ctx: C) -> Result<T> {
        self.map_err(|err| ctx.apply_error(err.into()))
    }

    fn with_context<C: ApplyContext, F: FnOnce() -> C>(self, f: F) -> Result<T> {
        self.map_err(|err| f().apply_error(err.into()))
    }
}

macro_rules! bail {
    ($err:ident) => {
        return Err($crate::error::CatalogStoreError::from($err))
    };
    ($fmt:literal $(,)?) => {
        return Err($crate::error::CatalogStoreError::invalid_input(format!($fmt)))
    };
    ($fmt:literal, $($arg:tt)+) => {
        return Err($crate::error::CatalogStoreError::invalid_input(format!($fmt, $($arg)+)))
    };
    ($kind:expr, $fmt:literal $(, $($arg:tt)*)?) => {
        return Err($crate::error::CatalogStoreError::new($kind, format!($fmt $(, $($arg)*)?)))
    };
}

macro_rules! ensure {
    ($cond:expr, $err:ident) => {
        if !($cond) {
            return Err($crate::error::CatalogStoreError::from($err));
        }
    };
    ($cond:expr, $fmt:literal $(,)?) => {
        if !($cond) {
            return Err($crate::error::CatalogStoreError::invalid_input(format!($fmt)));
        }
    };
    ($cond:expr, $fmt:literal, $($arg:tt)+) => {
        if !($cond) {
            return Err($crate::error::CatalogStoreError::invalid_input(format!($fmt, $($arg)+)));
        }
    };
    ($cond:expr, $kind:expr, $fmt:literal $(, $($arg:tt)*)?) => {
        if !($cond) {
            return Err($crate::error::CatalogStoreError::new($kind, format!($fmt $(, $($arg)*)?)));
        }
    };
}

pub(crate) use bail;
pub(crate) use ensure;
