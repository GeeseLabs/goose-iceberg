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

//! Structured error type returned by `goose-iceberg-workspace` operations.

use std::fmt;

/// Broad category of a [`WorkspaceError`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// Syntax, schema, version, cycle, or semantic validation error in a workspace or client
    /// config.
    InvalidConfig,
    /// File system or caller-provided reader failure.
    Io,
    /// Disallowed path traversal, include, or policy violation.
    AccessDenied,
    /// Missing or unreadable credential referenced by an auth block or connection.
    AuthRequired,
}

/// Error returned while parsing, composing, validating, or rendering workspace and client configs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceError {
    kind: ErrorKind,
    message: String,
}

impl WorkspaceError {
    /// Create an error with the given [`ErrorKind`] and redacted human-readable message.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// Create an [`ErrorKind::InvalidConfig`] error.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidConfig, message)
    }

    /// Create an [`ErrorKind::Io`] error.
    pub fn io(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Io, message)
    }

    /// Create an [`ErrorKind::AccessDenied`] error.
    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::AccessDenied, message)
    }

    /// Create an [`ErrorKind::AuthRequired`] error.
    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::AuthRequired, message)
    }

    /// Returns the structured [`ErrorKind`].
    pub const fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Returns the diagnostic error message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for WorkspaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WorkspaceError {}

/// Result alias for `goose-iceberg-workspace`.
pub type Result<T> = std::result::Result<T, WorkspaceError>;
