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

//! Remote locations are opaque. In particular, never run S3 keys through a path normalizer.
use percent_encoding::CONTROLS;
use percent_encoding::percent_decode_str;
use percent_encoding::utf8_percent_encode;

use crate::error::Result;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;

pub fn local_path(location: &str) -> Result<String> {
    let path = if let Some(path) = location.strip_prefix("file://") {
        ensure!(
            path.starts_with('/')
                && !path.contains(['?', '#'])
                && path.split('%').skip(1).all(|s| s
                    .as_bytes()
                    .get(..2)
                    .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))),
            SpecErrorKind::InvalidLocation,
            "invalid file URI"
        );
        percent_decode_str(path).decode_utf8()?
    } else {
        location.into()
    };
    canonical_path(&path)
}

// Decode before splitting so escaped separators and dots have the same
// identity as their raw equivalents. Resolving ".." requires symlink IO.
fn canonical_path(path: &str) -> Result<String> {
    ensure!(
        path.starts_with('/') && !path.contains('\0'),
        SpecErrorKind::InvalidLocation,
        "invalid local path"
    );
    let mut canonical = String::new();
    for part in path.split('/') {
        match part {
            "" | "." => continue,
            ".." => bail!(
                SpecErrorKind::InvalidLocation,
                "parent component in local path"
            ),
            _ => {
                canonical.push('/');
                canonical.push_str(part);
            }
        }
    }
    if canonical.is_empty() {
        canonical.push('/');
    }
    Ok(canonical)
}

/// Canonical, escaped URI for URI-aware consumers.
pub fn file_uri(path: &str) -> Result<String> {
    let path = canonical_path(path)?;
    const ESCAPE: &percent_encoding::AsciiSet = &CONTROLS
        .add(b' ')
        .add(b'%')
        .add(b'?')
        .add(b'#')
        .add(b'"')
        .add(b'<')
        .add(b'>')
        .add(b'`')
        .add(b'{')
        .add(b'}')
        .add(b'\\')
        .add(b'^')
        .add(b'|')
        .add(b'[')
        .add(b']');
    Ok(format!("file://{}", utf8_percent_encode(&path, ESCAPE)))
}

/// DuckDB opens file:// suffixes literally. Avoid ambiguous URI syntax.
pub fn duckdb_location(path: &str) -> Result<String> {
    let path = canonical_path(path)?;
    Ok(if path.contains(['%', '?', '#']) {
        path
    } else {
        format!("file://{path}")
    })
}

pub fn object_key(location: &str) -> Result<String> {
    ensure!(
        !location.is_empty(),
        SpecErrorKind::InvalidLocation,
        "empty location"
    );
    if location.starts_with("file://") || location.starts_with('/') {
        local_path(location)
    } else {
        Ok(location.into())
    }
}
