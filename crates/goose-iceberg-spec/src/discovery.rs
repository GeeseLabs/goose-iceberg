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

//! Pure sans-IO Iceberg metadata filename version parsing and `version-hint.text` selection.

use crate::error::SpecError;

/// Returns `true` when `name` is `version-hint.text` or ends with `.metadata.json`.
pub fn is_metadata_marker(name: &str) -> bool {
    name == "version-hint.text" || name.ends_with(".metadata.json")
}

/// Parses an Iceberg metadata filename into its numeric metadata version.
///
/// Supports:
/// - `v1.metadata.json`, `v42.metadata.json` (Hadoop catalog / GooseDB / LocalCatalog)
/// - `v00001-<uuid>.metadata.json` (CAS catalog staged metadata when hinted, or numbered `vN-uuid`)
/// - `00001-<uuid>.metadata.json` (REST / Java catalog convention)
/// - `1.metadata.json`
pub fn parse_metadata_filename_version(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".metadata.json")?;
    if let Some(rest) = stem.strip_prefix('v')
        && !rest.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        return rest.parse::<u64>().ok();
    }
    if !stem.is_empty() && stem.bytes().all(|b| b.is_ascii_digit()) {
        return stem.parse::<u64>().ok();
    }
    if let Some((prefix, _suffix)) = stem.split_once('-')
        && !prefix.is_empty()
        && prefix.bytes().all(|b| b.is_ascii_digit())
    {
        return prefix.parse::<u64>().ok();
    }
    None
}

/// Parses a staged catalog metadata filename (`catalog-v<N>-<uuid>.metadata.json`) into `<N>`.
///
/// Catalog-staged metadata is eligible for directory discovery only when explicitly named by
/// `version-hint.text`.
pub fn parse_catalog_staged_metadata_version(name: &str) -> Option<u64> {
    let stem = name
        .strip_prefix("catalog-v")?
        .strip_suffix(".metadata.json")?;
    stem.split_once('-')?.0.parse().ok()
}

/// Returns the physical version number reserved by any recognized metadata filename.
pub fn physical_metadata_version(name: &str) -> Option<u64> {
    parse_metadata_filename_version(name).or_else(|| parse_catalog_staged_metadata_version(name))
}

/// Selects the active metadata filename from a directory listing and optional `version-hint.text`
/// content.
///
/// Selects by highest numeric version first; `hint` disambiguates ties within a version or
/// supplies a candidate when directory listing is empty. Remaining ties are broken by
/// `(timestamp_ms(name), name)`.
pub fn select_metadata_file<E, I, FExists, FTs>(
    names: I,
    hint: Option<&str>,
    hint_label: &str,
    mut exists: FExists,
    mut timestamp_ms: FTs,
) -> std::result::Result<Option<(u64, String)>, E>
where
    E: From<SpecError>,
    I: IntoIterator<Item = String>,
    FExists: FnMut(&str) -> std::result::Result<bool, E>,
    FTs: FnMut(&str) -> std::result::Result<i64, E>,
{
    let mut hinted = Vec::new();
    if let Some(hint) = hint.map(str::trim) {
        if hint.contains(['/', '\\']) {
            return Err(SpecError::metadata(format!(
                "Iceberg metadata hint in {hint_label} must be a filename"
            ))
            .into());
        }
        if hint.ends_with(".metadata.json") {
            hinted.push(hint.to_owned());
        } else if let Ok(version) = hint.strip_prefix('v').unwrap_or(hint).parse::<u64>() {
            hinted.push(format!("v{version}.metadata.json"));
            hinted.push(format!("{version}.metadata.json"));
        }
    }

    let mut candidates: Vec<(u64, String)> = names
        .into_iter()
        .filter_map(|name| {
            let version = parse_metadata_filename_version(&name).or_else(|| {
                hinted
                    .contains(&name)
                    .then(|| parse_catalog_staged_metadata_version(&name).unwrap_or(0))
            })?;
            Some((version, name))
        })
        .collect();

    if candidates.is_empty() {
        for name in hinted {
            if exists(&name)? {
                return Ok(Some((physical_metadata_version(&name).unwrap_or(0), name)));
            }
        }
        return Ok(None);
    }

    let version = candidates.iter().map(|(v, _)| *v).max().unwrap_or(0);
    candidates.retain(|(v, _)| *v == version);
    for hint in hinted {
        if candidates.iter().any(|(_, name)| *name == hint) {
            return Ok(Some((version, hint)));
        }
    }
    if candidates.len() == 1 {
        return Ok(candidates.pop());
    }

    let mut latest: Option<(i64, String)> = None;
    for (_, name) in candidates {
        let key = (timestamp_ms(&name)?, name);
        if latest.as_ref().is_none_or(|prev| prev < &key) {
            latest = Some(key);
        }
    }
    Ok(latest.map(|(_, name)| (version, name)))
}
