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

//! Secret-safe URI and diagnostic redaction helpers.

fn is_uri_text_delimiter(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            '"' | '\'' | '`' | '<' | '>' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';'
        )
}

/// Strip userinfo, query parameters, and fragments from a URI for safe logging.
pub fn redact_uri(uri: &str) -> String {
    let no_frag = uri.split('#').next().unwrap_or(uri);
    let no_query = no_frag.split('?').next().unwrap_or(no_frag);
    if let Some(idx) = no_query.find("://") {
        let scheme = &no_query[..idx + 3];
        let rest = &no_query[idx + 3..];
        let (authority, path) = match rest.find('/') {
            Some(slash) => (&rest[..slash], &rest[slash..]),
            None => (rest, ""),
        };
        if let Some((_, host)) = authority.rsplit_once('@') {
            return format!("{scheme}{host}{path}");
        }
    }
    no_query.to_owned()
}

/// Redact all `scheme://...` URIs embedded within an arbitrary diagnostic string.
pub fn redact_uri_in_text(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(separator) = rest.find("://") {
        let scheme = rest[..separator]
            .char_indices()
            .rfind(|(_, ch)| !ch.is_ascii_alphanumeric() && !matches!(ch, '+' | '-' | '.'))
            .map_or(0, |(offset, ch)| offset + ch.len_utf8());
        let end = rest[separator + 3..]
            .find(is_uri_text_delimiter)
            .map_or(rest.len(), |offset| separator + 3 + offset);
        result.push_str(&rest[..scheme]);
        result.push_str(&redact_uri(&rest[scheme..end]));
        rest = &rest[end..];
    }
    result.push_str(rest);
    result
}

/// Truncate `text` to at most `max_bytes` UTF-8 bytes without splitting a scalar value.
pub(crate) fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

/// Scrub URIs and credential-bearing tokens from diagnostic error strings.
pub(crate) fn redact_diagnostic_text(text: &str) -> String {
    let safe = redact_uri_in_text(text);
    let lower = safe.to_ascii_lowercase().replace(['\t', '\r', '\n'], " ");
    let sensitive = [
        "authorization",
        "x-amz-security-token",
        "x-amz-credential",
        "x-amz-signature",
        "accesskeyid",
        "secretaccesskey",
        "sessiontoken",
        "aws4-hmac-sha256",
        "bearer ",
        "basic ",
        "sig=",
        "token=",
    ];
    match sensitive.iter().filter_map(|key| lower.find(key)).min() {
        Some(i) => format!("{}[redacted]", &safe[..i]),
        None => safe,
    }
}

/// Sanitize a single line of TOML before including it as a parse-error snippet.
pub(crate) fn sanitize_toml_snippet(line: &str) -> String {
    let lower = line.to_ascii_lowercase();
    let sensitive_key = [
        "secret",
        "token",
        "password",
        "access_key",
        "key_id",
        "credential",
        "literal",
        "sas_token",
    ]
    .iter()
    .any(|kw| lower.contains(kw));
    let safe = if sensitive_key {
        if let Some((lhs, _)) = line.split_once('=') {
            format!("{} = [redacted]", lhs.trim_end())
        } else if let Some((lhs, _)) = line.split_once(':') {
            format!("{}: [redacted]", lhs.trim_end())
        } else {
            "[redacted]".to_owned()
        }
    } else {
        redact_diagnostic_text(line)
    };
    truncate_utf8(&safe, 120)
}
