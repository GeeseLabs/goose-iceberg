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

//! Pure sans-IO, transport-agnostic Apache Iceberg REST Catalog v1 protocol:
//! URL routing, OAuth2 `client_credentials` token codecs, JSON payloads, table & view commit
//! requirements/updates diffing, and HTTP error / commit-ambiguity classification.
//!
//! Always compiled (even with `default-features = false` and without `reqwest`) so both
//! synchronous `reqwest::blocking` callers (`RestCatalog`) and async engine HTTP transports
//! (`GooseDB`) share one protocol implementation.

mod diagnostics;
mod diff;
mod oauth;
mod payloads;
mod routes;

pub use diagnostics::*;
pub use diff::*;
pub use oauth::*;
pub use payloads::*;
pub use routes::*;
