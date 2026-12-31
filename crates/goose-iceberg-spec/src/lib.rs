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

//! Iceberg metadata and binary codecs over caller-owned bytes.
//!
//! ```
//! use goose_iceberg_spec::Field;
//! use goose_iceberg_spec::TableMetadata;
//!
//! let table = TableMetadata::new(
//!     3,
//!     "a865af03-c178-4d48-87b3-97a230841462",
//!     "s3://lake/items",
//!     0,
//!     &[Field::new(1, "item", "long", true)],
//! )?;
//! let parsed = TableMetadata::parse(&table.to_bytes()?)?;
//! assert_eq!(parsed.next_row_id(), Some(0));
//! assert_eq!(parsed.historical_field(1)?.name, "item");
//! # Ok::<(), goose_iceberg_spec::SpecError>(())
//! ```
pub mod clone;
pub mod compaction;
pub mod deletes;
pub mod diff;
pub mod discovery;
pub mod error;
pub mod evolution;
pub mod health;
pub mod location;
pub mod maintenance;
pub mod manifest;
mod metadata;
pub mod metadata_tables;
pub mod occ_rebase;
pub mod puffin;
pub mod refs;
mod schema;
pub mod summary;
mod table_types;
pub mod transform;
pub mod view;

pub use error::Result;
pub use error::SpecError;
pub use error::SpecErrorKind;
pub use manifest::Entry;
pub use metadata::*;
pub use schema::*;
pub use summary::DELETE_ROW_RATIO as SUMMARY_DELETE_ROW_RATIO;
pub use summary::HEALTH_KEYS as HEALTH_SUMMARY_KEYS;
pub use summary::IDEMPOTENCY_KEY as SUMMARY_IDEMPOTENCY_KEY;
pub use summary::PUFFIN_DV_FILES as SUMMARY_PUFFIN_DV_FILES;
pub use summary::SMALL_DATA_FILES as SUMMARY_SMALL_DATA_FILES;
pub use summary::UNCLUSTERED_BYTES as SUMMARY_UNCLUSTERED_BYTES;
pub use table_types::*;
pub use view::*;
pub const ROW_ID: i32 = 2147483540;
pub const UPDATED_ID: i32 = 2147483539;
pub const PATH_ID: i32 = 2147483546;
pub const POS_ID: i32 = 2147483545;
