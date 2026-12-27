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

//! Canonical GeeseLabs Iceberg snapshot summary property keys shared across
//! `GooseDB`, `GooseFlow`, and `Postberg`.

/// Snapshot summary key for count of small live data files (`< 64 MiB`).
pub const SMALL_DATA_FILES: &str = "goose.small_data_files";

/// Snapshot summary key for distinct count of live Puffin deletion vector files.
pub const PUFFIN_DV_FILES: &str = "goose.puffin_dv_files";

/// Snapshot summary key for deleted-row ratio (`0.000000`..=`1.000000`).
pub const DELETE_ROW_RATIO: &str = "goose.delete_row_ratio";

/// Snapshot summary key for bytes in unclustered or overlapping data files.
pub const UNCLUSTERED_BYTES: &str = "goose.unclustered_bytes";

/// Snapshot summary key for storage-level commit idempotency deduplication.
pub const IDEMPOTENCY_KEY: &str = "goose.idempotency_key";

/// All four table-health snapshot summary keys emitted by Iceberg writers and
/// evaluated by automated compaction planners.
pub const HEALTH_KEYS: [&str; 4] = [
    SMALL_DATA_FILES,
    PUFFIN_DV_FILES,
    DELETE_ROW_RATIO,
    UNCLUSTERED_BYTES,
];

/// Every canonical `goose.*` snapshot summary key defined by this crate.
pub const ALL_KEYS: [&str; 5] = [
    SMALL_DATA_FILES,
    PUFFIN_DV_FILES,
    DELETE_ROW_RATIO,
    UNCLUSTERED_BYTES,
    IDEMPOTENCY_KEY,
];
