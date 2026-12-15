# Copyright 2026 GeeseLabs Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Independent native reader for every checkpoint in duckdb.rs."""

import json
import sys

import duckdb

if duckdb.__version__ != "2.0.1":
    raise RuntimeError(f"expected DuckDB 2.0.1, found {duckdb.__version__}")

connection = duckdb.connect()
connection.execute("LOAD iceberg")
for path, lineage, expected in json.load(sys.stdin):
    projection = "*, _row_id, _last_updated_sequence_number" if lineage else "*"
    result = connection.execute(
        f"SELECT {projection} FROM iceberg_scan(?) ORDER BY 1", [path]
    ).fetchall()
    actual = [list(row) for row in result]
    if actual != expected:
        raise AssertionError(f"{path}: expected {expected}, got {actual}")
