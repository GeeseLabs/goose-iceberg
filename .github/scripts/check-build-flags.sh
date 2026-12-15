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

set -eu

grep -Fxq 'RUN cargo build --locked --workspace --all-features --release' Dockerfile || {
    echo "Dockerfile must build the locked workspace with all features" >&2
    exit 1
}

awk '
    { sub(/^[[:space:]]*run:[[:space:]]+/, "") }
    $1 == "cargo" {
        cmd = ($2 ~ /^\+/ ? $3 : $2)
        if (cmd !~ /^(tree|clippy|doc|test)$/) next
        seen[cmd] = 1
        if (!/[[:space:]]--locked([[:space:]]|$)/) {
            print "Missing --locked on line " NR ": " $0
            failed = 1
        }
    }
    END {
        if (length(seen) != 4) {
            print "Expected CI commands for tree, clippy, doc and test"
            exit 1
        }
        exit failed
    }
' .github/workflows/ci.yml
