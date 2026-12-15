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

//! Only the build-time u64 seeds needed by ahash. Keep tiny-keccak out of the
//! dependency graph. Each expansion samples a fresh, randomly keyed hasher.
use std::hash::BuildHasher;
use std::hash::RandomState;

use proc_macro::Literal;
use proc_macro::TokenStream;
use proc_macro::TokenTree;

#[proc_macro]
pub fn const_random(input: TokenStream) -> TokenStream {
    assert_eq!(input.to_string(), "u64", "only u64 seeds are supported");
    TokenTree::Literal(Literal::u64_suffixed(RandomState::new().hash_one(()))).into()
}
