// Copyright 2026 The Oxia Authors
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

//! The authentication of the calls, from `oxiad/common/rpc/auth`: the options
//! of a port, the interface of the providers that check a token and their
//! construction from the options, the cache of the tokens they verified, the
//! interceptor that checks the bearer token of each call, and the OIDC
//! provider.

mod auth;
pub mod http;
mod interceptor;
pub mod key_set;
pub mod oidc;
mod token_cache;
pub mod verifier;

pub use auth::*;
