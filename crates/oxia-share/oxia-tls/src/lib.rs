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

//! The security of the connections, from `common/security`: the options of
//! TLS, and the configurations of rustls that they make, as Go's make those of
//! `crypto/tls`.
//!
//! rustls speaks TLS 1.2 and 1.3 only, the versions that Go's options allow.
//! Its configurations differ from Go's where rustls has no equivalent: the
//! cipher suites are those of rustls's provider on ring, of which the options
//! keep the TLS 1.2 ones that they list, as Go does; and a client names the
//! server it expects beside its configuration, in [`ClientTlsConfig`].

mod error;
mod key_pair_files;
mod skip_server_verification;
#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    dead_code,
    clippy::unwrap_used,
    clippy::must_use_candidate,
    clippy::wildcard_imports
)]
#[path = "test/lib/mod.rs"]
pub mod tests;
mod tls_options;

/// rustls, whose configurations the options make.
pub use compio_tls::rustls;

pub use self::error::TlsError;
pub use self::tls_options::{ClientTlsConfig, TlsOptions, VERSION_TLS12, VERSION_TLS13};
