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

use super::*;

/// Addresses, and the message of Go's `ValidateAuthorityAddress` for each, as
/// a run of it printed them: None for an address it accepts. They go through
/// every refusal of Go's `net.SplitHostPort`.
const GO_MESSAGES: &[(&str, Option<&str>)] = &[
    ("localhost:6649", None),
    ("server1.example.com:6649", None),
    ("192.168.1.1:6649", None),
    ("[::1]:6649", None),
    ("host:", None),
    (
        "http://evil:6649",
        Some(r#"authority address "http://evil:6649" must not contain a scheme"#),
    ),
    (
        "https://evil:6649",
        Some(r#"authority address "https://evil:6649" must not contain a scheme"#),
    ),
    (
        "tls://a/b",
        Some(r#"authority address "tls://a/b" must not contain a scheme"#),
    ),
    (
        "host:6649/path",
        Some(r#"authority address "host:6649/path" must not contain a path"#),
    ),
    (
        "a/b?c#d",
        Some(r#"authority address "a/b?c#d" must not contain a path"#),
    ),
    (
        "host:6649?param=value",
        Some(r#"authority address "host:6649?param=value" must not contain a query string"#),
    ),
    (
        "host:6649#fragment",
        Some(r#"authority address "host:6649#fragment" must not contain a fragment"#),
    ),
    (
        ":6649",
        Some(r#"authority address ":6649" has an empty host"#),
    ),
    (":", Some(r#"authority address ":" has an empty host"#)),
    (
        "[]:1",
        Some(r#"authority address "[]:1" has an empty host"#),
    ),
    (
        "host",
        Some(
            r#"authority address "host" is not a valid host:port pair: address host: missing port in address"#,
        ),
    ),
    (
        "",
        Some(r#"authority address "" is not a valid host:port pair: missing port in address"#),
    ),
    (
        "[::1:80",
        Some(
            r#"authority address "[::1:80" is not a valid host:port pair: address [::1:80: missing ']' in address"#,
        ),
    ),
    (
        "[::1]",
        Some(
            r#"authority address "[::1]" is not a valid host:port pair: address [::1]: missing port in address"#,
        ),
    ),
    (
        "[::1]:1:2",
        Some(
            r#"authority address "[::1]:1:2" is not a valid host:port pair: address [::1]:1:2: too many colons in address"#,
        ),
    ),
    (
        "[::1]x:1",
        Some(
            r#"authority address "[::1]x:1" is not a valid host:port pair: address [::1]x:1: missing port in address"#,
        ),
    ),
    (
        "a:b:1",
        Some(
            r#"authority address "a:b:1" is not a valid host:port pair: address a:b:1: too many colons in address"#,
        ),
    ),
    (
        "a[b:1",
        Some(
            r#"authority address "a[b:1" is not a valid host:port pair: address a[b:1: unexpected '[' in address"#,
        ),
    ),
    (
        "[a[b]:1",
        Some(
            r#"authority address "[a[b]:1" is not a valid host:port pair: address [a[b]:1: unexpected '[' in address"#,
        ),
    ),
    (
        "a]b:1",
        Some(
            r#"authority address "a]b:1" is not a valid host:port pair: address a]b:1: unexpected ']' in address"#,
        ),
    ),
    (
        "[a]:1]",
        Some(
            r#"authority address "[a]:1]" is not a valid host:port pair: address [a]:1]: unexpected ']' in address"#,
        ),
    ),
];

#[test]
fn test_get_authority() {
    assert_eq!(from_header(Some("host:6648")), Ok("host:6648"));

    let err = from_header(Some("tls://host:6648")).unwrap_err();
    assert_eq!(
        err,
        AuthorityError::Invalid {
            address: "tls://host:6648".to_owned(),
            problem: Problem::Scheme,
        }
    );

    // A request without the authority in its metadata, or without metadata
    assert_eq!(from_header(None), Err(AuthorityError::NotIdentified));
    // An empty authority is one, which is not a host:port pair, as Go's lookup
    // finds a value
    let err = from_header(Some("")).unwrap_err();
    let problem = Problem::NotHostPort("missing port in address");
    let address = String::new();
    assert_eq!(err, AuthorityError::Invalid { address, problem });
    assert_eq!(
        AuthorityError::NotIdentified.to_string(),
        "authority not identified"
    );
}

#[test]
fn test_validate_authority_address() {
    let cases = [
        ("valid host:port", "localhost:6649", None),
        ("valid hostname:port", "server1.example.com:6649", None),
        ("valid IP:port", "192.168.1.1:6649", None),
        (
            "scheme injection http",
            "http://evil:6649",
            Some("must not contain a scheme"),
        ),
        (
            "scheme injection https",
            "https://evil:6649",
            Some("must not contain a scheme"),
        ),
        (
            "path injection",
            "host:6649/path",
            Some("must not contain a path"),
        ),
        (
            "query injection",
            "host:6649?param=value",
            Some("must not contain a query string"),
        ),
        (
            "fragment injection",
            "host:6649#fragment",
            Some("must not contain a fragment"),
        ),
        ("empty host", ":6649", Some("has an empty host")),
        ("missing port", "host", Some("not a valid host:port pair")),
    ];
    for (name, address, message) in cases {
        let result = validate_authority_address(address);
        match message {
            None => assert_eq!(result, Ok(()), "{name}"),
            Some(message) => {
                let err = result.expect_err(name).to_string();
                assert!(err.contains(message), "{name}: {err}");
            }
        }
    }
}

#[test]
fn test_validate_authority_address_gives_go_messages() {
    for &(address, message) in GO_MESSAGES {
        let result = validate_authority_address(address).map_err(|err| err.to_string());
        assert_eq!(result.err().as_deref(), message, "{address:?}");
    }
}

#[test]
fn test_strip_authority_scheme() {
    assert_eq!(
        strip_authority_scheme("tls://example.com:6648"),
        "example.com:6648"
    );
    assert_eq!(
        strip_authority_scheme("example.com:6648"),
        "example.com:6648"
    );
    // Only the first scheme goes, as the run of Go's showed
    assert_eq!(strip_authority_scheme("a://b://c"), "b://c");
    assert_eq!(strip_authority_scheme("://x"), "x");
    assert_eq!(strip_authority_scheme(""), "");
}
