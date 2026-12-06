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

/// The bytes that Go's `url.PathEscape` keeps as they are, of the 256 that it
/// was given one by one. It escaped each of the others as `%XX`, in upper case.
const KEPT: &[u8] = b"$&+-.0123456789:=@ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz~";

/// A segment is escaped as Go's `url.PathEscape` escapes it, which gave these
/// escapes, and appended to what the buffer holds.
#[test]
fn test_path_escape() {
    for byte in 0..=u8::MAX {
        let mut escaped = Vec::new();
        path_escape(&[byte], &mut escaped);
        let expected = match KEPT.contains(&byte) {
            true => vec![byte],
            false => format!("%{byte:02X}").into_bytes(),
        };
        assert_eq!(escaped, expected, "{byte:#04x}");
    }

    let cases: [(&[u8], &str); 5] = [
        ("a/b c%é".as_bytes(), "a%2Fb%20c%25%C3%A9"),
        (b"/r/007", "%2Fr%2F007"),
        (b"e", "e"),
        (b"", ""),
        (b"a+b=c@d:e$f&g;h,i?j#k", "a+b=c@d:e$f&g%3Bh%2Ci%3Fj%23k"),
    ];
    for (segment, expected) in cases {
        let mut escaped = b"key/".to_vec();
        path_escape(segment, &mut escaped);
        let expected = format!("key/{expected}");
        assert_eq!(escaped, expected.as_bytes(), "{}", segment.escape_ascii());
    }
}

/// A segment is unescaped as Go's `url.PathUnescape` unescapes it, which gave
/// these results, `None` where it failed, and every byte escaped unescapes
/// back to itself.
#[test]
fn test_path_unescape() {
    let cases: [(&[u8], Option<&[u8]>); 18] = [
        (b"", Some(b"")),
        (b"%", None),
        (b"%2", None),
        (b"%zz", None),
        (b"%2z", None),
        (b"%z2", None),
        (b"%G0", None),
        (b"%%41", None),
        (b"%41%", None),
        (b"%2f", Some(b"/")),
        (b"%2F", Some(b"/")),
        (b"a%2Fb%2fc", Some(b"a/b/c")),
        (b"a%20b", Some(b"a b")),
        (b"+", Some(b"+")),
        (b"%e9", Some(b"\xe9")),
        (b"%00", Some(b"\x00")),
        (b"\xff", Some(b"\xff")),
        (b"/x/y", Some(b"/x/y")),
    ];
    for (escaped, expected) in cases {
        let mut unescaped = Vec::new();
        let result = path_unescape(escaped, &mut unescaped).map(|()| unescaped);
        assert_eq!(result.as_deref(), expected, "{}", escaped.escape_ascii());
    }

    let all: Vec<u8> = (0..=u8::MAX).collect();
    let mut escaped = Vec::new();
    path_escape(&all, &mut escaped);
    let mut unescaped = b"key/".to_vec();
    assert_eq!(path_unescape(&escaped, &mut unescaped), Some(()));
    assert_eq!(unescaped, [b"key/", &all[..]].concat());
}
