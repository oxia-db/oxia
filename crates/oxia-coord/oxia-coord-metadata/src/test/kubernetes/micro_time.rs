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

use std::time::Duration;

use super::*;

#[test]
fn test_format_micro_time() {
    let cases = [
        (0, 0, "1970-01-01T00:00:00.000000Z"),
        // Go cuts what is less than a microsecond too
        (951_782_399, 999_999_999, "2000-02-28T23:59:59.999999Z"),
        (951_782_400, 0, "2000-02-29T00:00:00.000000Z"),
        (951_868_800, 1_000, "2000-03-01T00:00:00.000001Z"),
        (1_798_761_599, 0, "2026-12-31T23:59:59.000000Z"),
        (1_798_416_723, 593_610_000, "2026-12-28T00:12:03.593610Z"),
        (4_107_542_400, 0, "2100-03-01T00:00:00.000000Z"),
    ];
    for (seconds, nanos, expected) in cases {
        let time = UNIX_EPOCH + Duration::new(seconds, nanos);
        assert_eq!(format_micro_time(time), expected);
    }
}

#[test]
fn test_format_micro_time_before_1970() {
    let time = UNIX_EPOCH - Duration::from_secs(1);
    assert_eq!(format_micro_time(time), "1970-01-01T00:00:00.000000Z");
}
