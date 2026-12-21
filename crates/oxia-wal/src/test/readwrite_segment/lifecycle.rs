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

use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::WalError;
use crate::readwrite_segment::tests::fixtures::open;
use crate::segment_config::tests::read_text;

#[test]
fn test_read_write_segment() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), -1);

        rw.append(0, b"entry-0").unwrap();
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), 0);

        rw.flush().await.unwrap();

        rw.append(1, b"entry-1").unwrap();
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), 1);

        rw.close().await.unwrap();

        // Reopened, it recovers its records
        let rw = open(&fs, 0, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), 1);
        assert_eq!(read_text(&rw, 0).await, "entry-0");
        assert_eq!(read_text(&rw, 1).await, "entry-1");
        rw.close().await.unwrap();
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_non_zero() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 5, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 5);
        assert_eq!(rw.last_offset(), 4);

        rw.append(5, b"entry-0").unwrap();
        assert_eq!(rw.last_offset(), 5);
        rw.flush().await.unwrap();
        rw.append(6, b"entry-1").unwrap();
        assert_eq!(rw.last_offset(), 6);

        for offset in [4, 8] {
            let err = rw.append(offset, b"entry").unwrap_err();
            assert!(
                matches!(err, WalError::InvalidNextOffset { expected: 7, .. }),
                "{err}"
            );
            assert_eq!(rw.base_offset(), 5);
            assert_eq!(rw.last_offset(), 6);
        }
        rw.close().await.unwrap();

        let rw = open(&fs, 5, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 5);
        assert_eq!(rw.last_offset(), 6);
        assert_eq!(read_text(&rw, 6).await, "entry-1");
    })
    .expect("compio starts");
}
