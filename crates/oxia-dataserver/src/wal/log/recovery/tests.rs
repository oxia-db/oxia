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

use crate::wal::log::tests::fixtures::*;

#[test]
fn test_wal_reopen() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..5, "v").await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 4);
        assert_eq!(values(&wal, 0..5).await, expected(0..5, "v"));
    });
}

#[test]
fn test_wal_reopen_keeps_a_new_segment_across_a_crash() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..5, "v").await;
        drop(wal);
        fs.crash();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 4);
        assert_eq!(values(&wal, 0..5).await, expected(0..5, "v"));
    });
}

#[test]
fn test_wal_reopen_after_rollovers() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
        append_entries(&wal, 300..310, PAYLOAD).await;
        crcs_chain(&wal, 0..310).await;
    });
}

#[test]
fn test_wal_rebuilds_missing_index() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();
        let mut removed = 0;
        for name in file_names(&fs, Path::new(DIR)).await {
            if name.ends_with(Codec::V2.idx_extension()) {
                fs.remove(&Path::new(DIR).join(name)).await.unwrap();
                removed += 1;
            }
        }
        assert!(removed > 0);

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
    });
}

#[test]
fn test_wal_recover_after_lost_rolled_over_segment() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        assert!(segments.len() >= 3);
        let (lost, last) = (segments[segments.len() - 2], segments[segments.len() - 1]);
        lose_content(&fs, lost).await;
        fs.remove(&idx_path(last)).await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), lost - 1);
        assert!(
            !list_segments(&fs, Path::new(DIR))
                .await
                .unwrap()
                .contains(&last)
        );
        append_entries(&wal, lost..lost + 10, "recovered").await;
        let mut values_after = expected(0..lost, PAYLOAD);
        values_after.extend(expected(lost..lost + 10, "recovered"));
        assert_eq!(values(&wal, 0..lost + 10).await, values_after);
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), lost + 9);
        assert_eq!(values(&wal, 0..lost + 10).await, values_after);
    });
}

/// A crash of the process between a roll-over and the next sync leaves the
/// segment before the last one short: the entries it had since the last sync
/// were only in memory. The recovery goes on from it, as from an empty one,
/// and the log ends at its last entry. Not in the Go tests.
#[test]
fn test_wal_recover_after_rolled_over_segment_cut_short() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..5, PAYLOAD).await;
        for _ in 0..2 {
            let offset = fill_segment_unsynced(&wal).await;
            wal.append_async(&entry(offset, PAYLOAD), None)
                .await
                .unwrap();
        }
        assert_eq!(wal.state.borrow().pending_close.len(), 2);
        // The files keep what was written, and no more
        drop(wal);

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 4);
        assert_eq!(list_segments(&fs, Path::new(DIR)).await.unwrap(), [0]);
        append_entries(&wal, 5..10, "recovered").await;
        let mut values_after = expected(0..5, PAYLOAD);
        values_after.extend(expected(5..10, "recovered"));
        assert_eq!(values(&wal, 0..10).await, values_after);
        crcs_chain(&wal, 0..10).await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 9);
        assert_eq!(values(&wal, 0..10).await, values_after);
    });
}

/// An index file older than the records of its segment, as a crash can keep
/// from before the segment was reopened for writes, makes a whole segment
/// look short: the recovery rebuilds the index from the records before it
/// deletes anything. Not in the Go tests.
#[test]
fn test_wal_recover_rebuilds_an_index_older_than_its_segment() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..5, PAYLOAD).await;
        wal.close().await.unwrap();
        let older = file_bytes(&fs, &idx_path(0)).await;

        let wal = open(&fs, &runtime, OPTIONS).await;
        let next = fill_segment(&wal).await;
        append_entries(&wal, next..next + 5, PAYLOAD).await;
        wal.close().await.unwrap();
        create_file(&fs, &idx_path(0), &older).await;

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), next + 4);
        assert_eq!(list_segments(&fs, Path::new(DIR)).await.unwrap(), [0, next]);
        forget_recent(&wal);
        let mut values_before = expected_entries(0..next);
        values_before[..5].clone_from_slice(&expected(0..5, PAYLOAD));
        values_before.extend(expected(next..next + 5, PAYLOAD));
        assert_eq!(values(&wal, 0..next + 5).await, values_before);
    });
}

#[test]
fn test_wal_recover_logs_discarded_segment() {
    let (mut lost, mut discarded) = (0, 0);
    let logs = capture_logs(|| {
        simulate(async |fs, runtime| {
            let segments = write_with_lost_preceding(&fs, &runtime).await;
            lost = segments[segments.len() - 2];
            discarded = segments[segments.len() - 1];
            open(&fs, &runtime, SMALL).await;
        });
    });
    assert_eq!(
        logs,
        [
            format!(
                "WARN oxia_dataserver::wal::readonly_segment: The segment index file is missing or corrupted and the index is being rebuilt. path=wal/{lost}.idxx"
            ),
            format!(
                "WARN oxia_dataserver::wal::log::recovery: Discarding trailing wal segment that follows a segment with missing entries. wal_path=wal base_offset={discarded}"
            ),
        ]
    );
}

#[test]
fn test_wal_recover_after_all_segments_lost() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        assert!(segments.len() >= 3);
        for segment in segments {
            lose_content(&fs, segment).await;
        }

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        assert_eq!(list_segments(&fs, Path::new(DIR)).await.unwrap(), [0]);
        append_entries(&wal, 0..10, "entry").await;
        assert_eq!(values(&wal, 0..10).await, expected(0..10, "entry"));
    });
}

#[test]
fn test_wal_discarded_entries_not_resurrected() {
    simulate(async |fs, runtime| {
        let commit_offset: CommitOffset = Rc::new(|| 2);
        let open_committed = async || {
            Wal::open(
                fs.clone(),
                runtime.clone(),
                Path::new(DIR),
                OPTIONS,
                Some(commit_offset.clone()),
                &[],
            )
            .await
            .unwrap()
        };
        let wal = open_committed().await;
        for i in 0..=5 {
            wal.append(&entry(i, &format!("term-1-entry-{i}")))
                .await
                .unwrap();
        }
        wal.close().await.unwrap();
        corrupt(&fs, &txn_path(0), b"term-1-entry-3").await;

        let wal = open_committed().await;
        assert_eq!(wal.last_offset(), 2);
        wal.append(&entry(3, "term-2-entry-3")).await.unwrap();
        wal.close().await.unwrap();

        let wal = open_committed().await;
        assert_eq!(wal.last_offset(), 3);
        assert_eq!(
            values(&wal, 0..4).await,
            [
                "term-1-entry-0",
                "term-1-entry-1",
                "term-1-entry-2",
                "term-2-entry-3"
            ]
        );
    });
}

#[test]
fn test_wal_open_fails_on_malformed_segment_name() {
    simulate(async |fs, runtime| {
        create_file(
            &fs,
            &Path::new(DIR).join(format!("segment{}", Codec::V2.txn_extension())),
            &[],
        )
        .await;
        let err = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            OPTIONS,
            None,
            &[],
        )
        .await
        .unwrap_err();
        assert!(matches!(err, WalError::InvalidSegmentName { .. }), "{err}");
    });
}

#[test]
fn test_wal_open_fails_when_preceding_segment_is_corrupted() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        let preceding = segments[segments.len() - 2];
        let last = preceding_last(&segments);
        corrupt(&fs, &txn_path(preceding), format!("v-{last}").as_bytes()).await;

        let err = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            SMALL,
            None,
            &[],
        )
        .await
        .unwrap_err();
        assert!(matches!(err, WalError::Record { .. }), "{err}");
    });
}

#[test]
fn test_wal_open_fails_when_trailing_segment_cannot_be_discarded() {
    simulate(async |fs, runtime| {
        let segments = write_with_lost_preceding(&fs, &runtime).await;
        let trailing = segments[segments.len() - 1];
        let faulty = FaultFs::new(
            fs.clone(),
            txn_path(trailing).to_str().unwrap(),
            Fault::Remove,
        );
        let err = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert!(
            list_segments(&fs, Path::new(DIR))
                .await
                .unwrap()
                .contains(&trailing)
        );
    });
}

#[test]
fn test_wal_open_fails_when_trailing_segment_cannot_be_statted() {
    simulate(async |fs, runtime| {
        let segments = write_with_lost_preceding(&fs, &runtime).await;
        let preceding = segments[segments.len() - 2];
        let faulty = FaultFs::new(
            fs.clone(),
            txn_path(preceding).to_str().unwrap(),
            Fault::Len,
        );
        let err = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
    });
}
