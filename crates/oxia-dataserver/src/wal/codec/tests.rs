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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use std::collections::BTreeSet;
use std::hint::black_box;
use std::path::Path;
use std::{fs, ptr};

use buffa::Message;
use oxia_common::crc::Checksum;
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::LogEntry;
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

/// The segment and the index that each Go codec writes, from
/// `TestCodecGolden` in `codec_test.go`.
const GOLDEN: [(Codec, &[u8], &[u8]); 2] = [
    (
        Codec::V1,
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../oxiad/dataserver/wal/codec/testdata/0.txn"
        )),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../oxiad/dataserver/wal/codec/testdata/0.idx"
        )),
    ),
    (
        Codec::V2,
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../oxiad/dataserver/wal/codec/testdata/0.txnx"
        )),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../oxiad/dataserver/wal/codec/testdata/0.idxx"
        )),
    ),
];

/// As `goldenPayloadSizes` in the Go test.
const GOLDEN_PAYLOAD_SIZES: [usize; 17] = [
    1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4096,
];

/// As `goldenPreviousCrc` in the Go test.
const GOLDEN_PREVIOUS_CRC: u32 = 0x0a1b_2c3d;

/// The logs that the Go log writes, from `TestWalGolden` in `wal_test.go`, in
/// a directory per shard.
pub(in crate::wal) const GO_LOGS_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/wal/testdata/default"
);

/// As the logs of `TestWalGolden`, by shard: the format of each segment, and
/// the number of entries.
pub(in crate::wal) const GO_LOGS: [(&[Codec], i64); 2] = [
    (&[Codec::V2, Codec::V2, Codec::V2], 20),
    (&[Codec::V1, Codec::V2], 12),
];

/// As `goldenSegmentSize` in the Go test.
pub(in crate::wal) const GO_LOG_SEGMENT_SIZE: usize = 512;

/// As `goldenTimestamp` in the Go test.
const GO_LOG_TIMESTAMP: u64 = 1_767_225_600_000;

/// The Rust codec writes the bytes that the Go one writes, and reads them back.
#[test]
fn test_codec_golden() {
    for (codec, segment, index_file) in GOLDEN {
        let mut written = Vec::new();
        let mut index = Vec::new();
        let mut previous_crc = GOLDEN_PREVIOUS_CRC;
        for (i, &size) in GOLDEN_PAYLOAD_SIZES.iter().enumerate() {
            index.extend_from_slice(&position(&written).to_be_bytes());
            previous_crc =
                codec.append_record(&mut written, previous_crc, &golden_payload(i, size));
        }
        let records_end = position(&written);
        written.resize(written.len() + codec.header_size() as usize, 0);
        assert_eq!(written, segment, "{codec:?}");
        let mut written_index_file = Vec::new();
        codec.encode_index(&index, &mut written_index_file);
        assert_eq!(written_index_file, index_file, "{codec:?}");

        let mut recovered = Vec::new();
        let recovery = codec.recover_index(segment, 0, 0, None, &mut recovered);
        let expected = Recovery {
            last_crc: previous_crc,
            end: records_end,
            last_entry_offset: 16,
            discarded: None,
        };
        assert_eq!(recovery, Ok(expected), "{codec:?}");
        assert_eq!(Ok(&recovered[..]), codec.decode_index(index_file));
        let mut previous_crc = match codec {
            Codec::V1 => 0,
            Codec::V2 => GOLDEN_PREVIOUS_CRC,
        };
        for (i, &size) in GOLDEN_PAYLOAD_SIZES.iter().enumerate() {
            let record = codec.read_record(segment, read_u32(&recovered, i * 4));
            let record = record.unwrap();
            assert_eq!(record.payload, golden_payload(i, size));
            assert_eq!(record.previous_crc, previous_crc);
            previous_crc = record.payload_crc;
        }

        // A full segment ends with less than a header after its last record
        let full = &segment[..segment.len() - 1];
        let recovery = codec.recover_index(full, 0, 0, None, &mut Vec::new());
        assert_eq!(recovery, Ok(expected), "{codec:?}");
    }
}

/// The Rust codec reads whole the logs that the Go log writes, and writes the
/// same entries to the same files: in each segment, the records, chained across
/// segments, then zeros to its size, and its index.
#[test]
fn test_codec_go_logs() {
    let shards: BTreeSet<String> = (0..GO_LOGS.len())
        .map(|shard| format!("shard-{shard}"))
        .collect();
    assert_eq!(file_names(Path::new(GO_LOGS_DIR)), shards);
    for (shard, (formats, entries)) in GO_LOGS.into_iter().enumerate() {
        let dir = Path::new(GO_LOGS_DIR).join(format!("shard-{shard}"));
        let segments = log_segments(&dir);
        let segment_formats: Vec<Codec> = segments.iter().map(|&(_, codec)| codec).collect();
        assert_eq!(segment_formats, formats, "shard {shard}");

        // The chain starts at zero in a new log
        let mut previous_crc = 0;
        let mut next_entry = 0;
        for (i, &(base, codec)) in segments.iter().enumerate() {
            let context = format!("shard {shard}, segment {base}");
            let read = |extension| fs::read(dir.join(format!("{base}{extension}"))).unwrap();
            let segment = read(codec.txn_extension());
            let index_file = read(codec.idx_extension());
            // A segment is named after its first entry, the one after the last
            // entry of the segment before
            assert_eq!(base, next_entry, "{context}");
            assert_eq!(segment.len(), GO_LOG_SEGMENT_SIZE + 1, "{context}");

            // Its index is the one that the recovery rebuilds, which keeps
            // every record
            let mut index = Vec::new();
            let recovery = codec.recover_index(&segment, 0, base, None, &mut index);
            let recovery = recovery.unwrap();
            assert_eq!(recovery.discarded, None, "{context}");
            assert_eq!(codec.decode_index(&index_file), Ok(&index[..]), "{context}");

            // Each record holds the entry that Rust encodes to the same bytes,
            // chained after the record before it
            let mut written = Vec::new();
            let mut written_index = Vec::new();
            for entry_offset in base..=recovery.last_entry_offset {
                let entry = go_log_entry(entry_offset);
                let payload = entry.encode_to_vec();
                written_index.extend_from_slice(&position(&written).to_be_bytes());
                let record = codec.read_record(&segment, position(&written)).unwrap();
                assert_eq!(
                    LogEntry::decode_from_slice(record.payload).as_ref(),
                    Ok(&entry),
                    "{context}"
                );
                assert_eq!(record.payload, payload, "{context}");
                assert_eq!(record.previous_crc, previous_crc, "{context}");
                previous_crc = codec.append_record(&mut written, previous_crc, &payload);
                assert_eq!(record.payload_crc, previous_crc, "{context}");
            }
            assert_eq!(recovery.end, position(&written), "{context}");
            next_entry = recovery.last_entry_offset + 1;

            // A segment is full when the next entry doesn't fit in it
            if i + 1 < segments.len() {
                let next = go_log_entry(next_entry).encode_to_vec();
                let end = written.len() + codec.header_size() as usize + next.len();
                assert!(end > GO_LOG_SEGMENT_SIZE, "{context}");
            }

            written.resize(segment.len(), 0);
            assert_eq!(written, segment, "{context}");
            let mut written_index_file = Vec::new();
            codec.encode_index(&written_index, &mut written_index_file);
            assert_eq!(written_index_file, index_file, "{context}");
        }
        assert_eq!(next_entry, entries, "shard {shard}");
    }
}

/// A segment's files are named after its format, which the log looks for
/// newest first.
#[test]
fn test_codec_extensions() {
    assert_eq!(Codec::LATEST, Codec::V2);
    assert_eq!(Codec::SUPPORTED, [Codec::V2, Codec::V1]);
    assert_eq!(Codec::V1.txn_extension(), ".txn");
    assert_eq!(Codec::V1.idx_extension(), ".idx");
    assert_eq!(Codec::V2.txn_extension(), ".txnx");
    assert_eq!(Codec::V2.idx_extension(), ".idxx");
}

/// Reading, writing and recovering allocate nothing once the caller's vectors
/// have room, and a record's payload is in the segment, not a copy (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_codec_does_not_allocate() {
    for codec in Codec::SUPPORTED {
        let mut segment = Vec::with_capacity(1024);
        let (n, crc) = allocated_bytes(|| codec.append_record(&mut segment, 1, &[7; 100]));
        assert_eq!(n, 0);
        segment.resize(segment.len() + codec.header_size() as usize, 0);

        let (n, record) = allocated_bytes(|| codec.read_record(black_box(&segment), 0));
        assert_eq!(n, 0);
        let payload = record.unwrap().payload;
        assert!(ptr::eq(
            payload,
            &segment[codec.header_size() as usize..][..100]
        ));
        let (n, error) = allocated_bytes(|| codec.read_record(black_box(&segment), 1000));
        assert_eq!(n, 0);
        assert!(error.is_err());

        let mut index = Vec::with_capacity(16);
        let (n, recovery) =
            allocated_bytes(|| codec.recover_index(&segment, 0, 0, None, &mut index));
        assert_eq!(n, 0);
        assert_eq!(recovery.map(|recovery| recovery.last_crc), Ok(crc));

        let mut file = Vec::with_capacity(16);
        let (n, ()) = allocated_bytes(|| codec.encode_index(&index, &mut file));
        assert_eq!(n, 0);
        let (n, decoded) = allocated_bytes(|| codec.decode_index(black_box(&file)));
        assert_eq!(n, 0);
        assert_eq!(decoded, Ok(&index[..]));
    }
}

/// A V2 record cut short, or corrupted, above the commit offset was never
/// acknowledged: the recovery discards it, with everything after it.
#[test]
fn test_codec_recover_index_discards_uncommitted_corruption() {
    let (records, segments) = segments_with_a_bad_last_record();
    for segment in segments {
        let error = Codec::V2.read_record(&segment, records[2].0).unwrap_err();
        let mut index = Vec::new();
        let recovery = Codec::V2.recover_index(&segment, 0, 10, Some(11), &mut index);
        let expected = Recovery {
            last_crc: records[1].1,
            end: records[2].0,
            last_entry_offset: 11,
            discarded: Some(error),
        };
        assert_eq!(recovery, Ok(expected));
        assert_eq!(index, positions(&records[..2]));
    }
}

/// A V2 record cut short, or corrupted, at or below the commit offset may have
/// been acknowledged, and so may any with no commit offset: the recovery
/// fails.
#[test]
fn test_codec_recover_index_fails_at_committed_corruption() {
    let (records, segments) = segments_with_a_bad_last_record();
    for segment in segments {
        let error = Codec::V2.read_record(&segment, records[2].0).unwrap_err();
        for commit_offset in [Some(12), Some(13), None] {
            let recovery = Codec::V2.recover_index(&segment, 0, 10, commit_offset, &mut Vec::new());
            let expected = RecoveryError {
                entry_offset: 12,
                error,
            };
            assert_eq!(recovery, Err(expected), "{commit_offset:?}");
        }
    }
}

#[test]
fn test_error_display() {
    let overflow = CodecError::Overflow { end: 20, len: 16 };
    assert_eq!(
        overflow.to_string(),
        "offset overflow: the record ends at 20, past the end of the buffer at 16"
    );
    assert_eq!(CodecError::EmptyPayload.to_string(), "empty payload");
    let corrupted = CodecError::Corrupted {
        stored: 0xa282_ead8,
        computed: 1,
    };
    assert_eq!(
        corrupted.to_string(),
        "data corrupted: stored CRC 0xa282ead8, computed 0x00000001"
    );
    assert_eq!(
        CodecError::EmptyIndex { len: 4 }.to_string(),
        "data corrupted: an index file of 4 bytes has no entries"
    );
    let recovery_error = RecoveryError {
        entry_offset: 12,
        error: overflow,
    };
    assert_eq!(
        recovery_error.to_string(),
        "entry 12: offset overflow: the record ends at 20, past the end of the buffer at 16"
    );
}

#[test]
fn test_v1_get_header_size() {
    assert_eq!(Codec::V1.header_size(), 4);
}

#[test]
fn test_v1_codec() {
    let mut buf = Vec::new();
    let payload = [1];
    Codec::V1.append_record(&mut buf, 0, &payload);
    let record_size = buf.len();
    assert_eq!(record_size, 5);
    buf.resize(100, 0);

    let record = Codec::V1.read_record(&buf, 0).unwrap();
    assert_eq!(record.payload.len(), record_size - 4);
    assert_eq!(record.payload, payload);
}

#[test]
fn test_v1_breaking_point_size_overflow() {
    let mut buf = segment_with_one_record(Codec::V1);
    // A size this close to the u32 max wraps once the header size is added to it
    buf[..4].copy_from_slice(&u32::MAX.to_be_bytes());

    let record = Codec::V1.read_record(&buf, 0);
    assert!(matches!(record, Err(CodecError::Overflow { .. })));
}

#[test]
fn test_v1_breaking_point_partial_header() {
    let buf = segment_with_one_record(Codec::V1);

    // An offset with fewer bytes than a header behind it has no header
    let record = Codec::V1.read_record(&buf, 99);
    assert!(matches!(record, Err(CodecError::Overflow { .. })));
}

#[test]
fn test_v1_recover_index_with_size_overflow() {
    let mut buf = segment_with_one_record(Codec::V1);
    // The header size plus this size wraps to exactly 0 in 32 bits, so the
    // recovery must not stay where it is
    let size = u32::MAX - Codec::V1.header_size() + 1;
    buf[..4].copy_from_slice(&size.to_be_bytes());

    let mut index = Vec::new();
    let recovery = Codec::V1
        .recover_index(&buf, 0, 0, None, &mut index)
        .unwrap();
    assert!(index.is_empty());
    assert_eq!(recovery.end, 0);
    assert_eq!(recovery.last_entry_offset, -1);
}

#[test]
fn test_v1_write_read_index() {
    check_write_read_index(Codec::V1);
}

#[test]
fn test_v1_read_empty_index() {
    let mut file = Vec::new();
    Codec::V1.encode_index(&[], &mut file);

    let index = Codec::V1.decode_index(&file);
    assert_eq!(index, Err(CodecError::EmptyIndex { len: 0 }));
}

#[test]
fn test_v1_recover_index() {
    check_recover_index(Codec::V1, 100);
}

#[test]
fn test_v1_read_record_with_validation_rejects_truncated_header() {
    let record = Codec::V1.read_record(&[0; 2], 0);
    assert!(matches!(record, Err(CodecError::Overflow { .. })));
}

#[test]
fn test_v2_get_header_size() {
    assert_eq!(Codec::V2.header_size(), 12);
}

#[test]
fn test_v2_codec() {
    let mut buf = Vec::new();
    let payload = [1];
    Codec::V2.append_record(&mut buf, 0, &payload);
    let record_size = buf.len();
    assert_eq!(record_size, 13);
    buf.resize(100, 0);

    let record = Codec::V2.read_record(&buf, 0).unwrap();
    assert_eq!(record.previous_crc, 0);
    assert_eq!(record.payload_crc, Checksum(0).update(&payload).value());
    assert_eq!(record.payload.len(), record_size - 12);
    assert_eq!(record.payload, payload);
}

#[test]
fn test_v2_crc() {
    let payloads = one_byte_payloads();
    let mut buf = Vec::new();
    let records = append_records(Codec::V2, &mut buf, 0, &payloads);
    buf.resize(1000, 0);

    // The CRCs chain
    let mut expected_checksum = 0;
    for (&(position, _), payload) in records.iter().zip(&payloads) {
        let record = Codec::V2.read_record(&buf, position).unwrap();
        assert_eq!(record.previous_crc, expected_checksum);
        let expected_payload_checksum = Checksum(expected_checksum).update(payload).value();
        assert_eq!(record.payload_crc, expected_payload_checksum);
        assert_eq!(record.payload, payload);
        expected_checksum = expected_payload_checksum;
    }
}

#[test]
fn test_v2_crc_consistency() {
    let payloads = one_byte_payloads();
    let mut buf1 = Vec::new();
    let mut buf2 = Vec::new();
    let records1 = append_records(Codec::V2, &mut buf1, 0, &payloads);
    let records2 = append_records(Codec::V2, &mut buf2, 0, &payloads);

    let last1 = Codec::V2.read_record(&buf1, records1[9].0).unwrap();
    let last2 = Codec::V2.read_record(&buf2, records2[9].0).unwrap();
    assert_eq!(last1.payload_crc, last2.payload_crc);
}

#[test]
fn test_v2_deviating_crc() {
    let deviating_index = 5;
    let payloads1 = one_byte_payloads();
    let mut payloads2 = payloads1.clone();
    payloads2[deviating_index] = [128];
    let mut buf1 = Vec::new();
    let mut buf2 = Vec::new();
    let records1 = append_records(Codec::V2, &mut buf1, 0, &payloads1);
    let records2 = append_records(Codec::V2, &mut buf2, 0, &payloads2);

    let crcs = |buf: &[u8], records: &[(u32, u32)]| -> Vec<u32> {
        let read = |&(position, _)| Codec::V2.read_record(buf, position).unwrap();
        records
            .iter()
            .map(|record| read(record).payload_crc)
            .collect()
    };
    let crcs1 = crcs(&buf1, &records1);
    let crcs2 = crcs(&buf2, &records2);
    assert_ne!(crcs1.last(), crcs2.last());
    assert_eq!(crcs1.len(), crcs2.len());

    // The first CRC that differs is the one of the deviating record
    let actual_deviating_index = crcs1
        .iter()
        .zip(&crcs2)
        .position(|(crc1, crc2)| crc1 != crc2);
    assert_eq!(actual_deviating_index, Some(deviating_index));
}

#[test]
fn test_v2_breaking_point_size() {
    let mut buf = segment_with_one_record(Codec::V2);
    buf[..4].copy_from_slice(&123_123_u32.to_be_bytes());

    let record = Codec::V2.read_record(&buf, 0);
    assert!(matches!(record, Err(CodecError::Overflow { .. })));
}

#[test]
fn test_v2_breaking_point_size_overflow() {
    let mut buf = segment_with_one_record(Codec::V2);
    // A size this close to the u32 max wraps once the header size is added to it
    buf[..4].copy_from_slice(&u32::MAX.to_be_bytes());

    let record = Codec::V2.read_record(&buf, 0);
    assert!(matches!(record, Err(CodecError::Overflow { .. })));
}

#[test]
fn test_v2_breaking_point_partial_header() {
    let buf = segment_with_one_record(Codec::V2);

    // An offset with fewer bytes than a header behind it has no header
    for offset in [99, 100 - 12 + 1] {
        let record = Codec::V2.read_record(&buf, offset);
        assert!(
            matches!(record, Err(CodecError::Overflow { .. })),
            "{offset}"
        );
    }
}

#[test]
fn test_v2_breaking_point_previous_crc() {
    let mut buf = segment_with_one_record(Codec::V2);
    buf[4..8].copy_from_slice(&123_123_u32.to_be_bytes());

    let record = Codec::V2.read_record(&buf, 0);
    assert!(matches!(record, Err(CodecError::Corrupted { .. })));
}

#[test]
fn test_v2_breaking_point_payload_crc() {
    let mut buf = segment_with_one_record(Codec::V2);
    buf[8..12].copy_from_slice(&123_123_u32.to_be_bytes());

    let record = Codec::V2.read_record(&buf, 0);
    assert!(matches!(record, Err(CodecError::Corrupted { .. })));
}

#[test]
fn test_v2_breaking_point_payload() {
    let mut buf = segment_with_one_record(Codec::V2);
    buf[12..16].copy_from_slice(&1_231_242_u32.to_be_bytes());

    let record = Codec::V2.read_record(&buf, 0);
    assert!(matches!(record, Err(CodecError::Corrupted { .. })));
}

#[test]
fn test_v2_write_read_index() {
    check_write_read_index(Codec::V2);
}

#[test]
fn test_v2_recover_index() {
    check_recover_index(Codec::V2, 200);
}

#[test]
fn test_v2_index_broken() {
    let mut file = Vec::new();
    Codec::V2.encode_index(&index_of_five_positions(), &mut file);

    // Bytes that are no index, over the CRC and the first positions
    file[..16].copy_from_slice(&[0xab; 16]);
    let index = Codec::V2.decode_index(&file);
    assert!(matches!(index, Err(CodecError::Corrupted { .. })));
}

#[test]
fn test_v2_read_empty_index() {
    let mut file = Vec::new();
    Codec::V2.encode_index(&[], &mut file);

    let index = Codec::V2.decode_index(&file);
    assert_eq!(index, Err(CodecError::EmptyIndex { len: 4 }));
}

#[test]
fn test_v2_read_empty_index_file() {
    let index = Codec::V2.decode_index(&[]);
    assert_eq!(index, Err(CodecError::EmptyIndex { len: 0 }));
}

#[test]
fn test_v2_read_short_index() {
    // Shorter than the header, which is 4 bytes
    let index = Codec::V2.decode_index(&[0x00, 0x01]);
    assert_eq!(index, Err(CodecError::EmptyIndex { len: 2 }));
}

#[test]
fn test_v2_read_with_validation() {
    let len = 15;
    let payload = vec![b'A'; len - 12];
    let mut buf = Vec::new();
    let written_crc = Codec::V2.append_record(&mut buf, 0, &payload);
    assert_eq!(buf.len(), len);

    let record = Codec::V2.read_record(&buf, 0).unwrap();
    assert_eq!(record.payload_crc, written_crc);
}

#[test]
fn test_v2_recovery_with_not_enough_buf() {
    let len = 16;
    let payload = vec![b'A'; len - 12 - 1];
    let mut buf = Vec::new();
    let written_crc = Codec::V2.append_record(&mut buf, 0, &payload);
    buf.resize(len, 0);

    let recovery = Codec::V2
        .recover_index(&buf, 0, 0, None, &mut Vec::new())
        .unwrap();
    assert_eq!(recovery.last_crc, written_crc);
    assert_eq!(recovery.last_entry_offset, 0);
}

/// The names of the files in `dir`.
pub(in crate::wal) fn file_names(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// The segments of the log in `dir`, by their first entry, from the names of
/// its files, after checking that each has its index, in the same format, and
/// that the directory holds nothing else.
pub(in crate::wal) fn log_segments(dir: &Path) -> Vec<(i64, Codec)> {
    let names = file_names(dir);
    let mut segments: Vec<(i64, Codec)> = names
        .iter()
        .filter_map(|name| {
            let (base, extension) = name.split_at(name.find('.')?);
            let codec = Codec::SUPPORTED
                .into_iter()
                .find(|codec| codec.txn_extension() == extension)?;
            Some((base.parse().unwrap(), codec))
        })
        .collect();
    segments.sort_unstable_by_key(|&(base, _)| base);
    let files: BTreeSet<String> = segments
        .iter()
        .flat_map(|&(base, codec)| {
            [codec.txn_extension(), codec.idx_extension()].map(|ext| format!("{base}{ext}"))
        })
        .collect();
    assert_eq!(names, files, "{}", dir.display());
    segments
}

/// As `goldenEntry` in the Go test: the entry at `offset` of a Go log, a
/// write with one put. The term changes at offset 10.
pub(in crate::wal) fn go_log_entry(offset: i64) -> LogEntry {
    let put = PutRequest {
        key: format!("/key-{offset:03}").into_bytes(),
        value: format!("value-{offset:03}").into_bytes(),
        ..Default::default()
    };
    let value = LogEntryValue {
        value: Some(log_entry_value::Value::Requests(WriteRequests {
            writes: vec![WriteRequest {
                puts: vec![put],
                ..Default::default()
            }],
            ..Default::default()
        })),
        ..Default::default()
    };
    LogEntry {
        term: if offset < 10 { 1 } else { 2 },
        offset,
        value: value.encode_to_vec(),
        timestamp: GO_LOG_TIMESTAMP + offset as u64,
        ..Default::default()
    }
}

/// As `goldenPayload` in the Go test.
fn golden_payload(i: usize, size: usize) -> Vec<u8> {
    (0..size).map(|j| ((i * 31 + j) % 251) as u8).collect()
}

/// The position in `segment` of the next record.
fn position(segment: &[u8]) -> u32 {
    u32::try_from(segment.len()).unwrap()
}

/// The index of `records`, from their positions.
fn positions(records: &[(u32, u32)]) -> Vec<u8> {
    records
        .iter()
        .flat_map(|(position, _)| position.to_be_bytes())
        .collect()
}

/// Appends the records of `payloads` to `buf`, each chained after the previous
/// one from `previous_crc`, and returns the position and the CRC of each.
fn append_records(
    codec: Codec,
    buf: &mut Vec<u8>,
    previous_crc: u32,
    payloads: &[impl AsRef<[u8]>],
) -> Vec<(u32, u32)> {
    let mut previous_crc = previous_crc;
    payloads
        .iter()
        .map(|payload| {
            let position = position(buf);
            previous_crc = codec.append_record(buf, previous_crc, payload.as_ref());
            (position, previous_crc)
        })
        .collect()
}

/// The payloads `[0]` to `[9]`.
fn one_byte_payloads() -> Vec<[u8; 1]> {
    (0..10).map(|i| [i]).collect()
}

/// A segment of 100 bytes, with one record, whose payload is `[1]`.
fn segment_with_one_record(codec: Codec) -> Vec<u8> {
    let mut buf = Vec::new();
    codec.append_record(&mut buf, 0, &[1]);
    buf.resize(100, 0);
    buf
}

/// The positions 0 to 4.
fn index_of_five_positions() -> Vec<u8> {
    (0..5_u32).flat_map(u32::to_be_bytes).collect()
}

/// Writes the index file of five positions, and reads them back.
fn check_write_read_index(codec: Codec) {
    let mut file = Vec::new();
    codec.encode_index(&index_of_five_positions(), &mut file);

    let index = codec.decode_index(&file).unwrap();
    for i in 0..5 {
        assert_eq!(read_u32(index, i * 4), i as u32);
    }
}

/// Recovers the index of five records, in a segment of `len` bytes, and reads
/// each record at the position the index gives. As in the Go tests, the
/// records' CRCs don't chain: each starts from 0.
fn check_recover_index(codec: Codec, len: usize) {
    let payloads: Vec<[u8; 16]> = (0..5)
        .map(|i| std::array::from_fn(|j| (i * 16 + j) as u8))
        .collect();
    let mut buf = Vec::new();
    for payload in &payloads {
        codec.append_record(&mut buf, 0, payload);
    }
    let records_end = position(&buf);
    buf.resize(len, 0);

    let mut index = Vec::new();
    let recovery = codec.recover_index(&buf, 0, 0, None, &mut index).unwrap();
    assert_eq!(recovery.last_entry_offset, 4);
    assert_eq!(recovery.end, records_end);
    for (i, payload) in payloads.iter().enumerate() {
        let record = codec.read_record(&buf, read_u32(&index, i * 4)).unwrap();
        assert_eq!(record.payload, payload);
    }
}

/// Three V2 records, of the entries 10 to 12, in two segments: in the first,
/// the last record is corrupted, and in the second, it is cut short.
fn segments_with_a_bad_last_record() -> (Vec<(u32, u32)>, [Vec<u8>; 2]) {
    let mut buf = Vec::new();
    let records = append_records(Codec::V2, &mut buf, 0, &[[1], [2], [3]]);
    let mut corrupted = buf.clone();
    *corrupted.last_mut().unwrap() ^= 0xff;
    corrupted.resize(corrupted.len() + 12, 0);
    let cut_short = buf[..buf.len() - 1].to_vec();
    (records, [corrupted, cut_short])
}
