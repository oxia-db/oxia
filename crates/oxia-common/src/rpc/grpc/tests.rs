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

use std::hint::black_box;
use std::ops::RangeInclusive;

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

/// Every code, with its number and its name, as grpc-go 1.85's
/// `codes.Code` printed them.
const GO_CODES: &[(Code, u32, &str)] = &[
    (Code::Ok, 0, "OK"),
    (Code::Canceled, 1, "Canceled"),
    (Code::Unknown, 2, "Unknown"),
    (Code::InvalidArgument, 3, "InvalidArgument"),
    (Code::DeadlineExceeded, 4, "DeadlineExceeded"),
    (Code::NotFound, 5, "NotFound"),
    (Code::AlreadyExists, 6, "AlreadyExists"),
    (Code::PermissionDenied, 7, "PermissionDenied"),
    (Code::ResourceExhausted, 8, "ResourceExhausted"),
    (Code::FailedPrecondition, 9, "FailedPrecondition"),
    (Code::Aborted, 10, "Aborted"),
    (Code::OutOfRange, 11, "OutOfRange"),
    (Code::Unimplemented, 12, "Unimplemented"),
    (Code::Internal, 13, "Internal"),
    (Code::Unavailable, 14, "Unavailable"),
    (Code::DataLoss, 15, "DataLoss"),
    (Code::Unauthenticated, 16, "Unauthenticated"),
];

/// Messages, and their `grpc-message`, as a run of grpc-go 1.85's
/// `encodeGrpcMessage` wrote them.
const GO_ENCODED_MESSAGES: &[(&str, &str)] = &[
    ("", ""),
    ("key not found", "key not found"),
    ("%", "%25"),
    ("a%b", "a%25b"),
    ("~", "~"),
    (" ", " "),
    ("\u{1f}", "%1F"),
    ("\u{7f}", "%7F"),
    ("\t", "%09"),
    ("\n", "%0A"),
    ("\r\n", "%0D%0A"),
    ("\0", "%00"),
    ("\u{e9}", "%C3%A9"),
    ("\u{2603}", "%E2%98%83"),
    ("\u{1f600}", "%F0%9F%98%80"),
    ("\u{fffd}", "%EF%BF%BD"),
    ("\u{2028}", "%E2%80%A8"),
    ("\u{80}", "%C2%80"),
    ("oxia \u{2028} x%", "oxia %E2%80%A8 x%25"),
];

/// Values of `grpc-timeout`, and the nanoseconds that a run of grpc-go 1.85's
/// `decodeTimeout` gave for them, or None where it refused them.
const GO_TIMEOUTS: &[(&[u8], Option<u64>)] = &[
    (b"", None),
    (b"1", None),
    (b"S", None),
    (b"1S", Some(1_000_000_000)),
    (b"0S", Some(0)),
    (b"1H", Some(3_600_000_000_000)),
    (b"1M", Some(60_000_000_000)),
    (b"1m", Some(1_000_000)),
    (b"1u", Some(1_000)),
    (b"1n", Some(1)),
    (b"00000001n", Some(1)),
    (b"12345678S", Some(12_345_678_000_000_000)),
    (b"123456789S", None),
    (b"99999999n", Some(99_999_999)),
    (b"99999999M", Some(5_999_999_940_000_000_000)),
    (b"2562047H", Some(9_223_369_200_000_000_000)),
    (b"2562048H", Some(9_223_372_036_854_775_807)),
    (b"99999999H", Some(9_223_372_036_854_775_807)),
    (b"1s", None),
    (b"1h", None),
    (b"1x", None),
    (b"1 ", None),
    (b"aS", None),
    (b"+1S", None),
    (b"-1S", None),
    (b" 1S", None),
    (b"1 S", None),
    (b"1_0S", None),
    (b"0x1S", None),
    (b"1.5S", None),
    (b"\"1S", None),
    (b"\\S", None),
    (b"\t1S", None),
    (b"1\t", None),
    (b"\xc3\xa9S", None),
    (b"\xffS", None),
    (b"1\xc3\xa9", None),
];

#[test]
fn test_code_numbers_and_names() {
    for &(code, number, name) in GO_CODES {
        assert_eq!(code as u32, number, "{name}");
        assert_eq!(code.to_string(), name);
    }
}

#[test]
fn test_status_display() {
    let status = Status::new(Code::NotFound, "key not found");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "key not found");
    assert_eq!(
        status.to_string(),
        "rpc error: code = NotFound desc = key not found"
    );
    assert_eq!(
        Status::new(Code::Internal, "").to_string(),
        "rpc error: code = Internal desc = "
    );
}

/// A status takes details after those that it has, but not a status of
/// `Code::Ok`, which grpc-go's `WithDetails` refuses to detail.
#[test]
fn test_status_with_detail() {
    let first = detail("a/b", &[1]);
    let second = detail("c/d", &[2]);
    let status = Status::new(Code::Aborted, "x")
        .with_detail(first.clone())
        .with_detail(second.clone());
    assert_eq!(status.details(), [first.clone(), second]);
    assert!(Status::new(Code::Aborted, "x").details().is_empty());
    assert!(
        Status::new(Code::Ok, "")
            .with_detail(first)
            .details()
            .is_empty()
    );
}

/// A status with details has the `google.rpc.Status` of its code, its message
/// and its details, in base64 without padding. The tests of Oxia's errors
/// check the values against Go's.
#[test]
fn test_encode_details() {
    assert_eq!(encode_details(&Status::new(Code::Aborted, "x")), None);
    let detail = detail("a/b", &[1, 2]);
    let status = Status::new(Code::Aborted, "x").with_detail(detail.clone());
    let encoded = encode_details(&status).unwrap();
    // Sixteen bytes, which base64 with padding would end with "=="
    let bytes = STANDARD_NO_PAD.decode(&encoded).unwrap();
    assert_eq!(bytes.len(), 16);
    let decoded = oxia_proto::google::rpc::Status::decode_from_slice(&bytes).unwrap();
    assert_eq!(decoded.code, Code::Aborted as i32);
    assert_eq!(decoded.message, "x");
    assert_eq!(decoded.details, [detail]);
}

#[test]
fn test_encode_message() {
    for &(message, encoded) in GO_ENCODED_MESSAGES {
        assert_eq!(encode_message(message), encoded, "{message:?}");
    }
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_encode_message_borrows_a_printable_message() {
    let message = "oxia: key not found ~ !";
    let (n, encoded) = allocated_bytes(|| encode_message(black_box(message)));
    assert_eq!(n, 0);
    assert!(matches!(encoded, Cow::Borrowed(m) if m == message));
}

#[test]
fn test_decode_timeout() {
    for &(value, nanos) in GO_TIMEOUTS {
        assert_eq!(
            decode_timeout(value),
            nanos.map(Duration::from_nanos),
            "{value:?}"
        );
    }
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_decode_timeout_allocations() {
    let (n, decoded) = allocated_bytes(|| decode_timeout(black_box(b"12345678m")));
    assert_eq!(n, 0);
    assert_eq!(decoded, Some(Duration::from_millis(12_345_678)));
}

/// Content types of requests, and the subtype that grpc-go 1.85's server read
/// in them, as the content type of its answer showed it, or None where it
/// answered 415.
const GO_CONTENT_TYPES: &[(&[u8], Option<&[u8]>)] = &[
    (b"application/grpc", Some(b"")),
    (b"application/grpc+proto", Some(b"proto")),
    (b"application/grpc+json", Some(b"json")),
    (b"application/grpc;charset=utf-8", Some(b"charset=utf-8")),
    (b"application/grpc+", Some(b"")),
    (b"application/grpcx", None),
    (b"Application/grpc", None),
    (b"application/json", None),
    (b"text/plain", None),
];

/// Values of binary headers, and whether a run of grpc-go 1.85's
/// `decodeBinHeader` decoded them.
const GO_BIN_VALUES: &[(&[u8], bool)] = &[
    (b"", true),
    (b"A", false),
    (b"AA", true),
    (b"AAA", true),
    (b"AAAA", true),
    (b"AAAAA", false),
    (b"Zg", true),
    (b"Zh", true),
    (b"Zm8", true),
    (b"Zm9", true),
    (b"Zm9v", true),
    (b"Zg==", true),
    (b"Zh==", true),
    (b"Zm8=", true),
    (b"Zm9=", true),
    (b"Zg=", false),
    (b"Zg===", false),
    (b"Z===", false),
    (b"====", false),
    (b"Zm9v====", false),
    (b"Zm=v", false),
    (b"=Zm9", false),
    (b"Zm9v=", false),
    (b"+/+/", true),
    (b"-_-_", false),
    (b"ab c", false),
    (b"Zm9v\t", false),
    (b"\xff\xff\xff\xff", false),
];

#[test]
fn test_content_subtype() {
    for &(content_type, subtype) in GO_CONTENT_TYPES {
        assert_eq!(content_subtype(content_type), subtype, "{content_type:?}");
    }
}

#[test]
fn test_is_valid_bin_value() {
    for &(value, valid) in GO_BIN_VALUES {
        assert_eq!(is_valid_bin_value(value), valid, "{value:?}");
    }
}

#[test]
fn test_message_prefix() {
    assert_eq!(message_prefix(0), Ok([0, 0, 0, 0, 0]));
    assert_eq!(message_prefix(1), Ok([0, 0, 0, 0, 1]));
    assert_eq!(message_prefix(0x0102_0304), Ok([0, 1, 2, 3, 4]));
    assert_eq!(
        message_prefix(MAX_SEND_MESSAGE_LEN),
        Ok([0, 0x7f, 0xff, 0xff, 0xfa])
    );
}

/// grpc-go refuses to send such a message with `ResourceExhausted`: its
/// `encode` past `MaxUint32`, and its server stream's `SendMsg` past
/// `MaxInt32`. The Rust server refuses it 5 bytes earlier, so that the
/// message fits in one send of h2's with its prefix.
#[test]
fn test_message_prefix_refuses_a_message_too_large() {
    assert_eq!(MAX_SEND_MESSAGE_LEN, 2_147_483_642);
    for len in [
        MAX_SEND_MESSAGE_LEN + 1,
        u32::MAX as usize,
        u32::MAX as usize + 1,
    ] {
        assert_eq!(
            message_prefix(len).unwrap_err().code(),
            Code::ResourceExhausted,
            "{len}"
        );
    }
}

/// The length of the next message is known once its prefix has arrived, even
/// when it is longer than the limit.
#[test]
fn test_message_deframer_buffered_and_next_len() {
    let mut deframer = MessageDeframer::new(4);
    assert_eq!((deframer.buffered(), deframer.next_len()), (0, None));
    deframer.push(Bytes::from_static(&[0, 0, 0]));
    assert_eq!((deframer.buffered(), deframer.next_len()), (3, None));
    deframer.push(Bytes::from_static(&[0, 3, b'a']));
    assert_eq!((deframer.buffered(), deframer.next_len()), (6, Some(8)));
    deframer.push(Bytes::from_static(&[b'b', b'c', 0, 0, 0, 0, 5]));
    assert_eq!((deframer.buffered(), deframer.next_len()), (13, Some(8)));

    assert_eq!(
        deframer.take_message(),
        Ok(Some(Bytes::from_static(b"abc")))
    );
    assert_eq!((deframer.buffered(), deframer.next_len()), (5, Some(10)));
}

#[test]
fn test_message_deframer_takes_the_messages_of_a_chunk() {
    let data = framed(&[b"", b"a", b"hello"]);
    let chunk = chunks(&data, &[]).remove(0);
    let mut deframer = MessageDeframer::new(1024);

    deframer.push(chunk.clone());

    assert_eq!(deframer.take_message(), Ok(Some(Bytes::new())));
    let a = deframer.take_message().unwrap().unwrap();
    let hello = deframer.take_message().unwrap().unwrap();
    assert_eq!((&a[..], &hello[..]), (&b"a"[..], &b"hello"[..]));
    assert_eq!(deframer.take_message(), Ok(None));
    // Both are parts of the chunk, not copies
    let within = chunk.as_ptr_range();
    assert!(within.contains(&a.as_ptr()));
    assert!(within.contains(&hello.as_ptr()));
}

/// Four messages, one of them empty, cut into three chunks at every pair of
/// points, each chunk taken as it arrives, as h2 hands over the frames of a
/// stream.
#[test]
fn test_message_deframer_takes_messages_cut_anywhere() {
    let long = [7u8; 40];
    let messages: [&[u8]; 4] = [b"", b"x", &long, b"yz"];
    let data = framed(&messages);
    for first in 0..=data.len() {
        for second in first..=data.len() {
            let mut deframer = MessageDeframer::new(1024);
            let mut taken = Vec::new();
            for chunk in chunks(&data, &[first, second]) {
                deframer.push(chunk);
                while let Some(message) = deframer.take_message().unwrap() {
                    taken.push(message);
                    // A deframer that never consumes would loop here
                    assert!(taken.len() <= messages.len(), "cut at {first} and {second}");
                }
            }
            assert_eq!(taken, messages, "cut at {first} and {second}");
        }
    }
}

#[test]
fn test_message_deframer_waits_for_the_whole_message() {
    let data = framed(&[b"hello"]);
    let mut deframer = MessageDeframer::new(1024);

    for chunk in chunks(&data, &[4, 5, 9]).into_iter().take(3) {
        deframer.push(chunk);
        assert_eq!(deframer.take_message(), Ok(None));
    }
    deframer.push(Bytes::copy_from_slice(&data[9..]));

    assert_eq!(
        deframer.take_message(),
        Ok(Some(Bytes::from_static(b"hello")))
    );
    assert_eq!(deframer.take_message(), Ok(None));
}

/// grpc-go checks the length of a message as soon as it has read its prefix,
/// before its bytes arrive.
#[test]
fn test_message_deframer_refuses_a_long_message_from_its_prefix() {
    let mut deframer = MessageDeframer::new(10);
    deframer.push(Bytes::from_static(&[0, 0, 0, 0, 11]));

    let refused = deframer.take_message().unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    // It is left as it was
    assert_eq!(deframer.take_message(), Err(refused));

    let mut deframer = MessageDeframer::new(10);
    deframer.push(Bytes::from_static(&[0, 0, 0, 0, 10]));
    assert_eq!(deframer.take_message(), Ok(None));
    deframer.push(Bytes::from_static(&[1; 10]));
    assert_eq!(
        deframer.take_message(),
        Ok(Some(Bytes::from_static(&[1; 10])))
    );
}

/// grpc-go checks the format of a message once it has read it whole.
#[test]
fn test_message_deframer_refuses_a_compressed_message_once_whole() {
    let mut deframer = MessageDeframer::new(1024);
    deframer.push(Bytes::from_static(&[1, 0, 0, 0, 3, b'a', b'b']));
    assert_eq!(deframer.take_message(), Ok(None));

    deframer.push(Bytes::from_static(b"c"));

    assert_eq!(deframer.take_message().unwrap_err().code(), Code::Internal);
}

#[test]
fn test_message_deframer_refuses_an_unknown_payload_format() {
    for format in [2u8, 255] {
        let mut deframer = MessageDeframer::new(1024);
        deframer.push(Bytes::copy_from_slice(&[format, 0, 0, 0, 0]));
        assert_eq!(
            deframer.take_message().unwrap_err().code(),
            Code::Internal,
            "{format}"
        );
    }
}

#[test]
fn test_message_deframer_skips_empty_chunks() {
    let mut deframer = MessageDeframer::new(1024);
    deframer.push(Bytes::new());
    deframer.push(Bytes::from_static(&[0, 0, 0]));
    deframer.push(Bytes::new());
    deframer.push(Bytes::from_static(&[0, 1, b'a']));
    deframer.push(Bytes::new());

    assert_eq!(deframer.take_message(), Ok(Some(Bytes::from_static(b"a"))));
    assert_eq!(deframer.take_message(), Ok(None));
    assert!(deframer.chunks.is_empty());
}

/// A message within a chunk that h2 hands over is taken with no allocation,
/// once the deframer has room for the chunks, and so is one whose prefix came
/// in a chunk of its own. One that spans two chunks allocates its own
/// buffer.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_message_deframer_allocations() {
    let data = framed(&[b"hello", b"world"]);
    let mut deframer = MessageDeframer::new(1024);
    // Room for four chunks
    for chunk in chunks(&data, &[5, 10, 15]) {
        deframer.push(chunk);
    }
    while deframer.take_message().unwrap().is_some() {}

    // Both messages in one chunk, each prefix in a chunk of its own, and the
    // first message across two chunks, whose own buffer holds its 5 bytes
    let cases: [(&[usize], RangeInclusive<u64>); 3] =
        [(&[], 0..=0), (&[5, 10, 15], 0..=0), (&[7], 1..=8)];
    for _ in 0..2 {
        for (cuts, expected) in cases.clone() {
            let chunks = chunks(&data, cuts);
            let (n, taken) = allocated_bytes(|| {
                for chunk in chunks {
                    deframer.push(chunk);
                }
                (
                    deframer.take_message(),
                    deframer.take_message(),
                    deframer.take_message(),
                )
            });
            assert!(expected.contains(&n), "cut at {cuts:?}: {n}");
            assert_eq!(
                taken,
                (
                    Ok(Some(Bytes::from_static(b"hello"))),
                    Ok(Some(Bytes::from_static(b"world"))),
                    Ok(None)
                ),
                "cut at {cuts:?}"
            );
        }
    }
}

/// The messages, each after its prefix.
fn framed(messages: &[&[u8]]) -> Vec<u8> {
    let mut data = Vec::new();
    for message in messages {
        data.extend_from_slice(&message_prefix(message.len()).unwrap());
        data.extend_from_slice(message);
    }
    data
}

/// `data` cut at `cuts`, as h2 hands the frames of a stream over: parts split
/// off one buffer, which share it, so that splitting them further copies
/// nothing.
fn chunks(data: &[u8], cuts: &[usize]) -> Vec<Bytes> {
    let mut buffer = BytesMut::from(data);
    let mut chunks = Vec::new();
    let mut at = 0;
    for &cut in cuts.iter().chain([&data.len()]) {
        chunks.push(buffer.split_to(cut - at).freeze());
        at = cut;
    }
    chunks
}

/// A detail that holds `value` as a message of the type at `type_url`.
fn detail(type_url: &str, value: &[u8]) -> Any {
    Any {
        type_url: type_url.to_owned(),
        value: Bytes::copy_from_slice(value),
        ..Default::default()
    }
}

/// A message after its prefix, in a buffer that writes both, vectored or not.
#[test]
fn test_chunk() {
    let mut chunk = Chunk {
        prefix: [0, 0, 0, 0, 3],
        sent: 0,
        message: Bytes::from_static(b"abc"),
    };
    assert_eq!(chunk.remaining(), 8);
    assert_eq!(chunk.chunk(), [0, 0, 0, 0, 3]);
    assert_eq!(vectored(&chunk, 3), [&[0, 0, 0, 0, 3][..], b"abc"]);
    chunk.advance(3);
    assert_eq!(chunk.chunk(), [0, 3]);
    assert_eq!(vectored(&chunk, 1), [[0, 3]]);
    chunk.advance(3);
    assert_eq!(chunk.remaining(), 2);
    assert_eq!(chunk.chunk(), b"bc");
    assert_eq!(vectored(&chunk, 3), [b"bc"]);
    chunk.advance(2);
    assert_eq!(chunk.remaining(), 0);
    assert_eq!(chunk.chunk(), b"");
    assert!(vectored(&chunk, 3).is_empty());

    let empty = Chunk {
        prefix: [0; PREFIX_LEN],
        sent: 0,
        message: Bytes::new(),
    };
    assert_eq!(vectored(&empty, 3), [[0; PREFIX_LEN]]);
}

/// The slices that `chunk` fills of `n` slices.
fn vectored(chunk: &Chunk, n: usize) -> Vec<Vec<u8>> {
    let mut slices = vec![IoSlice::new(&[]); n];
    let filled = chunk.chunks_vectored(&mut slices);
    slices[..filled]
        .iter()
        .map(|slice| slice.to_vec())
        .collect()
}

#[test]
fn test_decode_message() {
    for &(message, encoded) in GO_ENCODED_MESSAGES {
        assert_eq!(decode_message(encoded.as_bytes()), message, "{encoded:?}");
    }
    for (value, decoded) in [
        ("", ""),
        ("100%", "100%"),
        ("100%2", "100%2"),
        ("%zz", "%zz"),
        ("%FF", "\u{fffd}"),
    ] {
        assert_eq!(decode_message(value.as_bytes()), decoded, "{value:?}");
    }
}

#[test]
fn test_decode_details() {
    let detail = detail("a/b", &[1, 2]);
    let status = Status::new(Code::Aborted, "x").with_detail(detail);
    let encoded = encode_details(&status).unwrap();
    let encoded = encoded.as_bytes();
    let decoded = decode_details(Code::Aborted, "y".to_owned(), &[encoded]);
    assert_eq!(decoded, status);
    let plain = Status::new(Code::Aborted, "y");
    for details in [&[][..], &[encoded, encoded], &[b"a"], &[b"AAAA"]] {
        let decoded = decode_details(Code::Aborted, "y".to_owned(), details);
        assert_eq!(decoded, plain, "{details:?}");
    }
    let mismatch = decode_details(Code::NotFound, "y".to_owned(), &[encoded]);
    assert_eq!(mismatch.code(), Code::Internal);
    assert!(
        mismatch
            .message()
            .starts_with("grpc-status-details-bin mismatch: grpc-status=NotFound"),
        "{mismatch}"
    );
}

#[test]
fn test_code_of() {
    for &(code, number, _) in GO_CODES {
        assert_eq!(code_of(number), code);
    }
    assert_eq!(code_of(17), Code::Unknown);
    assert_eq!(code_of(u32::MAX), Code::Unknown);
}

/// Durations, and the `grpc-timeout` that grpc-go 1.85's `EncodeDuration`
/// writes for each.
#[test]
fn test_encode_timeout() {
    for (timeout, encoded) in [
        (Duration::ZERO, "0n"),
        (Duration::from_nanos(1), "1n"),
        (Duration::from_nanos(99_999_999), "99999999n"),
        (Duration::from_nanos(100_000_000), "100000u"),
        (Duration::from_nanos(100_000_001), "100001u"),
        (Duration::from_millis(1500), "1500000u"),
        (Duration::from_secs(30), "30000000u"),
        (Duration::from_secs(100_000), "100000S"),
        (Duration::from_secs(1_000_000), "1000000S"),
        (Duration::from_secs(100_000_000), "1666667M"),
        (Duration::from_secs(10_000_000_000), "2777778H"),
    ] {
        assert_eq!(encode_timeout(timeout), encoded, "{timeout:?}");
    }
}

/// A status goes to grpc-compio and back with its code, its message and its
/// details; details that aren't the `google.rpc.Status` of its code are left
/// out, as `decode_details` leaves out those that don't decode.
#[test]
fn test_status_from_compio() {
    let plain = Status::new(Code::Aborted, "x");
    assert_eq!(Status::from_compio(plain.clone().into_compio()), plain);
    let detailed = plain.clone().with_detail(detail("a/b", &[1, 2]));
    assert_eq!(
        Status::from_compio(detailed.clone().into_compio()),
        detailed
    );

    let of_another_code = Status::new(Code::NotFound, "x").with_detail(detail("a/b", &[1]));
    let details = of_another_code.into_compio().details().to_vec();
    for details in [details, b"\xff".to_vec()] {
        let code = grpc_compio::Code::from_i32(Code::Aborted as i32);
        let status = grpc_compio::Status::with_details(code, "x", Bytes::from(details));
        assert_eq!(Status::from_compio(status), plain);
    }
}
