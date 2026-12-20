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

use std::ops::RangeInclusive;

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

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
