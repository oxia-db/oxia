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

use std::cell::Cell;
use std::future::pending;
use std::rc::Rc;

use oxia_error::Code;
use oxia_rt::Runtime;

use super::*;

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

async fn next(stream: &mut ReplyStream) -> Option<Result<Bytes, Code>> {
    let next = poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await;
    next.map(|reply| reply.map_err(|status| status.code()))
}

fn reply(text: &'static str) -> Option<Result<Bytes, Code>> {
    Some(Ok(Bytes::from_static(text.as_bytes())))
}

/// The replies come in their order, and then the status, if it isn't `Ok`.
#[test]
fn test_stream_replies() {
    run(|_| async {
        for (status, last) in [
            (Ok(()), None),
            (Err(Status::aborted("x")), Some(Err(Code::Aborted))),
        ] {
            let mut stream = stream_replies(|replies| async move {
                for reply in ["a", "b", "c"] {
                    replies.send(reply).await;
                }
                status
            });
            let debug = format!("{stream:?}");
            assert_eq!(debug, "ReplyStream { running: true, .. }");
            for expected in ["a", "b", "c"] {
                assert_eq!(next(&mut stream).await, reply(expected));
            }
            assert_eq!(next(&mut stream).await, last);
            assert_eq!(next(&mut stream).await, None);
        }
    });
}

/// The handler waits for the client to take a reply before it makes many more.
#[test]
fn test_stream_replies_holds_the_handler_back() {
    run(|_| async {
        let made = Rc::new(Cell::new(0));
        let mut stream = stream_replies({
            let made = Rc::clone(&made);
            |replies| async move {
                for i in 0..100 {
                    made.set(i + 1);
                    replies.send("x").await;
                }
                Ok(())
            }
        });
        for taken in 1..=100 {
            assert_eq!(next(&mut stream).await, reply("x"));
            assert!(made.get() <= taken + 2, "{} for {taken}", made.get());
        }
    });
}

/// The handler runs on the task of the call: it is dropped with the call,
/// where it waits.
#[test]
fn test_stream_replies_ends_the_handler_with_the_call() {
    run(|_| async {
        let held = Rc::new(());
        let mut stream = stream_replies({
            let held = Rc::clone(&held);
            |replies| async move {
                let _held = held;
                replies.send("a").await;
                pending().await
            }
        });
        assert_eq!(next(&mut stream).await, reply("a"));
        assert_eq!(Rc::strong_count(&held), 2);
        drop(stream);
        assert_eq!(Rc::strong_count(&held), 1);
    });
}
