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
use std::future::{pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;
use std::{iter, thread};

use bytes::Bytes;
use oxia_error::{Code, Status};
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use tokio::sync::Semaphore;

use super::fixtures::{
    Cores, NEW_TERM, READ, REPLICATE, assert_no_halves, connect, counting_waker, head, message,
    on_one_core_and_two, poll, poll_now, take, taking,
};
use crate::inbox::inbox;
use crate::stream::{
    CoreId, Open, RESPONSE_CREDIT, ShardEnd, Streams, ToCaller, ToShard, credit_of,
};

/// The request of a unary call goes to the shard with the call, and its end.
#[test]
fn test_streams_open_passes_the_request_of_a_unary_call() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(NEW_TERM), Some(message("m")));
        assert_eq!(
            poll_now(end.next()),
            Poll::Ready(ToShard::Message(message("m")))
        );
        assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::HalfClose));
        assert_eq!(poll_now(end.next()), Poll::Pending);
        drop(caller);
        cores.deliver();
        assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
    });
}

/// What comes for an end that is gone is dropped, and doesn't reach the next
/// stream, which has the place of the one before.
#[test]
fn test_streams_take_drops_what_comes_late() {
    let cores = Cores::new(2);
    let (caller, end) = cores.open(head(REPLICATE), None);
    // Each end sends as if the other were there, and goes
    end.grant(5);
    assert_eq!(poll_now(end.send(message("late"))), Poll::Ready(Ok(())));
    end.close(Status::new(Code::Ok, ""));
    caller.half_close();
    caller.grant(RESPONSE_CREDIT);
    drop(caller);

    let caller = cores.streams[0].open_on(CoreId(1), head(REPLICATE), None);
    assert_eq!(cores.deliver(), [3, 4]);
    let end = cores.opened.borrow_mut().pop().unwrap();
    assert_eq!(poll_now(caller.credit()), Poll::Pending);
    assert!(poll_now(caller.next()).is_pending());
    assert_eq!(poll_now(end.next()), Poll::Pending);
    let all = taking(RESPONSE_CREDIT);
    assert_eq!(poll_now(end.send(all)), Poll::Ready(Ok(())));
    assert_eq!(poll_now(end.send(message("more"))), Poll::Pending);
}

/// A unary call to another core takes one letter there, and two back: its
/// response and its status.
#[test]
fn test_streams_letters_of_a_unary_call() {
    let cores = Cores::new(2);
    let caller = cores.streams[0].open_on(CoreId(1), head(READ), Some(message("m")));
    assert_eq!(cores.deliver(), [0, 1]);
    let end = cores.opened.borrow_mut().pop().unwrap();
    let response = taking(RESPONSE_CREDIT / 2 - 1);
    assert_eq!(poll_now(end.send(response.clone())), Poll::Ready(Ok(())));
    let status = Status::new(Code::Ok, "");
    end.close(status.clone());
    assert_eq!(cores.deliver(), [2, 0]);
    let next = poll_now(caller.next());
    caller.grant(credit_of(&response));
    assert_eq!(
        format!("{next:?}"),
        format!("{:?}", Poll::Ready(ToCaller::Message(response)))
    );
    let next = poll_now(caller.next());
    assert_eq!(
        format!("{next:?}"),
        format!("{:?}", Poll::Ready(ToCaller::Close(status)))
    );
    drop(caller);
    assert_eq!(cores.deliver(), [0, 0]);
}

/// A call for a shard that the other core doesn't run comes back whole, its
/// head and its request, for one letter each way: the stream has ended, and
/// its router sends nothing more when it drops it.
#[test]
fn test_streams_take_sends_back_a_call_for_a_shard_not_run() {
    for (path, request) in [(READ, Some(message("m"))), (REPLICATE, None)] {
        let cores = Cores::new(2);
        cores.running.set(false);
        let caller = cores.streams[0].open_on(CoreId(1), head(path), request.clone());
        let (count, waker) = counting_waker();
        {
            let mut next = pin!(caller.next());
            assert!(poll(next.as_mut(), &waker).is_pending());
            assert_eq!(cores.deliver(), [0, 1]);
            assert_eq!(cores.deliver(), [1, 0]);
            assert!(cores.opened.borrow().is_empty());
            assert_eq!(count.load(Ordering::Relaxed), 1);
            let call = Box::new((head(path), request));
            let next = poll(next.as_mut(), &waker);
            assert_eq!(
                format!("{next:?}"),
                format!("{:?}", Poll::Ready(ToCaller::NotHere(call)))
            );
        }
        drop(caller);
        assert_eq!(cores.deliver(), [0, 0]);
        for streams in &cores.streams {
            assert_no_halves(streams);
        }
    }
}

/// A call that its router drops before it comes back is dropped when it does.
#[test]
fn test_streams_take_drops_a_call_that_comes_back_late() {
    let cores = Cores::new(2);
    cores.running.set(false);
    let caller = cores.streams[0].open_on(CoreId(1), head(READ), Some(message("m")));
    drop(caller);
    // The call and its cancel, and then the call back
    assert_eq!(cores.deliver(), [0, 2]);
    assert_eq!(cores.deliver(), [1, 0]);
    for streams in &cores.streams {
        assert_no_halves(streams);
    }
}

/// Calls between three cores, and on each, whose routers and shards end them
/// in every way, whatever the order that the tasks of the cores run in: the
/// messages of each come in order, each end learns that the other has ended
/// the call, and no half is left.
#[test]
fn test_streams_between_cores_in_any_order() {
    Runtime::block_on_compio(|runtime| async move {
        let cancelled = Rc::new(Cell::new(0));
        let mut cores = Vec::new();
        for (streams, inbox) in connect(3) {
            let core = Core {
                runtime: runtime.clone(),
                streams,
                cancelled: Rc::clone(&cancelled),
            };
            let drain = {
                let core = core.clone();
                inbox.run(move |letter| {
                    if let Some(end) = take(&core.streams, letter, true) {
                        core.runtime.spawn(core.clone().serve(end)).detach();
                    }
                })
            };
            core.runtime.spawn(drain).detach();
            cores.push(core);
        }
        let dropped = {
            let calls = cores.iter().flat_map(|core| {
                iter::repeat_with(|| core.runtime.spawn(core.clone().call())).take(10)
            });
            let calls: Vec<_> = calls.collect();
            let mut dropped = 0;
            for call in calls {
                dropped += usize::from(call.await);
            }
            // The last cancels arrive
            cores[0].runtime.sleep(Duration::from_secs(1)).await;
            dropped
        };
        assert_eq!(cancelled.get(), dropped);
        for core in &cores {
            assert_no_halves(&core.streams);
        }
    })
    .expect("compio starts");
}

/// Two threads call each other's shards, each from its own runtime of
/// compio's, where a lost wake would leave a call waiting.
#[test]
fn test_streams_between_threads() {
    const CALLS: usize = 200;
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(2).unzip();
    let threads = iter::zip([0, 1], inboxes).map(|(core, inbox)| {
        let senders = senders.clone();
        thread::spawn(move || {
            let streams = Streams::new(CoreId(core), senders);
            let runtime = Runtime::compio();
            let calls = async {
                let served = Rc::new(Semaphore::new(0));
                let drain = {
                    let streams = Rc::clone(&streams);
                    let (runtime, served) = (runtime.clone(), Rc::clone(&served));
                    inbox.run(move |letter| {
                        if let Some(end) = take(&streams, letter, true) {
                            runtime.spawn(echo(end, Rc::clone(&served))).detach();
                        }
                    })
                };
                runtime.spawn(drain).detach();
                let call = || runtime.spawn(echoed(Rc::clone(&streams), CoreId(1 - core)));
                let calls: Vec<_> = iter::repeat_with(call).take(CALLS).collect();
                for call in calls {
                    call.await;
                }
                // The other thread's calls, which wait for this one
                let all = u32::try_from(CALLS).unwrap();
                let _ = served.acquire_many(all).await.unwrap();
            };
            compio::runtime::Runtime::new().unwrap().block_on(calls);
        })
    });
    let threads: Vec<_> = threads.collect();
    for thread in threads {
        thread.join().unwrap();
    }
}

/// Once its queues have room, a stream passes messages both ways without
/// allocating, between two cores too.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_streams_allocations() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let request = message("request");
        let response = message("response");
        let round = || {
            end.grant(1);
            cores.deliver();
            assert_eq!(poll_now(caller.credit()), Poll::Ready(()));
            caller.send(request.clone());
            cores.deliver();
            assert_eq!(
                poll_now(end.next()),
                Poll::Ready(ToShard::Message(request.clone()))
            );
            assert_eq!(poll_now(end.send(response.clone())), Poll::Ready(Ok(())));
            cores.deliver();
            let next = poll_now(caller.next());
            assert!(matches!(next, Poll::Ready(ToCaller::Message(got)) if got == response));
            caller.grant(credit_of(&response));
        };
        // Past a grant of the credit of the responses
        let rounds = || (0..5000).for_each(|_| round());
        rounds();
        let (n, ()) = allocated_bytes(rounds);
        assert_eq!(n, 0);
    });
}

/// A core of the simulation, whose shards serve a call as the id of its shard
/// says.
#[derive(Clone)]
struct Core {
    runtime: Runtime,
    streams: Rc<Streams>,
    /// The calls that the shards of any core have seen cancelled.
    cancelled: Rc<Cell<usize>>,
}

/// The shard sends back each request, and ends the call at the end of the
/// requests.
const ECHO: i64 = 0;
/// The shard ends the call after as many requests as its term.
const CLOSE: i64 = 1;
/// The shard drops the call after as many requests as its term.
const DROP: i64 = 2;
/// The shard never ends the call, which the router drops.
const CANCEL: i64 = 3;

impl Core {
    /// Makes a call to a shard of one of the cores, and checks what it
    /// answers. Returns whether it dropped the call, with no status.
    async fn call(self) -> bool {
        let random = |bound| i64::try_from(self.runtime.random_below(bound)).unwrap();
        let (shard, requests) = (random(4), random(12));
        let answered = random(requests.unsigned_abs() + 1);
        let head = Open {
            shard,
            term: Some(answered),
            ..head(REPLICATE)
        };
        let core = CoreId(usize::try_from(random(3)).unwrap());
        let caller = if core == self.streams.core {
            let (caller, end) = self.streams.open_here(head, None);
            self.runtime.spawn(self.clone().serve(end)).detach();
            caller
        } else {
            self.streams.open_on(core, head, None)
        };
        let mut sends = pin!(async {
            for i in 0..requests {
                caller.credit().await;
                caller.send(numbered(i));
                self.pause().await;
            }
            caller.half_close();
            pending().await
        });
        let mut reads = pin!(async {
            let mut responses = 0;
            loop {
                match caller.next().await {
                    ToCaller::Message(response) => {
                        assert_eq!(response, numbered(responses));
                        responses += 1;
                        self.pause().await;
                        caller.grant(credit_of(&response));
                    }
                    ToCaller::Close(status) => return (responses, status.code()),
                    ToCaller::NotHere(_) => unreachable!("every core runs its shards"),
                }
            }
        });
        let answer = poll_fn(|cx| match reads.as_mut().poll(cx) {
            Poll::Ready(answer) => Poll::Ready(answer),
            Poll::Pending => sends.as_mut().poll(cx),
        });
        let expected = match shard {
            ECHO => (requests, Code::Ok),
            CLOSE => (answered, Code::Aborted),
            DROP => (answered, Code::Internal),
            _ => {
                assert_eq!(shard, CANCEL);
                let limit = Duration::from_millis(self.runtime.random_below(30));
                self.runtime.timeout(limit, answer).await.unwrap_err();
                return true;
            }
        };
        assert_eq!(answer.await, expected);
        false
    }

    /// Serves a call to a shard of the core.
    async fn serve(self, end: ShardEnd) {
        let (shard, answered) = (end.head().shard, end.head().term);
        end.grant(3);
        for i in 0.. {
            if Some(i) == answered {
                match shard {
                    CLOSE => return end.close(Status::new(Code::Aborted, "")),
                    DROP => return,
                    _ => {}
                }
            }
            match end.next().await {
                ToShard::Message(request) => {
                    assert_eq!(request, numbered(i));
                    self.pause().await;
                    if end.send(request).await.is_err() {
                        break;
                    }
                    end.grant(1);
                }
                ToShard::HalfClose if shard == ECHO => {
                    return end.close(Status::new(Code::Ok, ""));
                }
                ToShard::HalfClose | ToShard::Cancel => break,
            }
        }
        assert_eq!(end.next().await, ToShard::Cancel);
        self.cancelled.update(|cancelled| cancelled + 1);
    }

    /// Leaves the other tasks some time, or none.
    async fn pause(&self) {
        let pause = Duration::from_millis(self.runtime.random_below(4));
        self.runtime.sleep(pause).await;
    }
}

/// The message `i` of a stream: a few of them take all the credit of the
/// responses.
fn numbered(i: i64) -> Bytes {
    let i = u8::try_from(i).unwrap();
    Bytes::from(vec![i; usize::from(i % 4) * 20_000])
}

/// Sends back each request of a call, and ends it with its requests.
async fn echo(end: ShardEnd, served: Rc<Semaphore>) {
    end.grant(1);
    loop {
        match end.next().await {
            ToShard::Message(request) => {
                end.send(request).await.unwrap();
                end.grant(1);
            }
            frame => {
                assert_eq!(frame, ToShard::HalfClose);
                end.close(Status::new(Code::Ok, ""));
                return served.add_permits(1);
            }
        }
    }
}

/// Makes a call to a shard of `core` that [`echo`] serves.
async fn echoed(streams: Rc<Streams>, core: CoreId) {
    let caller = streams.open_on(core, head(REPLICATE), None);
    for _ in 0..10 {
        caller.credit().await;
        caller.send(message("m"));
        assert_eq!(
            format!("{:?}", caller.next().await),
            format!("{:?}", ToCaller::Message(message("m")))
        );
    }
    caller.half_close();
    let ok = Status::new(Code::Ok, "");
    assert_eq!(
        format!("{:?}", caller.next().await),
        format!("{:?}", ToCaller::Close(ok))
    );
}
