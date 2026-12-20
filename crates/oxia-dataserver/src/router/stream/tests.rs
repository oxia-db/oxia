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

//! The ends of a stream on one core, and on two, whose inboxes the tests
//! deliver when they say so.

use std::cell::Cell;
use std::future::pending;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;
use std::time::Duration;
use std::{iter, thread};

use http::HeaderValue;
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use oxia_runtime::{Runtime, Simulation};
use tokio::sync::Semaphore;

use super::*;
use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};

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
    assert_eq!(poll_now(caller.next()), Poll::Pending);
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
    assert_eq!(next, Poll::Ready(ToCaller::Message(response)));
    let next = poll_now(caller.next());
    assert_eq!(next, Poll::Ready(ToCaller::Close(status)));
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
            assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
            assert_eq!(cores.deliver(), [0, 1]);
            assert_eq!(cores.deliver(), [1, 0]);
            assert!(cores.opened.borrow().is_empty());
            assert_eq!(count.load(Ordering::Relaxed), 1);
            let call = Box::new((head(path), request));
            let next = poll(next.as_mut(), &waker);
            assert_eq!(next, Poll::Ready(ToCaller::NotHere(call)));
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
    for seed in 0..300 {
        let simulation = Simulation::new(seed);
        let cancelled = Rc::new(Cell::new(0));
        let mut cores = Vec::new();
        for (streams, inbox) in connect(3) {
            let core = Core {
                runtime: simulation.runtime(),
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
        let dropped = simulation.block_on(async {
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
        });
        assert_eq!(cancelled.get(), dropped, "seed {seed}");
        for core in &cores {
            assert_no_halves(&core.streams);
        }
    }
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
            assert_eq!(
                poll_now(caller.next()),
                Poll::Ready(ToCaller::Message(response.clone()))
            );
            caller.grant(credit_of(&response));
        };
        // Past a grant of the credit of the responses
        let rounds = || (0..5000).for_each(|_| round());
        rounds();
        let (n, ()) = allocated_bytes(rounds);
        assert_eq!(n, 0);
    });
}

/// The router passes a request message of a stream only with the shard's
/// credit, which wakes it, and which adds up.
#[test]
fn test_caller_end_credit_waits_for_the_shard() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (count, waker) = counting_waker();
        let mut credit = pin!(caller.credit());
        assert_eq!(poll(credit.as_mut(), &waker), Poll::Pending);
        end.grant(1);
        end.grant(1);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(poll(credit.as_mut(), &waker), Poll::Ready(()));
        caller.send(message("a"));
        assert_eq!(poll_now(caller.credit()), Poll::Ready(()));
        caller.send(message("b"));
        assert_eq!(poll_now(caller.credit()), Poll::Pending);
    });
}

/// The shard reads the request messages in order, then the end of the
/// request, and each wakes it.
#[test]
fn test_caller_end_send_wakes_the_shard() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (count, waker) = counting_waker();
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        end.grant(2);
        cores.deliver();
        caller.send(message("a"));
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(
            poll(next.as_mut(), &waker),
            Poll::Ready(ToShard::Message(message("a")))
        );
        caller.send(message("b"));
        cores.deliver();
        assert_eq!(
            poll_now(end.next()),
            Poll::Ready(ToShard::Message(message("b")))
        );
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        caller.half_close();
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert_eq!(poll(next.as_mut(), &waker), Poll::Ready(ToShard::HalfClose));
        // The end of the request is read once
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        drop(caller);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 3);
        assert_eq!(poll(next.as_mut(), &waker), Poll::Ready(ToShard::Cancel));
    });
}

/// The credit that the router grants reaches the shard once it amounts to
/// half of what a stream starts with: a shard that is out of credit waits
/// until some is left then, and no longer.
#[test]
fn test_caller_end_grant_passes_half_of_the_credit_at_once() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        let first = taking(RESPONSE_CREDIT + RESPONSE_CREDIT / 2);
        assert_eq!(poll_now(end.send(first)), Poll::Ready(Ok(())));
        let (count, waker) = counting_waker();
        let mut send = pin!(end.send(message("next")));
        assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
        // What was taken over the credit, and no more: none is left
        caller.grant(RESPONSE_CREDIT / 2);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 0);
        assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
        caller.grant(RESPONSE_CREDIT / 2 - 1);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 0);
        caller.grant(1);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(poll(send.as_mut(), &waker), Poll::Ready(Ok(())));
    });
}

/// A stream that the router drops is cancelled: the shard reads the cancel
/// before the messages left, and again after, and a send that waits for
/// credit fails.
#[test]
fn test_caller_end_drop_cancels_the_stream() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        end.grant(1);
        cores.deliver();
        caller.send(message("unread"));
        let first = taking(RESPONSE_CREDIT);
        assert_eq!(poll_now(end.send(first)), Poll::Ready(Ok(())));
        let (count, waker) = counting_waker();
        let mut send = pin!(end.send(message("r2")));
        assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
        drop(caller);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(poll(send.as_mut(), &waker), Poll::Ready(Err(Cancelled)));
        assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
        assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
        assert_eq!(
            poll_now(end.send(message("r3"))),
            Poll::Ready(Err(Cancelled))
        );
    });
}

#[test]
fn test_shard_end_head() {
    on_one_core_and_two(|cores| {
        let mut head = head(REPLICATE);
        head.metadata
            .insert("shard-id", HeaderValue::from_static("7"));
        let (_caller, end) = cores.open(head, None);
        let head = end.head();
        assert_eq!(head.method.name, "Replicate");
        assert_eq!((head.shard, head.term), (7, Some(3)));
        assert_eq!(head.metadata["shard-id"], "7");
        assert_eq!(head.deadline, Some(Instant::default()));
    });
}

/// The shard sends a response while a byte of the router's credit is left,
/// and the response takes its length and its prefix, even past the credit.
/// The next one waits.
#[test]
fn test_shard_end_send_waits_for_credit() {
    on_one_core_and_two(|cores| {
        for first in [RESPONSE_CREDIT - 1, RESPONSE_CREDIT] {
            let (caller, end) = cores.open(head(READ), Some(message("m")));
            let messages = [taking(first), message("second")];
            assert_eq!(poll_now(end.send(messages[0].clone())), Poll::Ready(Ok(())));
            let left = first < RESPONSE_CREDIT;
            let second = poll_now(end.send(messages[1].clone()));
            assert_eq!(second.is_ready(), left);
            assert_eq!(poll_now(end.send(message("third"))), Poll::Pending);
            cores.deliver();
            for expected in &messages[..1 + usize::from(left)] {
                let next = poll_now(caller.next());
                assert_eq!(next, Poll::Ready(ToCaller::Message(expected.clone())));
            }
            assert_eq!(poll_now(caller.next()), Poll::Pending);
        }
    });
}

/// The router reads the response messages, then the status, and each wakes
/// it.
#[test]
fn test_shard_end_close_ends_the_call_after_the_messages() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        let (count, waker) = counting_waker();
        let mut next = pin!(caller.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(
            poll(next.as_mut(), &waker),
            Poll::Ready(ToCaller::Message(message("a")))
        );
        let mut next = pin!(caller.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        let status = Status::new(Code::Aborted, "done");
        end.close(status.clone());
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert_eq!(
            poll(next.as_mut(), &waker),
            Poll::Ready(ToCaller::Close(status))
        );
    });
}

/// The router reads the response messages that the shard sent before it
/// closed the stream, then the status.
#[test]
fn test_shard_end_close_keeps_the_messages_sent() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
        let status = Status::new(Code::Aborted, "done");
        end.close(status.clone());
        cores.deliver();
        let next = poll_now(caller.next());
        assert_eq!(next, Poll::Ready(ToCaller::Message(message("a"))));
        assert_eq!(
            poll_now(caller.next()),
            Poll::Ready(ToCaller::Close(status))
        );
    });
}

/// A shard that drops a call without a status ends it with `Internal`, which
/// wakes the router.
#[test]
fn test_shard_end_drop_ends_the_call_with_internal() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        let (count, waker) = counting_waker();
        let mut next = pin!(caller.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        drop(end);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        let status = Status::new(Code::Internal, "the shard ended the call without a status");
        assert_eq!(
            poll(next.as_mut(), &waker),
            Poll::Ready(ToCaller::Close(status))
        );
    });
}

/// An end that waits again, from another task, is woken in that task.
#[test]
fn test_register_keeps_the_last_waker() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (first, first_waker) = counting_waker();
        let (second, second_waker) = counting_waker();
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &first_waker), Poll::Pending);
        assert_eq!(poll(next.as_mut(), &second_waker), Poll::Pending);
        caller.half_close();
        cores.deliver();
        let counts = (
            first.load(Ordering::Relaxed),
            second.load(Ordering::Relaxed),
        );
        assert_eq!(counts, (0, 1));
    });
}

const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

/// The head of a call to the method of `path`, of shard 7 and term 3.
fn head(path: &str) -> Open {
    let port = if path.starts_with("/io.oxia") {
        Port::Public
    } else {
        Port::Internal
    };
    Open {
        method: find(port, path).unwrap(),
        shard: 7,
        term: Some(3),
        metadata: HeaderMap::new(),
        deadline: Some(Instant::default()),
    }
}

fn message(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

/// A response message that takes `credit` bytes, with its prefix of 5.
fn taking(credit: i64) -> Bytes {
    Bytes::from(vec![0; usize::try_from(credit).unwrap() - 5])
}

/// Runs `test` with the router and the shard on one core, and then on two,
/// and checks that its streams leave nothing behind.
fn on_one_core_and_two(test: impl Fn(&Cores)) {
    for n in [1, 2] {
        let cores = Cores::new(n);
        test(&cores);
        cores.deliver();
        cores
            .streams
            .iter()
            .for_each(|streams| assert_no_halves(streams));
    }
}

/// The core of a router, and that of its shard, the same one or another, with
/// their inboxes, which they read when the test says so.
struct Cores {
    streams: Vec<Rc<Streams>>,
    inboxes: RefCell<Vec<Pin<Box<dyn Future<Output = ()>>>>>,
    /// The letters that each core has taken since the last `deliver`.
    taken: Rc<[Cell<usize>; 2]>,
    /// Whether the cores run the shards of the calls that they get.
    running: Rc<Cell<bool>>,
    /// The shards' ends that the letters have opened.
    opened: Rc<RefCell<Vec<ShardEnd>>>,
}

impl Cores {
    fn new(n: usize) -> Self {
        let mut cores = Cores {
            streams: Vec::new(),
            inboxes: RefCell::default(),
            taken: Rc::default(),
            running: Rc::new(Cell::new(true)),
            opened: Rc::default(),
        };
        for (streams, inbox) in connect(n) {
            cores.streams.push(Rc::clone(&streams));
            let (taken, opened) = (Rc::clone(&cores.taken), Rc::clone(&cores.opened));
            let running = Rc::clone(&cores.running);
            let run = inbox.run(move |letter| {
                taken[streams.core.0].update(|taken| taken + 1);
                opened
                    .borrow_mut()
                    .extend(take(&streams, letter, running.get()));
            });
            cores.inboxes.get_mut().push(Box::pin(run));
        }
        cores
    }

    /// Opens a stream from the first core to the last.
    fn open(&self, head: Open, request: Option<Bytes>) -> (CallerEnd, ShardEnd) {
        if let [core] = &self.streams[..] {
            return core.open_here(head, request);
        }
        let caller = self.streams[0].open_on(CoreId(1), head, request);
        self.deliver();
        (caller, self.opened.borrow_mut().pop().unwrap())
    }

    /// Has each core take the letters sent to it, and returns how many they
    /// were: none when the two ends are on one core.
    fn deliver(&self) -> [usize; 2] {
        for run in self.inboxes.borrow_mut().iter_mut() {
            assert_eq!(poll(run.as_mut(), Waker::noop()), Poll::Pending);
        }
        let taken = [0, 1].map(|core: usize| self.taken[core].take());
        assert!(self.streams.len() == 2 || taken == [0, 0]);
        taken
    }
}

/// The streams of `n` cores, each with its inbox.
fn connect(n: usize) -> impl Iterator<Item = (Rc<Streams>, Inbox<ToCore>)> {
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(n).unzip();
    iter::zip(0.., inboxes).map(move |(core, inbox)| {
        let streams = Streams::new(CoreId(core), senders.clone());
        (streams, inbox)
    })
}

/// Takes a letter of another core, on one that runs every shard, or none.
/// Returns the shard's end of the stream that it opens, if it opens one.
fn take(streams: &Rc<Streams>, letter: ToCore, running: bool) -> Option<ShardEnd> {
    let ToCore::Stream(letter) = letter else {
        unreachable!("no control thread")
    };
    let (shard, end) = streams.take(letter, |shard| running.then_some(shard))?;
    assert_eq!(shard, end.head().shard);
    Some(end)
}

fn assert_no_halves(streams: &Streams) {
    for halves in &streams.halves {
        let halves = halves.borrow();
        assert_eq!((halves.callers.len(), halves.shards.len()), (0, 0));
    }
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
        assert_eq!(caller.next().await, ToCaller::Message(message("m")));
    }
    caller.half_close();
    let ok = Status::new(Code::Ok, "");
    assert_eq!(caller.next().await, ToCaller::Close(ok));
}

/// Polls `future` once, with a waker that does nothing.
fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    poll(pin!(future), Waker::noop())
}

fn poll<F: Future + ?Sized>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

/// A waker that counts how many times it is woken.
fn counting_waker() -> (Arc<AtomicUsize>, Waker) {
    struct Counting(Arc<AtomicUsize>);
    impl Wake for Counting {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(Counting(Arc::clone(&count))));
    (count, waker)
}
