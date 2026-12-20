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

use std::cell::{Cell, RefCell};
use std::iter;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use bytes::Bytes;
use http::HeaderMap;
use oxia_runtime::Instant;

use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};
use crate::router::stream::{CallerEnd, CoreId, Open, ShardEnd, Streams};

pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(in crate::router::stream) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(in crate::router::stream) const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

/// The head of a call to the method of `path`, of shard 7 and term 3.
pub(in crate::router::stream) fn head(path: &str) -> Open {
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

pub(in crate::router::stream) fn message(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

/// A response message that takes `credit` bytes, with its prefix of 5.
pub(in crate::router::stream) fn taking(credit: i64) -> Bytes {
    Bytes::from(vec![0; usize::try_from(credit).unwrap() - 5])
}

/// Runs `test` with the router and the shard on one core, and then on two,
/// and checks that its streams leave nothing behind.
pub(in crate::router::stream) fn on_one_core_and_two(test: impl Fn(&Cores)) {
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
pub(in crate::router::stream) struct Cores {
    pub(super) streams: Vec<Rc<Streams>>,
    inboxes: RefCell<Vec<Pin<Box<dyn Future<Output = ()>>>>>,
    /// The letters that each core has taken since the last `deliver`.
    taken: Rc<[Cell<usize>; 2]>,
    /// Whether the cores run the shards of the calls that they get.
    pub(super) running: Rc<Cell<bool>>,
    /// The shards' ends that the letters have opened.
    pub(super) opened: Rc<RefCell<Vec<ShardEnd>>>,
}

impl Cores {
    pub(super) fn new(n: usize) -> Self {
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
    pub(in crate::router::stream) fn open(
        &self,
        head: Open,
        request: Option<Bytes>,
    ) -> (CallerEnd, ShardEnd) {
        if let [core] = &self.streams[..] {
            return core.open_here(head, request);
        }
        let caller = self.streams[0].open_on(CoreId(1), head, request);
        self.deliver();
        (caller, self.opened.borrow_mut().pop().unwrap())
    }

    /// Has each core take the letters sent to it, and returns how many they
    /// were: none when the two ends are on one core.
    pub(in crate::router::stream) fn deliver(&self) -> [usize; 2] {
        for run in self.inboxes.borrow_mut().iter_mut() {
            assert_eq!(poll(run.as_mut(), Waker::noop()), Poll::Pending);
        }
        let taken = [0, 1].map(|core: usize| self.taken[core].take());
        assert!(self.streams.len() == 2 || taken == [0, 0]);
        taken
    }
}

/// The streams of `n` cores, each with its inbox.
pub(super) fn connect(n: usize) -> impl Iterator<Item = (Rc<Streams>, Inbox<ToCore>)> {
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(n).unzip();
    iter::zip(0.., inboxes).map(move |(core, inbox)| {
        let streams = Streams::new(CoreId(core), senders.clone());
        (streams, inbox)
    })
}

/// Takes a letter of another core, on one that runs every shard, or none.
/// Returns the shard's end of the stream that it opens, if it opens one.
pub(super) fn take(streams: &Rc<Streams>, letter: ToCore, running: bool) -> Option<ShardEnd> {
    let ToCore::Stream(letter) = letter else {
        unreachable!("no control thread")
    };
    let (shard, end) = streams.take(letter, |shard| running.then_some(shard))?;
    assert_eq!(shard, end.head().shard);
    Some(end)
}

pub(super) fn assert_no_halves(streams: &Streams) {
    for halves in &streams.halves {
        let halves = halves.borrow();
        assert_eq!((halves.callers.len(), halves.shards.len()), (0, 0));
    }
}

/// Polls `future` once, with a waker that does nothing.
pub(in crate::router::stream) fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    poll(pin!(future), Waker::noop())
}

pub(in crate::router::stream) fn poll<F: Future + ?Sized>(
    future: Pin<&mut F>,
    waker: &Waker,
) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

/// A waker that counts how many times it is woken.
pub(in crate::router::stream) fn counting_waker() -> (Arc<AtomicUsize>, Waker) {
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
