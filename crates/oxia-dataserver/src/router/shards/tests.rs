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
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;
use crate::router::inbox::inbox;
use crate::router::service::tests::serving_and_closing;

/// The core makes the shards that the control thread places on it, once each,
/// and knows where the others run, until they leave.
#[test]
fn test_shards_take_follows_the_table() {
    let core = Core::new();
    core.added(1, 1);
    core.added(2, 0);
    assert_eq!(core.place(1), "here, made 1");
    assert_eq!(core.place(2), "on 0");
    assert_eq!(core.place(3), "none");
    assert_eq!(core.shards.running(1).unwrap().id, 1);
    assert!(core.shards.running(2).is_none());
    assert!(core.shards.running(3).is_none());

    core.shards.take(Update::Removed { shard: 2 });
    assert_eq!(core.place(2), "none");
    core.added(2, 1);
    assert_eq!(core.place(2), "here, made 2");
    assert_eq!(core.place(1), "here, made 1");
}

/// A hit costs nothing: no question, and no allocation.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_shards_get_costs_nothing_shared() {
    let core = Core::new();
    core.added(1, 1);
    core.added(2, 0);
    let (n, ()) = allocated_bytes(|| {
        for _ in 0..100 {
            assert!(matches!(core.shards.get(1), Some(Place::Here(_))));
            assert!(matches!(core.shards.get(2), Some(Place::There(CoreId(0)))));
            assert!(core.shards.running(1).is_some());
            assert!(core.shards.get(3).is_none());
        }
    });
    assert_eq!(n, 0);
    assert!(core.control().is_empty());
}

/// A call asks whatever its core knows, which may be behind, and waits for the
/// answer to its own question: it gets what the core has been told by then.
#[test]
fn test_shards_ask_waits_for_its_answer() {
    let core = Core::new();
    core.added(2, 0);
    let mut first = pin!(core.shards.ask(1, true));
    assert!(poll(first.as_mut()).is_pending());
    let first_answer = core.asked(1, true);
    let mut second = pin!(core.shards.ask(2, false));
    assert!(poll(second.as_mut()).is_pending());
    let second_answer = core.asked(2, false);

    core.added(1, 0);
    core.shards.take(Update::Removed { shard: 2 });
    assert!(poll(first.as_mut()).is_pending());
    assert!(poll(second.as_mut()).is_pending());
    core.shards.take(Update::Answer(second_answer));
    assert!(poll(first.as_mut()).is_pending());
    let Poll::Ready(Ok(None)) = poll(second.as_mut()) else {
        unreachable!()
    };
    core.shards.take(Update::Answer(first_answer));
    let Poll::Ready(Ok(Some(Place::There(CoreId(0))))) = poll(first.as_mut()) else {
        unreachable!()
    };
}

/// A call that opens its shard asks again when the shard has left by the time
/// that the call goes on.
#[test]
fn test_shards_ask_opens_a_shard_that_left_meanwhile() {
    let core = Core::new();
    let mut ask = pin!(core.shards.ask(1, true));
    for _ in 0..2 {
        assert!(poll(ask.as_mut()).is_pending());
        let answer = core.asked(1, true);
        core.added(1, 0);
        core.shards.take(Update::Answer(answer));
        core.shards.take(Update::Removed { shard: 1 });
    }
    assert!(poll(ask.as_mut()).is_pending());
    let answer = core.asked(1, true);
    core.added(1, 1);
    core.shards.take(Update::Answer(answer));
    let Poll::Ready(Ok(Some(Place::Here(_)))) = poll(ask.as_mut()) else {
        unreachable!()
    };
}

/// A call that ends before its answer comes leaves nothing behind.
#[test]
fn test_shards_take_drops_the_answer_of_a_call_that_ended() {
    let core = Core::new();
    let answer = {
        let mut ask = pin!(core.shards.ask(1, false));
        assert!(poll(ask.as_mut()).is_pending());
        core.asked(1, false)
    };
    assert!(answer.is_closed());
    core.shards.take(Update::Answer(answer));
}

/// Without a control thread, which stopped before the question or after, the
/// server is closing.
#[test]
fn test_shards_ask_without_a_control_thread() {
    let core = Core::new();
    let mut asked = pin!(core.shards.ask(1, true));
    assert!(poll(asked.as_mut()).is_pending());
    core.control.take();
    let mut late = pin!(core.shards.ask(1, false));
    for ask in [poll(asked.as_mut()), poll(late.as_mut())] {
        let Poll::Ready(Err(error)) = ask else {
            unreachable!()
        };
        assert_eq!(error, ProtocolError::ResourceUnavailable);
    }
}

/// Once the table has closed the copy, which says so, the core refuses the
/// calls for every shard, as Go's director does once closed: a lookup finds
/// nothing, and a question gets `ErrResourceUnavailable`, whether its call
/// opens its shard or not.
#[test]
fn test_shards_take_close_refuses_every_call() {
    let core = Core::new();
    core.added(1, 1);
    core.added(2, 0);
    let (closed, mut answered) = oneshot::channel();
    core.shards.take(Update::Close(closed));
    assert_eq!(answered.try_recv(), Ok(()));
    for shard in [1, 2, 3] {
        assert_eq!(core.place(shard), "none");
        assert!(core.shards.running(shard).is_none());
    }
    for (shard, open) in [(3, true), (1, false)] {
        let mut ask = pin!(core.shards.ask(shard, open));
        assert!(poll(ask.as_mut()).is_pending());
        let answer = core.asked(shard, open);
        core.shards.take(Update::Answer(answer));
        let Poll::Ready(Err(error)) = poll(ask.as_mut()) else {
            unreachable!()
        };
        assert_eq!(error, ProtocolError::ResourceUnavailable);
    }
}

/// Once the table has closed the copy, the core closes the shards that it
/// runs, one at a time, in the order of their ids, and those of no other
/// core. It runs none after.
#[test]
fn test_shards_close_running_closes_each_shard_in_turn() {
    let (control, _questions) = inbox();
    let closes = Rc::new(RefCell::new(Vec::new()));
    let new_shard = serving_and_closing(|_, _| {}, {
        let closes = Rc::clone(&closes);
        move |shard| {
            let closes = Rc::clone(&closes);
            Box::pin(async move {
                closes.borrow_mut().push(format!("closing {}", shard.id));
                yield_once().await;
                closes.borrow_mut().push(format!("closed {}", shard.id));
            })
        }
    });
    let shards = Shards::new(CoreId(1), control, new_shard);
    for shard in [5, 3, 7, 1, 6, 2, 4] {
        let core = CoreId(usize::from(shard != 7));
        shards.take(Update::Added { shard, core });
    }
    shards.take(Update::Close(oneshot::channel().0));
    let mut closing = pin!(shards.close_running());
    while poll(closing.as_mut()).is_pending() {}
    let expected =
        (1..=6).flat_map(|shard| [format!("closing {shard}"), format!("closed {shard}")]);
    assert_eq!(closes.take(), expected.collect::<Vec<_>>());
    assert_eq!(format!("{shards:?}"), "Shards { running: [], .. }");
}

#[test]
fn test_shards_fmt_lists_the_running_shards() {
    let core = Core::new();
    for (shard, on) in [(3, 1), (4, 0), (1, 1), (2, 1)] {
        core.added(shard, on);
    }
    let shards = format!("{:?}", core.shards);
    assert_eq!(shards, "Shards { running: [1, 2, 3], .. }");
}

/// A shard that leaves is off its core at once, and then off the table of the
/// control thread.
#[test]
fn test_entry_leave_takes_the_shard_off_the_table() {
    let core = Core::new();
    core.added(1, 1);
    let shard = core.shards.running(1).unwrap();
    shard.entry.take().unwrap().leave();
    assert_eq!(core.place(1), "none");
    assert!(matches!(core.control()[..], [ToControl::Left { shard: 1 }]));
}

/// A shard that its core has outlived has nothing to leave.
#[test]
fn test_entry_leave_after_its_core_has_stopped() {
    let core = Core::new();
    core.added(1, 1);
    let shard = core.shards.running(1).unwrap();
    drop(core);
    assert_eq!(Rc::strong_count(&shard), 1);
    shard.entry.take().unwrap().leave();
}

/// A shard that knows which one it is of those that its core made.
struct Numbered {
    id: i64,
    number: usize,
    entry: Cell<Option<Entry<Numbered>>>,
}

/// The second of the cores of a server, whose control thread the test is.
struct Core {
    shards: Rc<Shards<Numbered>>,
    /// The task of the inbox of the control thread, until it stops.
    control: RefCell<Option<Pin<Box<dyn Future<Output = ()>>>>>,
    /// What that inbox has got since the test last looked.
    sent: Rc<RefCell<Vec<ToControl>>>,
}

impl Core {
    fn new() -> Self {
        let (sender, control) = inbox();
        let made = Cell::new(0);
        let shards = Shards::new(CoreId(1), sender, move |id, entry| {
            made.update(|made| made + 1);
            Numbered {
                id,
                number: made.get(),
                entry: Cell::new(Some(entry)),
            }
        });
        let sent = Rc::new(RefCell::new(Vec::new()));
        let control = control.run({
            let sent = Rc::clone(&sent);
            move |letter| sent.borrow_mut().push(letter)
        });
        Core {
            shards,
            control: RefCell::new(Some(Box::pin(control))),
            sent,
        }
    }

    /// Tells the core that `shard` runs on `core`.
    fn added(&self, shard: i64, core: usize) {
        let core = CoreId(core);
        self.shards.take(Update::Added { shard, core });
    }

    /// Where the core has `shard`.
    fn place(&self, shard: i64) -> String {
        match self.shards.get(shard) {
            Some(Place::Here(shard)) => format!("here, made {}", shard.number),
            Some(Place::There(core)) => format!("on {}", core.0),
            None => "none".to_owned(),
        }
    }

    /// What the core has sent to the control thread since the last time.
    fn control(&self) -> Vec<ToControl> {
        let mut control = self.control.borrow_mut();
        let _ = poll(control.as_mut().unwrap().as_mut());
        self.sent.take()
    }

    /// The answer to the one question that the core has asked since the last
    /// time: where `shard` runs, for a call that opens it or not.
    fn asked(&self, shard: i64, open: bool) -> oneshot::Sender<()> {
        let mut sent = self.control();
        let Some(ToControl::Find {
            core,
            shard: asked,
            open: opens,
            answer,
        }) = sent.pop()
        else {
            unreachable!()
        };
        assert_eq!((core, asked, opens), (self.shards.core, shard, open));
        assert!(sent.is_empty());
        answer
    }
}

/// Pending once, then ready.
async fn yield_once() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Polls `future` once, with a waker that does nothing.
fn poll<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}
