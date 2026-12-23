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

use std::cell::RefCell;
use std::iter;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use super::*;
use crate::router::inbox::{Inbox, inbox};

/// A new shard goes to the core with the fewest shards, the first of them,
/// and one that leaves makes room on its core.
#[test]
fn test_route_table_open_picks_the_core_with_the_fewest_shards() {
    let mut server = Server::new(3);
    let placed: Vec<_> = (1..=5).map(|shard| server.open(shard)).collect();
    assert_eq!(placed, [0, 1, 2, 0, 1]);
    server.table.take(ToControl::Left { shard: 1 });
    server.table.take(ToControl::Left { shard: 4 });
    let placed: Vec<_> = (6..=9).map(|shard| server.open(shard)).collect();
    assert_eq!(placed, [0, 0, 2, 0]);
}

/// Two calls that race for a new shard get the same core: every core learns
/// of it once, and each call has its answer after its core has.
#[test]
fn test_route_table_find_opens_a_shard_once() {
    let mut server = Server::new(2);
    server.find(0, 5, true);
    server.find(1, 5, true);
    assert_eq!(
        server.letters(),
        [["5 on 0", "answer"], ["5 on 0", "answer"]]
    );
}

/// A call that doesn't open its shard changes nothing, and only its core gets
/// an answer.
#[test]
fn test_route_table_find_opens_nothing_unless_asked() {
    let mut server = Server::new(2);
    server.find(1, 5, false);
    assert_eq!(server.letters(), [vec![], vec!["answer"]]);
    server.find(0, 5, true);
    server.find(1, 5, false);
    let letters = [vec!["5 on 0", "answer"], vec!["5 on 0", "answer"]];
    assert_eq!(server.letters(), letters);
}

/// The answer goes back to its core as it came, for the call that waits.
#[test]
fn test_route_table_find_sends_the_answer_back() {
    let mut server = Server::new(2);
    let (answer, mut answered) = oneshot::channel();
    server.table.take(ToControl::Find {
        core: CoreId(1),
        shard: 5,
        open: false,
        answer,
    });
    assert!(answered.try_recv().is_err());
    let [_, letters] = &mut server.cores[..] else {
        unreachable!()
    };
    let Some(Update::Answer(answer)) = letters.take().pop() else {
        unreachable!()
    };
    answer.send(()).unwrap();
    assert_eq!(answered.try_recv(), Ok(()));
}

/// The core of a new shard hears of it before the others do, which may send
/// it a call at once.
#[test]
fn test_route_table_open_tells_the_core_of_the_shard_first() {
    let mut server = Server::new(3);
    server.open(1);
    server.open(2);
    let told = Arc::new(Mutex::new(Vec::new()));
    for (core, letters) in server.cores.iter_mut().enumerate() {
        letters.wake_with(&Waker::from(Arc::new(Telling(core, Arc::clone(&told)))));
    }
    server.find(1, 3, true);
    assert_eq!(*told.lock().unwrap(), [2, 0, 1]);
}

/// The other cores learn that a shard has left its core, which knows.
#[test]
fn test_route_table_remove_tells_the_other_cores() {
    let mut server = Server::new(3);
    server.open(1);
    server.open(2);
    server.letters();
    server.table.take(ToControl::Left { shard: 2 });
    assert_eq!(server.letters(), [vec!["2 left"], vec![], vec!["2 left"]]);
    // It is opened again, as a new one
    server.find(2, 2, true);
    let letters = [vec!["2 on 1"], vec!["2 on 1"], vec!["2 on 1", "answer"]];
    assert_eq!(server.letters(), letters);
}

/// The close of the server closes the copy of each core, which answers with
/// its own sender.
#[test]
fn test_route_table_close_closes_the_copy_of_each_core() {
    let mut server = Server::new(2);
    server.open(1);
    server.letters();
    let (closed, answers): (Vec<_>, Vec<_>) = iter::repeat_with(oneshot::channel).take(2).unzip();
    server.table.take(ToControl::Close { closed });
    for (letters, mut answered) in iter::zip(&mut server.cores, answers) {
        let Ok([Update::Close(closed)]) = <[_; 1]>::try_from(letters.take()) else {
            unreachable!()
        };
        assert!(answered.try_recv().is_err());
        closed.send(()).unwrap();
        assert_eq!(answered.try_recv(), Ok(()));
    }
}

/// Once closed, the table places no more shards. A call gets its answer after
/// the close of its core's copy, which refuses it.
#[test]
fn test_route_table_find_opens_nothing_once_closed() {
    let mut server = Server::new(2);
    server.open(1);
    let closed = iter::repeat_with(|| oneshot::channel().0).take(2);
    server.table.take(ToControl::Close {
        closed: closed.collect(),
    });
    server.find(1, 5, true);
    server.find(0, 1, true);
    let letters = [
        vec!["1 on 0", "answer", "close", "answer"],
        vec!["1 on 0", "close", "answer"],
    ];
    assert_eq!(server.letters(), letters);
}

/// A table, and the inboxes of its cores.
struct Server {
    table: RouteTable,
    cores: Vec<Letters>,
}

impl Server {
    fn new(cores: usize) -> Self {
        let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(cores).unzip();
        Server {
            table: RouteTable::new(senders),
            cores: inboxes.into_iter().map(Letters::new).collect(),
        }
    }

    /// Sends the question of a call on `core`, whose answer no one awaits.
    fn find(&mut self, core: usize, shard: i64, open: bool) {
        self.table.take(ToControl::Find {
            core: CoreId(core),
            shard,
            open,
            answer: oneshot::channel().0,
        });
    }

    /// Opens `shard` for a call on the first core, and returns its core.
    fn open(&mut self, shard: i64) -> usize {
        self.find(0, shard, true);
        self.table.cores[&shard].0
    }

    /// What each core has been told since the last time.
    fn letters(&mut self) -> Vec<Vec<String>> {
        let told = |update| match update {
            Update::Added { shard, core } => format!("{shard} on {}", core.0),
            Update::Removed { shard } => format!("{shard} left"),
            Update::Answer(_) => "answer".to_owned(),
            Update::Close(_) => "close".to_owned(),
        };
        let cores = self.cores.iter_mut();
        cores
            .map(|letters| letters.take().into_iter().map(told).collect())
            .collect()
    }
}

/// The inbox of a core, which the test reads.
struct Letters {
    run: Pin<Box<dyn Future<Output = ()>>>,
    taken: Rc<RefCell<Vec<Update>>>,
}

impl Letters {
    fn new(inbox: Inbox<ToCore>) -> Self {
        let taken = Rc::new(RefCell::new(Vec::new()));
        let run = inbox.run({
            let taken = Rc::clone(&taken);
            move |letter| match letter {
                ToCore::Shards(update) => taken.borrow_mut().push(update),
                _ => unreachable!("the table sends only updates"),
            }
        });
        Letters {
            run: Box::pin(run),
            taken,
        }
    }

    /// What the core has been told since the last time.
    fn take(&mut self) -> Vec<Update> {
        self.wake_with(Waker::noop());
        self.taken.take()
    }

    /// Reads the inbox, and has the next letter wake `waker`.
    fn wake_with(&mut self, waker: &Waker) {
        let run = self.run.as_mut().poll(&mut Context::from_waker(waker));
        assert_eq!(run, Poll::Pending);
    }
}

/// Notes the core whose inbox got a letter.
struct Telling(usize, Arc<Mutex<Vec<usize>>>);

impl Wake for Telling {
    fn wake(self: Arc<Self>) {
        self.1.lock().unwrap().push(self.0);
    }
}
