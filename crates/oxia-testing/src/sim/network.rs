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
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::{pending, poll_fn};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Buf, Bytes};
use oxia_common::rpc::connection::{Dialed, Dialer, Io};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::rpc::grpc_server::Listener;
use oxia_common::security::ClientTlsConfig;
use oxia_runtime::{Instant, Runtime};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

#[cfg(test)]
mod tests;

/// A network of machines, each known by its IP address, whose connections
/// carry bytes in memory, in order, each write after a latency that the
/// network draws.
///
/// A test can partition two machines, which holds the bytes between them
/// until it heals them, as TCP retransmits them, and keeps new connections
/// from being made; and cut the connections between two machines, which fails
/// them on both sides, as a reset does. A connection whose end is dropped, as
/// when its machine crashes, ends: the other end reads what was sent before,
/// then the end of the stream.
#[derive(Clone)]
pub struct Network {
    shared: Rc<Shared>,
}

struct Shared {
    runtime: Runtime,
    latency: Cell<(Duration, Duration)>,
    listeners: RefCell<BTreeMap<SocketAddr, Vec<UnboundedSender<Accepted>>>>,
    partitions: RefCell<BTreeSet<(IpAddr, IpAddr)>>,
    connections: RefCell<Vec<Weak<RefCell<Pipe>>>>,
    next_port: Cell<u16>,
}

type Accepted = (SimStream, SocketAddr);

impl Network {
    /// A network whose latencies and draws are of `runtime`, a runtime of the
    /// simulation that no machine's crash ends. Its writes take no time until
    /// [`set_latency`](Self::set_latency).
    #[must_use]
    pub fn new(runtime: Runtime) -> Self {
        Network {
            shared: Rc::new(Shared {
                runtime,
                latency: Cell::new((Duration::ZERO, Duration::ZERO)),
                listeners: RefCell::default(),
                partitions: RefCell::default(),
                connections: RefCell::default(),
                next_port: Cell::new(40000),
            }),
        }
    }

    /// Makes each write take from `least` to `most` to arrive, each latency as
    /// likely as the others, and never before the writes before it.
    pub fn set_latency(&self, least: Duration, most: Duration) {
        assert!(least <= most, "{least:?} > {most:?}");
        self.shared.latency.set((least, most));
    }

    /// Binds `address`, with a listener for each of `count` cores. A connection
    /// to it goes to one of them, as the network draws.
    ///
    /// # Errors
    ///
    /// `AddrInUse` while a listener of an earlier bind of the address lives.
    pub fn bind(&self, address: SocketAddr, count: NonZeroUsize) -> io::Result<Vec<SimListener>> {
        let mut listeners = self.shared.listeners.borrow_mut();
        let bound = listeners.get(&address);
        if bound.is_some_and(|cores| cores.iter().any(|core| !core.is_closed())) {
            return Err(io::Error::from(io::ErrorKind::AddrInUse));
        }
        let (senders, ends) = (0..count.get())
            .map(|_| {
                let (sender, connections) = unbounded_channel();
                let listener = SimListener {
                    address,
                    connections: RefCell::new(connections),
                };
                (sender, listener)
            })
            .unzip();
        listeners.insert(address, senders);
        Ok(ends)
    }

    /// What the machine of `ip` dials with.
    #[must_use]
    pub fn dialer(&self, ip: IpAddr) -> Rc<dyn Dialer> {
        Rc::new(SimDialer {
            network: self.clone(),
            ip,
        })
    }

    /// Partitions the machines of `a` and `b`: what they send each other is
    /// held, and neither can connect to the other, until they are healed.
    pub fn partition(&self, a: IpAddr, b: IpAddr) {
        self.shared.partitions.borrow_mut().insert(pair(a, b));
    }

    /// Heals the partition of the machines of `a` and `b`, if any.
    pub fn heal(&self, a: IpAddr, b: IpAddr) {
        self.shared.partitions.borrow_mut().remove(&pair(a, b));
        self.each_between(a, b, |pipe| pipe.wake());
    }

    /// Heals every partition.
    pub fn heal_all(&self) {
        let healed = std::mem::take(&mut *self.shared.partitions.borrow_mut());
        for (a, b) in healed {
            self.each_between(a, b, |pipe| pipe.wake());
        }
    }

    /// Fails the connections between the machines of `a` and `b`, on both
    /// sides, as a reset does: what they hadn't read is lost.
    pub fn cut(&self, a: IpAddr, b: IpAddr) {
        self.each_between(a, b, |pipe| {
            pipe.reset = true;
            pipe.wake();
        });
    }

    fn each_between(&self, a: IpAddr, b: IpAddr, mut apply: impl FnMut(&mut Pipe)) {
        let mut connections = self.shared.connections.borrow_mut();
        connections.retain(|pipe| pipe.strong_count() > 0);
        for pipe in connections.iter().filter_map(Weak::upgrade) {
            let mut pipe = pipe.borrow_mut();
            if pair(pipe.ips[0], pipe.ips[1]) == pair(a, b) {
                apply(&mut pipe);
            }
        }
    }

    fn partitioned(&self, a: IpAddr, b: IpAddr) -> bool {
        self.shared.partitions.borrow().contains(&pair(a, b))
    }

    fn connect(&self, ip: IpAddr, address: SocketAddr) -> Option<SimStream> {
        let listeners = self.shared.listeners.borrow();
        let open: Vec<_> = listeners
            .get(&address)?
            .iter()
            .filter(|core| !core.is_closed())
            .collect();
        if open.is_empty() {
            return None;
        }
        let core = open[self.shared.runtime.random_below(open.len() as u64) as usize];
        let port = self.shared.next_port.get();
        self.shared.next_port.set(port.wrapping_add(1).max(40000));
        let pipe = Rc::new(RefCell::new(Pipe {
            ips: [ip, address.ip()],
            directions: [Direction::default(), Direction::default()],
            reset: false,
        }));
        self.shared
            .connections
            .borrow_mut()
            .push(Rc::downgrade(&pipe));
        let end = |side| SimStream {
            network: self.clone(),
            pipe: Rc::clone(&pipe),
            side,
            sleep: None,
        };
        core.send((end(1), SocketAddr::new(ip, port))).ok()?;
        Some(end(0))
    }

    fn latency(&self) -> Duration {
        let (least, most) = self.shared.latency.get();
        let spread = u64::try_from((most - least).as_nanos()).unwrap_or(u64::MAX);
        least + Duration::from_nanos(self.shared.runtime.random_below(spread.saturating_add(1)))
    }
}

impl std::fmt::Debug for Network {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Network")
            .field("listeners", &self.shared.listeners.borrow().len())
            .field("partitions", &*self.shared.partitions.borrow())
            .finish_non_exhaustive()
    }
}

fn pair(a: IpAddr, b: IpAddr) -> (IpAddr, IpAddr) {
    (a.min(b), a.max(b))
}

struct Pipe {
    ips: [IpAddr; 2],
    directions: [Direction; 2],
    reset: bool,
}

#[derive(Default)]
struct Direction {
    sent: VecDeque<(Instant, Bytes)>,
    shut: bool,
    gone: bool,
    reader: Option<Waker>,
}

impl Pipe {
    fn wake(&mut self) {
        for direction in &mut self.directions {
            if let Some(reader) = direction.reader.take() {
                reader.wake();
            }
        }
    }
}

/// An end of a connection of a [`Network`].
pub struct SimStream {
    network: Network,
    pipe: Rc<RefCell<Pipe>>,
    side: usize,
    sleep: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl std::fmt::Debug for SimStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pipe = self.pipe.borrow();
        f.debug_struct("SimStream")
            .field("local", &pipe.ips[self.side])
            .field("peer", &pipe.ips[1 - self.side])
            .finish_non_exhaustive()
    }
}

impl AsyncRead for SimStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let mut pipe = this.pipe.borrow_mut();
        if pipe.reset {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionReset)));
        }
        let partitioned = this.network.partitioned(pipe.ips[0], pipe.ips[1]);
        let now = this.network.shared.runtime.now();
        let incoming = &mut pipe.directions[1 - this.side];
        let Some((due, bytes)) = incoming.sent.front_mut() else {
            if incoming.shut {
                return Poll::Ready(Ok(()));
            }
            incoming.reader = Some(cx.waker().clone());
            return Poll::Pending;
        };
        if partitioned {
            incoming.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if *due <= now {
            this.sleep = None;
            let len = bytes.len().min(buf.remaining());
            buf.put_slice(&bytes[..len]);
            bytes.advance(len);
            if bytes.is_empty() {
                incoming.sent.pop_front();
            }
            return Poll::Ready(Ok(()));
        }
        let due = *due;
        drop(pipe);
        let runtime = &this.network.shared.runtime;
        let sleep = this
            .sleep
            .get_or_insert_with(|| Box::pin(runtime.sleep_until(due)));
        let _ = sleep.as_mut().poll(cx);
        Poll::Pending
    }
}

impl AsyncWrite for SimStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let latency = self.network.latency();
        let now = self.network.shared.runtime.now();
        let mut pipe = self.pipe.borrow_mut();
        if pipe.reset {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionReset)));
        }
        let outgoing = &mut pipe.directions[self.side];
        if outgoing.gone {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)));
        }
        let after = outgoing.sent.back().map_or(now, |(due, _)| *due);
        let due = (now + latency).max(after);
        outgoing.sent.push_back((due, Bytes::copy_from_slice(buf)));
        if let Some(reader) = outgoing.reader.take() {
            reader.wake();
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.shut();
        Poll::Ready(Ok(()))
    }
}

impl SimStream {
    fn shut(&self) {
        let mut pipe = self.pipe.borrow_mut();
        let outgoing = &mut pipe.directions[self.side];
        outgoing.shut = true;
        if let Some(reader) = outgoing.reader.take() {
            reader.wake();
        }
    }
}

impl Drop for SimStream {
    fn drop(&mut self) {
        self.shut();
        self.pipe.borrow_mut().directions[1 - self.side].gone = true;
    }
}

/// What the cores of a server accept the connections of a port from, on a
/// [`Network`].
pub struct SimListener {
    address: SocketAddr,
    connections: RefCell<UnboundedReceiver<Accepted>>,
}

impl std::fmt::Debug for SimListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimListener")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Listener for SimListener {
    type Stream = SimStream;

    fn local_addr(&self) -> SocketAddr {
        self.address
    }

    async fn accept(&self) -> io::Result<Accepted> {
        let next = poll_fn(|cx| self.connections.borrow_mut().poll_recv(cx)).await;
        Ok(next.expect("the network keeps the sender of a listener while it lives"))
    }

    async fn close(self) {
        self.connections.borrow_mut().close();
    }
}

struct SimDialer {
    network: Network,
    ip: IpAddr,
}

impl Dialer for SimDialer {
    fn dial(&self, address: &str, tls: Option<ClientTlsConfig>) -> Dialed {
        let refused = |message: &str| {
            let status = Status::new(Code::Unavailable, format!("dial tcp {address}: {message}"));
            Box::pin(async move { Err(status) }) as Dialed
        };
        if tls.is_some() {
            return refused("TLS isn't simulated");
        }
        let Ok(target) = address.parse::<SocketAddr>() else {
            return refused("not an address of the network");
        };
        if self.network.partitioned(self.ip, target.ip()) {
            return Box::pin(pending());
        }
        match self.network.connect(self.ip, target) {
            Some(stream) => Box::pin(async move { Ok(Box::new(stream) as Box<dyn Io>) }),
            None => refused("connection refused"),
        }
    }
}
