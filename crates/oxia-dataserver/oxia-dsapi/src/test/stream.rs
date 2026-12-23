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
use std::net::{Ipv4Addr, TcpListener};
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::Request;
use grpc_compio::client::{Endpoint, GrpcService};
use grpc_compio::server::{Call, Listener, Server, Service};
#[cfg(not(target_env = "msvc"))]
use oxia_db::tests::poll_now;
use oxia_proto::services::BytesCodec;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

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
                    replies.send(reply).await?;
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
                    replies.send("x").await?;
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
                replies.send("a").await?;
                pending().await
            }
        });
        assert_eq!(next(&mut stream).await, reply("a"));
        assert_eq!(Rc::strong_count(&held), 2);
        drop(stream);
        assert_eq!(Rc::strong_count(&held), 1);
    });
}

/// A change goes on once its caller is gone, and hears of it.
#[test]
fn test_run_to_end_outlives_its_caller() {
    run(|runtime| async move {
        let done = Rc::new(Cell::new(false));
        let change = run_to_end_with(&runtime, {
            let (runtime, done) = (runtime.clone(), Rc::clone(&done));
            |client_gone| async move {
                client_gone.await;
                runtime.sleep(Duration::from_millis(1)).await;
                done.set(true);
                Ok(())
            }
        });
        let ended = runtime.timeout(Duration::from_millis(5), change).await;
        assert!(ended.is_err() && !done.get());
        while !done.get() {
            runtime.sleep(Duration::from_millis(1)).await;
        }

        let answer = run_to_end(&runtime, async { Ok(5) }).await;
        assert_eq!(answer.unwrap(), 5);
        let refused = run_to_end(&runtime, async { Err::<(), _>(Status::aborted("x")) });
        assert_eq!(refused.await.unwrap_err().code(), Code::Aborted);
    });
}

/// The task of a change holds it once: that of a shard takes thousands of
/// bytes.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_run_to_end_holds_the_change_once() {
    run(|runtime| async move {
        let state = [7_u8; 1 << 13];
        let change = async move { Ok(state[0]) };
        let size = size_of_val(&change) as u64;
        let mut answer = Box::pin(run_to_end(&runtime, change));
        let (allocated, polled) = allocated_bytes(|| poll_now(&mut answer));
        assert!(polled.is_pending());
        let expected = size..2 * size;
        assert!(expected.contains(&allocated), "{allocated} for {size}");
        assert_eq!(answer.await.unwrap(), 7);
    });
}

/// A change that panics answers its call. The task has a runtime of its own,
/// as the test would end with that of `run`.
#[test]
fn test_run_to_end_of_a_change_that_panics() {
    run(|_| async {
        let change = async { panic!("the change panics") };
        let answer = run_to_end::<()>(&Runtime::compio(), change).await;
        assert_eq!(answer.unwrap_err().code(), Code::Internal);
    });
}

#[test]
fn test_into_single() {
    run(|_| async {
        let single = stream_replies(|replies| async move { Ok(replies.send("a").await?) });
        assert_eq!(single.into_single().await.unwrap(), "a");
        let none = stream_replies(|_| async { Ok(()) });
        assert_eq!(none.into_single().await.unwrap_err().code(), Code::Internal);
        let failed = stream_replies(|replies| async move {
            replies.send("a").await?;
            Err(Status::aborted("x"))
        });
        assert_eq!(
            failed.into_single().await.unwrap_err().code(),
            Code::Aborted
        );
    });
}

/// A service whose handler echoes the requests on a task of its own, and notes
/// how they end.
struct Apart {
    runtime: Runtime,
    ends: Rc<RefCell<Vec<&'static str>>>,
}

impl Service for Apart {
    async fn call(&self, mut call: Call) -> Status {
        let ends = Rc::clone(&self.ends);
        let requests = call.requests.into_streaming(BytesCodec);
        let mut replies = stream_apart(
            &self.runtime,
            requests,
            2,
            |mut requests, replies| async move {
                loop {
                    match requests.next().await {
                        Ok(Some(request)) if request == "refuse" => {
                            return Err(Status::aborted("refused"));
                        }
                        Ok(Some(request)) => replies.send(request).await?,
                        Ok(None) => break ends.borrow_mut().push("half-closed"),
                        Err(Cancelled) => {
                            ends.borrow_mut().push("cancelled");
                            return Err(Cancelled.into());
                        }
                    }
                }
                Ok(())
            },
        );
        while let Some(reply) = poll_fn(|cx| Pin::new(&mut replies).poll_next(cx)).await {
            match reply {
                Ok(reply) => call.responses.send_message(reply).await.unwrap(),
                Err(status) => return status,
            }
        }
        Status::ok("")
    }
}

/// The requests reach a handler on a task of its own, and its replies the
/// client; it hears that the client has sent them all, or is gone.
#[test]
fn test_stream_apart() {
    run(|runtime| async move {
        let ends = Rc::new(RefCell::new(Vec::new()));
        let service = Apart {
            runtime: runtime.clone(),
            ends: Rc::clone(&ends),
        };
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = socket.local_addr().unwrap();
        let router = Server::builder()
            .listener(Listener::from_std(socket).unwrap())
            .fallback(service);
        let _server = runtime.spawn(async move { router.serve().await.unwrap() });
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        let channel = endpoint.connect().await.unwrap();
        let open = || channel.call("/test/Echo", Request::new(()), 1024);

        let call = open().await.unwrap();
        for i in 0..100 {
            let message = Bytes::from(i.to_string());
            call.send_message(message.clone()).await.unwrap();
            assert_eq!(call.message().await.unwrap(), Some(message));
        }
        call.close_send();
        assert_eq!(call.message().await.unwrap(), None);
        assert_eq!(ends.take(), ["half-closed"]);

        let call = open().await.unwrap();
        call.send_message(Bytes::from("a")).await.unwrap();
        assert!(call.message().await.unwrap().is_some());
        drop(call);
        while ends.borrow().is_empty() {
            runtime.sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(ends.take(), ["cancelled"]);

        let call = open().await.unwrap();
        call.send_message(Bytes::from("refuse")).await.unwrap();
        assert_eq!(call.message().await.unwrap_err().code(), Code::Aborted);
    });
}

/// The two ends of a call with no server: the requests and their end, the
/// replies and theirs, and each side that hears that the other is gone.
#[test]
fn test_local_client() {
    run(|_| async {
        let (client, mut requests, replies) = LocalClient::open(1);
        client.send("a").await;
        assert_eq!(requests.next().await, Ok(Some(Bytes::from("a"))));
        client.finish().await;
        assert_eq!(requests.next().await, Ok(None));
        assert_eq!(replies.send("b").await, Ok(()));
        assert_eq!(client.next().await, Some(Bytes::from("b")));

        drop(client);
        replies.client_gone().await;
        assert_eq!(replies.send("c").await, Err(Cancelled));
        assert_eq!(requests.next().await, Err(Cancelled));

        let (client, _, _) = LocalClient::open(1);
        client.send("a").await;
        client.finish().await;
        assert_eq!(client.next().await, None);
    });
}
