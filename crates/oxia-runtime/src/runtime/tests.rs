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

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::fs::File;
use std::future::{self, Future, poll_fn};
use std::hint::black_box;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::process::Command;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, UNIX_EPOCH};

use rustix::io::Errno;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

use super::{Runtime, panic_message};
#[cfg(not(target_env = "msvc"))]
use crate::allocation::allocated_bytes;
use crate::{Elapsed, Instant, Simulation};

const SECOND: Duration = Duration::from_secs(1);

#[compio::test]
async fn test_runtime_compio_sleeps_times_out_and_spawns() {
    let rt = Runtime::compio();
    let start = rt.now();
    rt.sleep(Duration::from_millis(10)).await;
    assert!(rt.now() - start >= Duration::from_millis(10));
    let never = future::pending::<()>();
    assert_eq!(
        rt.timeout(Duration::from_millis(1), never).await,
        Err(Elapsed)
    );
    assert_eq!(rt.spawn(async { 7 }).await, 7);
    assert!(rt.random_below(10) < 10);
    let _ = rt.random_u64();
}

#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_runtime_compio_does_not_allocate() {
    assert_no_allocations(&Runtime::compio());
}

#[test]
fn test_runtime_block_on_compio_returns_the_output_of_main() {
    let output = Runtime::block_on_compio(|rt| async move { rt.spawn(async { 7 }).await });
    assert_eq!(output.unwrap(), 7);
}

/// The first task that panics ends the run with its message, though nobody
/// awaits it, as in a simulation. The second is too late.
#[test]
fn test_runtime_block_on_compio_panics_with_the_first_task_panic() {
    let panicked = catch_unwind(|| {
        Runtime::block_on_compio(|rt| async move {
            for message in ["first", "second"] {
                rt.clone()
                    .spawn(async move { panic!("{message}") })
                    .detach();
            }
            future::pending::<()>().await
        })
    });
    assert_eq!(panic_message(&*panicked.unwrap_err()), "first");
}

/// A task that panics in compio's last run of the tasks, once `main` has
/// finished, ends the run with its message too.
#[test]
fn test_runtime_block_on_compio_panics_with_a_task_panic_after_main() {
    let panicked = catch_unwind(|| {
        Runtime::block_on_compio(|rt| async move {
            rt.spawn(async { panic!("late") }).detach();
        })
    });
    assert_eq!(panic_message(&*panicked.unwrap_err()), "late");
}

/// Once a task has panicked, `main` doesn't run again.
#[test]
fn test_runtime_block_on_compio_runs_main_no_more_once_a_task_panicked() {
    let polls = Rc::new(Cell::new(0));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        Runtime::block_on_compio(|rt| {
            let polls = polls.clone();
            poll_fn(move |_| {
                polls.set(polls.get() + 1);
                rt.spawn(async { panic!("a task's panic") }).detach();
                Poll::<()>::Pending
            })
        })
    }));
    assert_eq!(panic_message(&*panicked.unwrap_err()), "a task's panic");
    assert_eq!(polls.get(), 1);
}

/// The tasks that still run when a task panics are dropped before the panic
/// goes on: compio leaks the tasks that it drops while a thread panics.
#[test]
fn test_runtime_block_on_compio_drops_the_tasks_before_the_panic() {
    let dropped = Rc::new(Cell::new(false));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        Runtime::block_on_compio(|rt| {
            let guard = Dropped(dropped.clone());
            async move {
                let pending = async move {
                    let _guard = guard;
                    future::pending::<()>().await;
                };
                rt.spawn(pending).detach();
                rt.spawn(async { panic!("a task's panic") }).detach();
                future::pending::<()>().await
            }
        })
    }));
    assert_eq!(panic_message(&*panicked.unwrap_err()), "a task's panic");
    assert!(dropped.get());
}

/// The panic of `main` ends the run with it, and the tasks that still run
/// are dropped before it goes on too.
#[test]
fn test_runtime_block_on_compio_panics_with_the_panic_of_main() {
    let dropped = Rc::new(Cell::new(false));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        Runtime::block_on_compio(|rt| {
            let guard = Dropped(dropped.clone());
            async move {
                let pending = async move {
                    let _guard = guard;
                    future::pending::<()>().await;
                };
                rt.spawn(pending).detach();
                // The task waits by now
                rt.spawn(async {}).await;
                panic!("main's panic")
            }
        })
    }));
    assert_eq!(panic_message(&*panicked.unwrap_err()), "main's panic");
    assert!(dropped.get());
}

/// compio doesn't start once the process may open no more files: its driver
/// opens one. It runs in a process of its own, whose limit of files it lowers.
#[test]
fn test_runtime_block_on_compio_returns_the_error_of_compio() {
    if !in_child_process("test_runtime_block_on_compio_returns_the_error_of_compio") {
        return;
    }
    let _files = exhaust_files();
    let started = Runtime::block_on_compio(|_| async {});
    let error = started.unwrap_err();
    assert_eq!(error.raw_os_error(), Some(Errno::MFILE.raw_os_error()));
}

/// A runtime probes the operations of io_uring as it starts: once it runs, it
/// accepts on io_uring though io_uring can't be set up anymore, as when the
/// files run out. A probe at the first accept failed, and the accept ran on a
/// thread, which owned the socket that it accepted twice and closed it twice.
/// It runs in a process of its own, whose probe no other test has made.
#[cfg(target_os = "linux")]
#[test]
fn test_runtime_block_on_compio_probes_io_uring_as_it_starts() {
    use std::net::{TcpListener, TcpStream};

    if !in_child_process("test_runtime_block_on_compio_probes_io_uring_as_it_starts") {
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let accepted = Runtime::block_on_compio(|_| async move {
        deny_io_uring_setup(libc::EMFILE);
        let listener = compio::net::TcpListener::from_std(listener).unwrap();
        let client = TcpStream::connect(address).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        assert_eq!(stream.peer_addr().unwrap(), client.local_addr().unwrap());
    });
    accepted.unwrap();
}

/// Docker's default profile of seccomp refuses io_uring with `EPERM`: the
/// runtime starts on the polling driver instead, and accepts, writes and reads
/// files on it.
#[cfg(target_os = "linux")]
#[test]
fn test_runtime_block_on_compio_polls_where_io_uring_is_refused() {
    use std::net::{TcpListener, TcpStream};

    use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};

    if !in_child_process("test_runtime_block_on_compio_polls_where_io_uring_is_refused") {
        return;
    }
    deny_io_uring_setup(libc::EPERM);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let path = std::env::temp_dir().join(format!("oxia-runtime-polls-{}", std::process::id()));
    let ran = Runtime::block_on_compio(|_| async move {
        let listener = compio::net::TcpListener::from_std(listener).unwrap();
        let client = TcpStream::connect(address).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        assert_eq!(stream.peer_addr().unwrap(), client.local_addr().unwrap());
        let mut file = compio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)
            .await
            .unwrap();
        file.write_all_at(b"polled".to_vec(), 0).await.0.unwrap();
        file.sync_all().await.unwrap();
        let (read, bytes) = file.read_exact_at(Vec::with_capacity(6), 0).await.into();
        read.unwrap();
        assert_eq!(bytes, b"polled");
        compio::fs::remove_file(&path).await.unwrap();
    });
    ran.unwrap();
}

#[test]
fn test_runtime_system_time_starts_on_a_fixed_date() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let start = rt.system_time();
    let since_epoch = start.duration_since(UNIX_EPOCH).unwrap();
    assert_eq!(since_epoch, Duration::from_secs(1_767_225_600));
    sim.block_on(rt.sleep(3 * SECOND));
    assert_eq!(rt.system_time(), start + 3 * SECOND);
}

#[test]
fn test_runtime_sleep_ends_in_virtual_time_in_deadline_order() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let start = sim.now();
    let ended = Rc::new(RefCell::new(Vec::new()));
    let tasks: Vec<_> = [3, 1, 2]
        .map(|seconds| {
            let (rt, ended) = (rt.clone(), ended.clone());
            rt.clone().spawn(async move {
                rt.sleep(seconds * SECOND).await;
                ended.borrow_mut().push((seconds, rt.now()));
            })
        })
        .into();
    sim.block_on(async {
        for task in tasks {
            task.await;
        }
    });
    assert_eq!(*ended.borrow(), [1, 2, 3].map(|s| (s, start + s * SECOND)));
}

#[test]
fn test_runtime_sleep_until_a_past_instant_ends_at_once() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    sim.block_on(rt.sleep(SECOND));
    let now = sim.now();
    sim.block_on(rt.sleep_until(Instant::default()));
    assert_eq!(sim.now(), now);
}

#[test]
fn test_runtime_timeout_ends_its_future_or_returns_its_output() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let start = sim.now();
    sim.block_on(async {
        assert_eq!(rt.timeout(SECOND, rt.sleep(2 * SECOND)).await, Err(Elapsed));
        let late = async {
            rt.sleep(SECOND).await;
            7
        };
        assert_eq!(rt.timeout(2 * SECOND, late).await, Ok(7));
        // Both timers wake the same task. A future done at the deadline wins.
        assert_eq!(rt.timeout(SECOND, rt.sleep(SECOND)).await, Ok(()));
    });
    assert_eq!(sim.now() - start, 3 * SECOND);
}

#[test]
fn test_runtime_spawn_returns_the_output() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    assert_eq!(sim.block_on(rt.spawn(async { 7 })), 7);
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_runtime_does_not_allocate() {
    let sim = Simulation::new(1);
    assert_no_allocations(&sim.runtime());
}

#[test]
fn test_runtime_debug() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    sim.block_on(rt.sleep(SECOND));
    assert_eq!(
        format!("{rt:?}"),
        "Runtime { backend: Sim(Simulation { now: Instant(1s), .. }), .. }"
    );
    assert_eq!(
        format!("{:?}", Runtime::compio()),
        "Runtime { backend: Compio(Panics { first: None, .. }), .. }"
    );
}

#[test]
fn test_join_handle_drop_cancels_and_detach_runs() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let ran = Rc::new(Cell::new(0));
    let task = |n| {
        let (rt, ran) = (rt.clone(), ran.clone());
        rt.clone().spawn(async move {
            rt.sleep(SECOND).await;
            ran.set(ran.get() + n);
        })
    };
    drop(task(1));
    task(10).detach();
    sim.block_on(rt.sleep(2 * SECOND));
    assert_eq!(ran.get(), 10);
}

#[compio::test]
async fn test_join_handle_compio_drop_cancels_and_detach_runs() {
    let rt = Runtime::compio();
    let ran = Rc::new(Cell::new(0));
    let task = |n| {
        let ran = ran.clone();
        rt.spawn(async move { ran.set(ran.get() + n) })
    };
    drop(task(1));
    task(10).detach();
    rt.sleep(Duration::from_millis(1)).await;
    assert_eq!(ran.get(), 10);
}

#[compio::test]
#[should_panic(expected = "a task's panic")]
async fn test_join_handle_compio_resumes_a_task_panic() {
    let rt = Runtime::compio();
    rt.spawn(async { panic!("a task's panic") }).await;
}

#[test]
fn test_join_handle_debug() {
    let sim = Simulation::new(1);
    let task = sim.runtime().spawn(async {});
    assert_eq!(format!("{task:?}"), "JoinHandle { .. }");
}

/// The message of a panic, as std's hook prints it, of each kind of payload.
#[test]
fn test_panic_message() {
    let payloads: [Box<dyn Any + Send>; 3] = [
        Box::new("literal"),
        Box::new("formatted".to_owned()),
        Box::new(7),
    ];
    let messages = payloads.map(|payload| panic_message(&*payload));
    assert_eq!(messages, ["literal", "formatted", "Box<dyn Any>"]);
}

/// Whether the test runs in the process of its own that it starts, which
/// passes, as it does in the process of the tests.
fn in_child_process(test: &str) -> bool {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return true;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let output = Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    false
}

/// Lowers the limit of files of the process, and opens files until it may
/// open no more.
fn exhaust_files() -> Vec<File> {
    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(64),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    let mut files = Vec::new();
    loop {
        match File::open("/dev/null") {
            Ok(file) => files.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(Errno::MFILE.raw_os_error()));
                return files;
            }
        }
    }
}

/// Sets its flag when it is dropped.
struct Dropped(Rc<Cell<bool>>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// Reads the clocks, draws random numbers, clones the runtime and runs a timeout
/// whose future is ready at once, none of which allocates (D39).
#[cfg(not(target_env = "msvc"))]
fn assert_no_allocations(rt: &Runtime) {
    let (allocated, poll) = allocated_bytes(|| {
        black_box((
            rt.now(),
            rt.system_time(),
            rt.random_u64(),
            rt.random_below(10),
        ));
        let rt = rt.clone();
        let mut timeout = pin!(rt.timeout(SECOND, future::ready(7)));
        timeout
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    });
    assert_eq!((allocated, poll), (0, Poll::Ready(Ok(7))));
}

/// Fails `io_uring_setup` on this thread with `errno`, with a
/// filter of seccomp.
#[cfg(target_os = "linux")]
fn deny_io_uring_setup(errno: i32) {
    use libc::{
        BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W, SECCOMP_RET_ALLOW,
        SECCOMP_RET_ERRNO, sock_filter,
    };

    let statement = |code: u32, k: u32| sock_filter {
        code: code as u16,
        jt: 0,
        jf: 0,
        k,
    };
    let mut filter = [
        statement(BPF_LD | BPF_W | BPF_ABS, 0),
        sock_filter {
            code: (BPF_JMP | BPF_JEQ | BPF_K) as u16,
            jt: 0,
            jf: 1,
            k: libc::SYS_io_uring_setup as u32,
        },
        statement(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | errno as u32),
        statement(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    rustix::thread::set_no_new_privs(true).unwrap();
    #[allow(unsafe_code, reason = "seccomp has no safe wrapper")]
    // SAFETY: the program points to its filter, which outlives the call, and
    // the kernel copies it.
    let installed = unsafe {
        libc::prctl(
            libc::PR_SET_SECCOMP,
            libc::SECCOMP_MODE_FILTER,
            &raw const program,
        )
    };
    assert_eq!(installed, 0, "{}", std::io::Error::last_os_error());
}
