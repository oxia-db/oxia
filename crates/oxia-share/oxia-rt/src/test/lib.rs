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

//! What the servers need of compio's runtime where the kernel refuses io_uring, which a filter of
//! seccomp, Linux's, has it do.

#![cfg(target_os = "linux")]

use std::net::{TcpListener, TcpStream};
use std::process::Command;

use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};
use compio::runtime::Runtime;

/// A runtime probes the operations of io_uring as it starts: once it runs, it
/// accepts on io_uring though io_uring can't be set up anymore, as when the
/// files run out. A probe at the first accept failed, and the accept ran on a
/// thread, which owned the socket that it accepted twice and closed it twice.
/// It runs in a process of its own, whose probe no other test has made.
#[test]
fn test_a_runtime_probes_io_uring_as_it_starts() {
    if !in_child_process("test_a_runtime_probes_io_uring_as_it_starts") {
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    Runtime::new().unwrap().block_on(async move {
        deny_io_uring_setup(libc::EMFILE);
        let listener = compio::net::TcpListener::from_std(listener).unwrap();
        let client = TcpStream::connect(address).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        assert_eq!(stream.peer_addr().unwrap(), client.local_addr().unwrap());
    });
}

/// Docker's default profile of seccomp refuses io_uring with `EPERM`: the
/// runtime starts on the polling driver instead, and accepts, writes and reads
/// files on it.
#[test]
fn test_a_runtime_polls_where_io_uring_is_refused() {
    if !in_child_process("test_a_runtime_polls_where_io_uring_is_refused") {
        return;
    }
    deny_io_uring_setup(libc::EPERM);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let path = std::env::temp_dir().join(format!("oxia-rt-polls-{}", std::process::id()));
    Runtime::new().unwrap().block_on(async move {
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

/// Fails `io_uring_setup` on this thread with `errno`, with a
/// filter of seccomp.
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
