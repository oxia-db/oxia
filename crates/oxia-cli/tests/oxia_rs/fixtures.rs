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

//! The servers that the tests of the binary run as processes, and what the tests ask of them.

use std::process::Command;

use super::{oxia_rs, stdout};

/// The start of the line that a server logs once it is ready, up to the port of the clients.
pub const PUBLIC_PORT: &str = r#"Started Grpc server grpc_server="public" bind_address=127.0.0.1:"#;

/// The one that follows it, of a data server, up to the port of the cluster.
pub const INTERNAL_PORT: &str =
    r#"Started Grpc server grpc_server="internal" bind_address=127.0.0.1:"#;

/// The banner is in `output`, with `fields` and the version, aligned as Go
/// aligns them.
pub fn assert_banner(output: &str, fields: &[(&str, &str)]) {
    assert!(output.starts_with("\n      ⣼⣦⡀   ⣀⣀⣀⣀⣀⣀"), "{output}");
    let build = stdout(&oxia_rs(&["version"]));
    let version = build
        .lines()
        .next()
        .unwrap()
        .strip_prefix("oxia-rs version ");
    let version = ("Version", version.unwrap());
    let width = fields.iter().map(|(name, _)| name.len()).max().unwrap();
    for (name, value) in fields.iter().chain([&version]) {
        let line = format!("    {name:<width$}  {value}");
        assert!(
            output.lines().any(|l| l.ends_with(&line)),
            "no {line:?} in {output}"
        );
    }
}

pub fn assert_no_banner(output: &str) {
    assert!(
        !output.contains("Component") && !output.contains('⣿'),
        "{output}"
    );
}

/// Calls `method` of the server on `port` with `message`, as the coordinator of
/// the instance `a` does, whatever the server answers.
pub async fn call(port: u16, method: &str, message: &'static [u8]) {
    use http::{HeaderMap, HeaderName, HeaderValue};
    use oxia_rpc::client::{Client, build_endpoint};

    let instance = (
        HeaderName::from_static("instance-id"),
        HeaderValue::from_static("a"),
    );
    let endpoint = build_endpoint(&format!("127.0.0.1:{port}"), None).unwrap();
    let client = Client::new(endpoint.connect_lazy());
    let headers = HeaderMap::from_iter([instance]);
    let _ = client.invoke(method, message.into(), headers, None).await;
}

/// Watches the health of the server on `port`, in a call that goes on once it has its first answer.
pub async fn watch_health(port: u16) -> oxia_rpc::client::ClientStream {
    use oxia_rpc::client::{Client, build_endpoint};

    let endpoint = build_endpoint(&format!("127.0.0.1:{port}"), None).unwrap();
    let client = Client::new(endpoint.connect_lazy());
    let path = "/grpc.health.v1.Health/Watch";
    let stream = client.open(path, http::HeaderMap::new(), None);
    let stream = stream.await.unwrap();
    stream.send_message(bytes::Bytes::new()).await.unwrap();
    stream.close_send();
    assert!(stream.message().await.unwrap().is_some());
    stream
}

/// Has the sockets of `process` that listen on `port` listen no more.
pub fn stop_listening(process: &std::process::Child, port: u16) {
    use rustix::io::Errno;
    use rustix::net::{Shutdown, shutdown, sockopt::socket_acceptconn};
    use rustix::process::{Pid, PidfdFlags, PidfdGetfdFlags, pidfd_getfd, pidfd_open};

    let pidfd = pidfd_open(Pid::from_child(process), PidfdFlags::empty()).unwrap();
    let files = std::fs::read_dir(format!("/proc/{}/fd", process.id())).unwrap();
    let files = files.map(|file| file.unwrap().file_name().into_string().unwrap());
    let listeners = files.filter_map(|file| {
        // It may have closed since
        let copy = pidfd_getfd(&pidfd, file.parse().unwrap(), PidfdGetfdFlags::empty()).ok()?;
        let listens = socket_acceptconn(&copy).is_ok_and(|listens| listens);
        let listener = listens.then(|| std::net::TcpListener::from(copy))?;
        (listener.local_addr().unwrap().port() == port).then_some(listener)
    });
    // All of them before the first stops: the process ends then
    let listeners: Vec<_> = listeners.collect();
    assert!(!listeners.is_empty());
    for listener in &listeners {
        match shutdown(listener, Shutdown::Both) {
            Ok(()) | Err(Errno::NOTCONN) => {}
            Err(error) => panic!("{error}"),
        }
    }
}

/// Checks that each of the `lines` of `logs` has the address of the client, and
/// that none is in the span of a call.
pub fn assert_names_the_client(logs: &str, lines: &[&str]) {
    for line in lines {
        let line = format!("{line} peer=127.0.0.1:");
        assert!(logs.contains(&line), "no {line:?} in {logs}");
    }
    assert!(!logs.contains("grpc.server"), "{logs}");
}

/// A process of `oxia-rs`, whose output is collected as it comes.
pub struct RunningServer {
    pub child: std::process::Child,
    pub output: std::sync::Arc<std::sync::Mutex<String>>,
}

impl RunningServer {
    pub fn start(args: &[&str]) -> RunningServer {
        use std::io::Read;
        use std::process::Stdio;

        let mut child = Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let output = std::sync::Arc::<std::sync::Mutex<String>>::default();
        let readers: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().unwrap()),
            Box::new(child.stderr.take().unwrap()),
        ];
        for mut reader in readers {
            let output = std::sync::Arc::clone(&output);
            std::thread::spawn(move || {
                let mut buffer = [0; 4096];
                while let Ok(read @ 1..) = reader.read(&mut buffer) {
                    let text = String::from_utf8_lossy(&buffer[..read]);
                    output.lock().unwrap().push_str(&text);
                }
            });
        }
        RunningServer { child, output }
    }

    /// Waits for `text` in the output of the process.
    pub fn wait_for(&self, text: &str) {
        for _ in 0..600 {
            if self.output.lock().unwrap().contains(text) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        panic!("no {text:?} in {}", self.output.lock().unwrap());
    }

    pub fn public_port(&self) -> u16 {
        self.port(PUBLIC_PORT)
    }

    pub fn internal_port(&self) -> u16 {
        self.port(INTERNAL_PORT)
    }

    /// The port of the address that the output has after `line`.
    fn port(&self, line: &str) -> u16 {
        let output = self.output.lock().unwrap();
        let (_, rest) = output.split_once(line).unwrap();
        let digits = rest.split(|c: char| !c.is_ascii_digit()).next().unwrap();
        digits.parse().unwrap()
    }

    /// Sends `signal` to the process, which must exit 0: its output.
    pub fn stop(mut self, signal: &str) -> String {
        let pid = self.child.id().to_string();
        let killed = Command::new("kill").args(["-s", signal, &pid]).status();
        assert!(killed.unwrap().success());
        let status = self.child.wait().unwrap();
        let output = self.output.lock().unwrap().clone();
        assert!(status.success(), "{status}: {output}");
        output
    }
}

/// A test that fails leaves no process behind.
impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A directory of the test's, removed after it.
pub struct TempDir(std::path::PathBuf);

impl TempDir {
    pub fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("oxia-rs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }

    pub fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
