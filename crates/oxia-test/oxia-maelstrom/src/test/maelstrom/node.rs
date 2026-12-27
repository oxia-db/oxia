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

use std::fs;
use std::io::Cursor;

use serde_json::{Value, json};

use super::*;
use crate::maelstrom::messages::tests::Buffer;

#[compio::test]
async fn test_handle_init_skips_messages_before_init() {
    let dir = DataDir::new("skips");
    let output = Buffer::default();

    run_lines(
        &[READ, &init_message("n2")],
        &output,
        &dir.0,
        Path::new("cat"),
    )
    .await
    .unwrap();

    let init_ok: Value = serde_json::from_str(&output.lines()[0]).unwrap();
    assert_eq!(init_ok["body"]["type"], json!("init_ok"));
    assert_eq!(
        (init_ok["src"].as_str(), init_ok["dest"].as_str()),
        (Some("n2"), Some("c0"))
    );
    assert_eq!(init_ok["body"]["in_reply_to"], json!(2));
}

#[compio::test]
async fn test_run_fails_without_init() {
    let dir = DataDir::new("no-init");

    let error = run_lines(&[READ], &Buffer::default(), &dir.0, Path::new("cat"))
        .await
        .unwrap_err();

    assert!(matches!(error, NodeError::NoInit), "{error}");
}

#[compio::test]
async fn test_run_serves_data_server_until_input_ends() {
    let dir = DataDir::new("serves");
    let output = Buffer::default();

    run_lines(
        &[&init_message("n2"), READ],
        &output,
        &dir.0,
        Path::new("cat"),
    )
    .await
    .unwrap();

    let lines = output.lines();
    assert_eq!(lines.len(), 2, "{lines:?}");
    let error: Value = serde_json::from_str(&lines[1]).unwrap();
    assert_eq!(error["body"]["type"], json!("error"));
    assert_eq!(error["body"]["code"], json!(11));
    assert_eq!(error["body"]["in_reply_to"], json!(1));
    assert!(dir.0.join("n2").join("db").exists());
}

#[compio::test]
async fn test_run_serves_coordinator_until_input_ends() {
    let dir = DataDir::new("coordinator");
    let output = Buffer::default();
    let init = init_message("n1");

    run_lines(&[READ, &init, READ], &output, &dir.0, Path::new("cat"))
        .await
        .unwrap();

    assert_eq!(output.lines(), [init.as_str(), READ]);
    assert!(!dir.0.exists());
}

#[compio::test]
async fn test_run_fails_when_coordinator_cant_start() {
    let dir = DataDir::new("no-coordinator");

    let error = run_lines(
        &[&init_message("n1")],
        &Buffer::default(),
        &dir.0,
        &dir.0.join("missing"),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, NodeError::Io(_)), "{error}");
}

#[compio::test]
async fn test_run_fails_when_coordinator_fails() {
    let dir = DataDir::new("coordinator-fails");

    let error = run_lines(
        &[&init_message("n1")],
        &Buffer::default(),
        &dir.0,
        Path::new("false"),
    )
    .await
    .unwrap_err();

    assert!(
        error.to_string().starts_with("the coordinator node failed"),
        "{error}"
    );
}

#[compio::test]
async fn test_run_fails_when_data_server_cant_start() {
    let dir = DataDir::new("file");
    fs::write(&dir.0, b"").unwrap();

    let error = run_lines(
        &[&init_message("n2")],
        &Buffer::default(),
        &dir.0,
        Path::new("cat"),
    )
    .await
    .unwrap_err();

    assert!(
        error
            .to_string()
            .starts_with("failed to create dataserver manifest"),
        "{error}"
    );
}

#[compio::test]
async fn test_run_fails_when_data_server_wal_dir_is_data_dir() {
    let dir = DataDir::new("wal-is-db");
    let node = dir.0.join("n2");
    fs::create_dir_all(node.join("db")).unwrap();
    std::os::unix::fs::symlink(node.join("db"), node.join("wal")).unwrap();

    let error = run_lines(
        &[&init_message("n2")],
        &Buffer::default(),
        &dir.0,
        Path::new("cat"),
    )
    .await
    .unwrap_err();

    assert!(
        error.to_string().starts_with("failed to start dataserver"),
        "{error}"
    );
}

#[compio::test]
async fn test_run_fails_on_malformed_message() {
    for (name, lines) in [
        ("before init", ["not json".to_owned(), init_message("n2")]),
        ("after init", [init_message("n2"), "not json".to_owned()]),
    ] {
        let dir = DataDir::new(&format!("malformed-{}", name.replace(' ', "-")));
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();

        let error = run_lines(&lines, &Buffer::default(), &dir.0, Path::new("cat"))
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .starts_with(r#"failed to unmarshal "not json""#),
            "{name}: {error}"
        );
    }
}

#[compio::test]
async fn test_run_fails_on_unreadable_input() {
    for (name, input) in [
        ("before init", b"\xff\n".to_vec()),
        (
            "after init",
            [init_message("n2").as_bytes(), b"\n\xff\n"].concat(),
        ),
    ] {
        let dir = DataDir::new(&format!("unreadable-{}", name.replace(' ', "-")));

        let error = run(
            Cursor::new(input),
            Buffer::default(),
            &dir.0,
            Path::new("cat"),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, NodeError::Io(_)), "{name}: {error}");
    }
}

#[compio::test]
async fn test_run_fails_on_invalid_response_id() {
    let dir = DataDir::new("invalid-response");
    let response =
        r#"{"src":"n1","dest":"n2","body":{"type":"term-resp","in_reply_to":99,"m":{}}}"#;

    let error = run_lines(
        &[&init_message("n2"), response],
        &Buffer::default(),
        &dir.0,
        Path::new("cat"),
    )
    .await
    .unwrap_err();

    assert_eq!(error.to_string(), "invalid response id 99");
}

#[compio::test]
async fn test_run_fails_when_init_ok_cant_be_sent() {
    let dir = DataDir::new("closed");

    let error = run(
        Cursor::new(init_message("n2")),
        crate::maelstrom::messages::tests::Closed,
        &dir.0,
        Path::new("cat"),
    )
    .await
    .unwrap_err();

    assert!(
        error.to_string().starts_with("failed to write the message"),
        "{error}"
    );
}

/// A task that panics, here as it answers a health check, ends the process of the node, with the
/// message of the panic. The process is another run of this test.
#[compio::test]
async fn test_run_ends_the_process_when_a_task_panics() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        oxia_panic::exit_on_panic();
        let dir = DataDir::new("panics");
        let health = r#"{"src":"n1","dest":"n2","body":{"type":"health","msg_id":3,"m":{}}}"#;
        let input = Cursor::new([&init_message("n2"), health].join("\n"));
        let _ = run(input, PanicsOnHealth, &dir.0, Path::new("cat")).await;
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "maelstrom::node::tests::test_run_ends_the_process_when_a_task_panics",
            "--exact",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("a bug"), "{stderr}");
}

#[test]
fn test_data_dir_is_of_the_parent_process() {
    let dir = data_dir(Path::new("/tmp"));

    assert_eq!(
        dir,
        Path::new("/tmp/oxia-maelstrom").join(std::os::unix::process::parent_id().to_string())
    );
}

const READ: &str = r#"{"src":"c1","dest":"n2","body":{"type":"read","msg_id":1,"key":1}}"#;

fn init_message(node: &str) -> String {
    json!({"src": "c0", "dest": node, "body": {"type": "init", "msg_id": 2, "node_id": node, "node_ids": ["n1", "n2", "n3"]}}).to_string()
}

async fn run_lines(
    lines: &[&str],
    output: &Buffer,
    data_dir: &Path,
    coordinator: &Path,
) -> Result<(), NodeError> {
    run(
        Cursor::new(lines.join("\n")),
        output.clone(),
        data_dir,
        coordinator,
    )
    .await
}

/// An output that panics on the answer to a health check.
struct PanicsOnHealth;

impl Write for PanicsOnHealth {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        let line = String::from_utf8_lossy(line);
        assert!(!line.contains("health"), "a bug");
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct DataDir(PathBuf);

impl DataDir {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("oxia-maelstrom-node-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_file(&dir);
        DataDir(dir)
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
        let _ = fs::remove_file(&self.0);
    }
}
