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

use super::super::tests::{Fixture, POLICY, closes};

#[compio::test]
async fn test_data_server_controller_close_is_idempotent() {
    let fixture = Fixture::new().await;
    let controller = fixture.start(POLICY);
    controller.close().await;
    closes(controller).await;
}

/// Closed before its workers ran, or as they wait for a handshake.
#[compio::test]
async fn test_close_ends_the_workers_wherever_they_are() {
    let fixture = Fixture::new().await;
    fixture.server.block_handshakes();
    closes(fixture.start(POLICY)).await;

    let controller = fixture.start(POLICY);
    super::super::tests::eventually(|| fixture.server.handshakes() > 0).await;
    controller.drain();
    closes(controller).await;
}

#[compio::test]
async fn test_controller_debug() {
    let fixture = Fixture::new().await;
    let controller = fixture.start(POLICY);
    let text = format!("{controller:?}");
    assert!(text.contains("my-server:8190"), "{text}");
    closes(controller).await;
}
