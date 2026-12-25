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

use oxia_rt::Runtime;

use super::*;

/// The two ends of a call with no server: the requests and their end, the
/// replies and theirs, and each side that hears that the other is gone.
#[test]
fn test_local_client() {
    Runtime::block_on_compio(|_| async {
        let (client, mut requests, replies) = LocalClient::open(1);
        client.send("a").await;
        let request = requests.next().await.unwrap();
        assert_eq!(request, Some(Bytes::from("a")));
        client.finish().await;
        assert_eq!(requests.next().await.unwrap(), None);
        replies.send("b").await.unwrap();
        assert_eq!(client.next().await, Some(Bytes::from("b")));

        drop(client);
        replies.client_gone().await;
        for err in [
            replies.send("c").await.unwrap_err(),
            requests.next().await.unwrap_err(),
        ] {
            assert!(matches!(err, ShardError::Cancelled), "{err}");
        }

        let (client, _, _) = LocalClient::open(1);
        client.send("a").await;
        client.finish().await;
        assert_eq!(client.next().await, None);
    })
    .unwrap();
}
