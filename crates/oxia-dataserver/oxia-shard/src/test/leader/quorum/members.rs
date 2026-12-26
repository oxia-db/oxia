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

use super::*;

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Quorum<F, R> {
    /// The members that get the entries, in the order in which they close: the followers,
    /// then the observers with the shard that they observe for.
    pub(crate) async fn members(&self) -> Vec<String> {
        let members = self.look(|actor| {
            let names = actor.downstreams.keys().map(|member| match member {
                Member::Follower(name) => name.clone(),
                Member::Observer { name, shard } => format!("{name}:{shard}"),
            });
            names.collect()
        });
        members.await.unwrap()
    }
}

#[test]
fn the_followers_close_before_the_observers() {
    let observer = |name: &str, shard| Member::Observer {
        name: name.to_owned(),
        shard,
    };
    let mut members = vec![
        observer("a", 2),
        Member::Follower("b".to_owned()),
        observer("a", 1),
        Member::Follower("a".to_owned()),
    ];
    members.sort();
    let expected = [
        Member::Follower("a".to_owned()),
        Member::Follower("b".to_owned()),
        observer("a", 1),
        observer("a", 2),
    ];
    assert_eq!(members, expected);
}
