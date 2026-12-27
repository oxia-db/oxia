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

//! What each change does to a shard in each state, as a table, with the order in which a refusal is
//! found when there is more than one reason.

use std::fmt::Write;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::{EnumValue, Message};
use oxia_db::tests::{poll_now, put, puts};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{Append, LogEntry};
use oxia_stream::LocalClient;

use crate::director::tests::{Env, NAMESPACE, Sd, simulate};
use crate::error::ShardError;
use crate::{
    FollowerHead, Leadership, NewFollower, NewTermConfig, Role, ShardControl, ShardReplication,
};

/// The states, which are in term 2 but for the first two.
const STATES: [&str; 8] = [
    "no files",
    "not a member",
    "fenced",
    // Seen as fenced until its first entry
    "follower, streaming",
    "follower, stream ended",
    // Seen as a follower
    "follower with an entry, streaming",
    "follower with an entry, stream ended",
    "leader",
];

/// What each change, in the term after it, does in each of the [`STATES`]: `ok`, or the reason that it
/// is refused for, and what the shard shows after it, if that is something else than before.
///
/// - `term`: `TermInvalid`; `features`: `TermFeaturesUnsupported`; `role`: `RoleInvalid`; `leader`:
///   `NotLeader`; `member`: `NotMember`; `stream`: `StreamAlreadyOpen`; `full`: `AllFollowersAttached`.
/// - `No`: not a member; `Fe2`: fenced in term 2; `Fo2`: a follower; `Le2`: a leader; `gone`: closed.
const TABLE: &str = "
NewTerm 1              |ok Fe1     |ok Fe1     |term       |term       |term       |term       |term       |term
NewTerm 2              |ok Fe2     |ok Fe2     |ok         |ok         |ok         |ok Fe2     |ok Fe2     |role
NewTerm 3              |ok Fe3     |ok Fe3     |ok Fe3     |ok Fe3     |ok Fe3     |ok Fe3     |ok Fe3     |ok Fe3
NewTerm, bad feature 1 |features No|features   |term       |term       |term       |term       |term       |term
NewTerm, bad feature 2 |features No|features   |features   |features   |features   |features   |features   |features
NewTerm, bad feature 3 |features No|features   |features   |features   |features   |features   |features   |features
BecomeLeader 1         |role No    |role       |term       |term       |term       |term       |term       |role
BecomeLeader 2         |role No    |role       |ok Le2     |ok Le2     |ok Le2     |ok Le2     |ok Le2     |role
BecomeLeader 3         |role No    |role       |term       |term       |term       |term       |term       |role
Truncate 1             |role No    |role       |term       |stream     |term       |stream     |role       |term
Truncate 2             |role No    |role       |ok Fo2     |stream     |ok Fo2     |stream     |role       |ok Fo2
Truncate 3             |role No    |role       |term       |stream     |term       |stream     |role       |term
Replicate -            |member No  |member     |ok         |stream     |ok         |stream     |ok         |ok Fe2
Replicate 1            |member No  |member     |term       |term       |term       |term       |term       |term
Replicate 2            |member No  |member     |ok         |ok         |ok         |ok         |ok         |ok Fe2
Replicate 3            |member No  |member     |term       |term       |term       |term       |term       |term
InstallSnapshot -      |ok No      |ok         |ok         |stream     |ok         |stream     |ok         |ok Fe2
InstallSnapshot 1      |ok No      |ok         |term       |stream     |term       |stream     |term       |term
InstallSnapshot 2      |ok No      |ok         |ok         |stream     |ok         |stream     |ok         |ok Fe2
InstallSnapshot 3      |ok No      |ok         |term       |stream     |term       |stream     |term       |term
AddFollower 1          |leader     |leader     |term       |term       |term       |term       |term       |term
AddFollower 2          |leader     |leader     |leader     |leader     |leader     |leader     |leader     |full
AddFollower 3          |leader     |leader     |leader     |leader     |leader     |leader     |leader     |term
RemoveObserver 1       |leader     |leader     |term       |term       |term       |term       |term       |term
RemoveObserver 2       |leader     |leader     |leader     |leader     |leader     |leader     |leader     |ok
RemoveObserver 3       |leader     |leader     |leader     |leader     |leader     |leader     |leader     |term
Freeze 1               |leader     |leader     |term       |term       |term       |term       |term       |term
Freeze 2               |leader     |leader     |leader     |leader     |leader     |leader     |leader     |ok
Freeze 3               |leader     |leader     |leader     |leader     |leader     |leader     |leader     |term
Delete 1               |ok gone    |ok gone    |term       |term       |term       |term       |term       |term
Delete 2               |ok gone    |ok gone    |ok gone    |ok gone    |ok gone    |ok gone    |ok gone    |ok gone
Delete 3               |ok gone    |ok gone    |ok gone    |ok gone    |ok gone    |ok gone    |ok gone    |ok gone
";

/// A shard in one of the [`STATES`], with the end of the leader's stream, which is open as long as it
/// is there.
struct Started {
    sd: Rc<Sd>,
    _leader: Option<LocalClient>,
}

impl Started {
    async fn new(env: &Env, state: &str) -> Self {
        let sd = env.shard(1);
        if state != "no files" {
            sd.open(NAMESPACE, None).await.unwrap();
        }
        if !matches!(state, "no files" | "not a member") {
            sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        }
        if state == "leader" {
            lead(&sd, 2).await.unwrap();
        }
        let mut leader = None;
        if state.starts_with("follower") {
            let (client, requests, replies) = LocalClient::open(4);
            let streaming = oxia_rt::spawn({
                let sd = Rc::clone(&sd);
                async move {
                    let ended = sd.append_entries(NAMESPACE, 2, None, requests, replies);
                    let _ = ended.await;
                }
            });
            if state.contains("with an entry") {
                let append = Append {
                    term: 2,
                    commit_offset: INVALID_OFFSET,
                    entry: LogEntry {
                        term: 2,
                        value: vec![0x0a, 0x02, 0x0a, 0x00],
                        ..LogEntry::default()
                    }
                    .into(),
                    ..Append::default()
                };
                client.send(append.encode_to_vec()).await;
                client.next().await.expect("an ack");
            }
            if state.ends_with("streaming") {
                streaming.detach();
                oxia_rt::yield_now().await;
                leader = Some(client);
            } else {
                client.finish().await;
                streaming.await.unwrap();
            }
        }
        Started {
            sd,
            _leader: leader,
        }
    }

    /// What the shard shows.
    async fn shows(&self) -> String {
        // Once the changes before have ended
        let _ = self.sd.remove_observer(i64::MIN, "", 0).await;
        match self.sd.get_status().await {
            Ok(status) if status.role == Role::NotMember => "No".to_owned(),
            Ok(status) => format!("{:.2}{}", format!("{:?}", status.role), status.term),
            Err(ShardError::NotMember) => "no files".to_owned(),
            Err(ShardError::Closed) => "gone".to_owned(),
            Err(error) => panic!("{error}"),
        }
    }
}

async fn lead(sd: &Sd, term: i64) -> Result<(), ShardError> {
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    sd.become_leader(NAMESPACE, leadership).await
}

/// The reason of `error`, of a shard that has `role`, which it says too.
fn reason(error: &ShardError, role: Role) -> &'static str {
    match error {
        ShardError::TermInvalid { .. } => "term",
        ShardError::TermFeaturesUnsupported { .. } => "features",
        ShardError::RoleInvalid { role: said } if *said == role => "role",
        ShardError::NotLeader { role: said } if *said == role => "leader",
        ShardError::NotMember => "member",
        ShardError::StreamAlreadyOpen => "stream",
        ShardError::AllFollowersAttached => "full",
        error => panic!("{error:?} of a {role:?}"),
    }
}

/// Asks `sd` for `change`, whose last word is its term, `-` without one.
async fn ask(sd: &Sd, change: &str) -> Result<(), ShardError> {
    let (change, term) = change.rsplit_once(' ').unwrap();
    let term = term.parse().unwrap_or(INVALID_TERM);
    match change {
        "NewTerm" => sd.new_term(NAMESPACE, Some(term), None).await.map(drop),
        "NewTerm, bad feature" => {
            let config = NewTermConfig {
                features: vec![EnumValue::from(999)],
                ..NewTermConfig::default()
            };
            let fenced = sd.new_term(NAMESPACE, Some(term), Some(config));
            fenced.await.map(drop)
        }
        "BecomeLeader" => lead(sd, term).await,
        "Truncate" => {
            let truncated = sd.truncate(NAMESPACE, term, INVALID_OFFSET);
            truncated.await.map(drop)
        }
        "Replicate" => {
            let (_client, requests, replies) = LocalClient::open(1);
            let mut streaming = pin!(sd.append_entries(NAMESPACE, term, None, requests, replies));
            assert!(poll_now(streaming.as_mut()).is_pending());
            let _ = sd.remove_observer(i64::MIN, "", 0).await;
            for _ in 0..3 {
                oxia_rt::yield_now().await;
            }
            match poll_now(streaming.as_mut()) {
                Poll::Ready(refused) => refused,
                // Taken
                Poll::Pending => Ok(()),
            }
        }
        // Of a leader that sends no chunk
        "InstallSnapshot" => {
            let (client, requests, replies) = LocalClient::open(1);
            client.finish().await;
            let installed = sd.install_snapshot(NAMESPACE, term, None, requests, replies);
            installed.await
        }
        "AddFollower" => {
            let new_follower = NewFollower {
                term,
                head: FollowerHead {
                    name: "f1".to_owned(),
                    ..FollowerHead::default()
                },
                observer: None,
                features_supported: None,
            };
            sd.add_follower(new_follower).await
        }
        "RemoveObserver" => sd.remove_observer(term, "f1", 1).await,
        "Freeze" => sd.freeze(term, true).await.map(drop),
        "Delete" => sd.delete(NAMESPACE, term).await,
        change => panic!("{change}"),
    }
}

/// Every change in every state. Where there is more than one reason to refuse it, the first is found
/// in the order of Go's: mostly the term before the role, but not always.
#[compio::test]
async fn each_change_does_in_each_state_what_the_table_says() {
    simulate(async |env| {
        let mut table = String::from("\n");
        for line in TABLE.trim().lines() {
            let change = line.split('|').next().unwrap().trim();
            write!(table, "{change:<23}").unwrap();
            for state in STATES {
                let shard = Started::new(&env, state).await;
                let role = match shard.sd.get_status().await {
                    Ok(status) => status.role,
                    Err(_) => Role::NotMember,
                };
                let before = shard.shows().await;
                let answer = ask(&shard.sd, change).await;
                let mut cell = answer
                    .map_or_else(|error| reason(&error, role), |()| "ok")
                    .to_owned();
                let after = shard.shows().await;
                if after != before {
                    cell = format!("{cell} {after}");
                }
                write!(table, "|{cell:<11}").unwrap();
                shard.sd.close().await.unwrap();
                env.shard(1).delete(NAMESPACE, i64::MAX).await.unwrap();
            }
            table.truncate(table.trim_end().len());
            table.push('\n');
        }
        assert_eq!(table, TABLE, "{table}");
    })
    .await;
}

/// A leader steps down for a truncation of its term before it looks at the log: it is fenced once the
/// log refuses it.
#[compio::test]
async fn a_leader_whose_truncation_is_refused_has_stepped_down() {
    simulate(async |env| {
        let shard = Started::new(&env, "leader").await;
        let write = puts(vec![put("a", "v")]);
        shard.sd.write_and_wait(write).await.unwrap();
        let truncated = shard.sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await;
        let err = truncated.unwrap_err();
        assert!(
            matches!(err, ShardError::TruncateBelowCommitOffset { .. }),
            "{err}"
        );
        assert_eq!(shard.shows().await, "Fe2");
        shard.sd.close().await.unwrap();
    })
    .await;
}
