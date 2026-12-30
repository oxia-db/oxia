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

use oxia_proto::replication::EntryId;

use super::*;
use crate::shard::tests::fixtures::*;

/// That of the first election of [`SHARD`].
const PICK: usize = SHARD as usize;

/// Members that are fenced, with the term and the offset of their head entries.
fn fenced(members: &[(&str, i64, i64)]) -> Vec<FencedMember> {
    let members = members.iter().map(|&(name, term, offset)| FencedMember {
        server: server(name),
        head: EntryId {
            term,
            offset,
            ..Default::default()
        },
        commit_offset: None,
    });
    members.collect()
}

struct Expected {
    leader: &'static str,
    followers: &'static [&'static str],
    ensemble: &'static [&'static str],
    is_pending: bool,
    left: Option<&'static str>,
}

/// The leader has the highest head entry, and a member of the ensemble leads if it ties with the `from` of
/// the pending change. `from`, ahead of every member, undoes the change: it takes the place of `to`, whatever
/// the head entry of `to`, which is deleted. `to` with the highest head entry finishes the change: `from` is
/// deleted.
#[test]
fn test_election_choose_leader_chooses_highest_head_entry() {
    let ensemble = ["s1", "s3", "s4"];
    let shard = ShardMetadata {
        ensemble_change: change("s2", "s4").into(),
        ..new_shard(&ensemble)
    };
    let check = |name: &str, members: &[(&str, i64, i64)], expected: Expected| {
        let choice = choose_leader(PICK, &shard, &fenced(members), None);
        assert_eq!(choice.leader.server, server(expected.leader), "{name}");
        let followers: Vec<_> = choice.followers.iter().map(|f| f.server.clone()).collect();
        assert_eq!(names(&followers), expected.followers, "{name}");
        assert_eq!(names(&choice.ensemble), expected.ensemble, "{name}");
        assert_eq!(
            choice.change,
            expected.is_pending.then(|| change("s2", "s4")),
            "{name}"
        );
        assert_eq!(choice.left, expected.left.map(server), "{name}");
    };
    let pending = |leader| Expected {
        leader,
        followers: &["s3", "s4"],
        ensemble: &["s1", "s3", "s4"],
        is_pending: true,
        left: None,
    };
    let undone = |followers| Expected {
        leader: "s2",
        followers,
        ensemble: &["s1", "s3", "s2"],
        is_pending: false,
        left: Some("s4"),
    };
    check(
        "higher term wins over a higher offset",
        &[("s1", 3, 1), ("s3", 2, 9), ("s4", 2, 4)],
        pending("s1"),
    );
    check(
        "a member ties with from",
        &[("s2", 2, 5), ("s1", 2, 5), ("s3", 2, 4), ("s4", -1, -1)],
        pending("s1"),
    );
    check(
        "to has the highest head entry",
        &[("s1", 2, 5), ("s3", 2, 4), ("s4", 2, 6), ("s2", 2, 5)],
        Expected {
            leader: "s4",
            followers: &["s1", "s3"],
            ensemble: &["s1", "s3", "s4"],
            is_pending: false,
            left: Some("s2"),
        },
    );
    check(
        "from ahead by its offset",
        &[("s3", 2, 4), ("s4", 1, 9), ("s2", 2, 5)],
        undone(&["s3"]),
    );
    check(
        "from ahead by its term, to isn't the lowest",
        &[("s3", 2, 4), ("s4", 2, 9), ("s2", 3, 5)],
        undone(&["s3"]),
    );
    check(
        "from ahead, to missed the fence",
        &[("s1", 2, 4), ("s3", 2, 3), ("s2", 2, 5)],
        undone(&["s1", "s3"]),
    );
}

/// Among the members that tie at the highest head entry, the preferred leader leads, else any: the next one for the next
/// shard, so that those that lose one leader together don't all go to the same member.
#[test]
fn test_election_choose_leader_chooses_among_tied_head_entries() {
    let shard = new_shard(&["s1", "s2", "s3"]);
    // Whatever the order of the answers
    let fenced = fenced(&[("s3", 2, 4), ("s2", 2, 5), ("s1", 2, 5)]);
    let choose = |pick, preferred| choose_leader(pick, &shard, &fenced, preferred);

    for pick in 0..4 {
        assert_eq!(
            choose(pick, Some("s2")).leader.server,
            server("s2"),
            "preferred"
        );
        let any = if pick % 2 == 0 { "s1" } else { "s2" };
        let choice = choose(pick, Some("s3"));
        assert_eq!(
            choice.leader.server,
            server(any),
            "the preferred one is behind"
        );
        assert_eq!(choice, choose(pick, None), "any");
        assert_eq!(choice.followers.len(), 2);
        assert!(!choice.followers.contains(&choice.leader));
        assert_eq!(choice.ensemble, shard.ensemble);
    }
}

/// After a split, the members of a child start from snapshots of the parent, each at its own time. One that
/// started first and then lost its stream has entries, of the parent's term, and ends before the others, which
/// have none since their snapshot, and all that is committed. It must not lead: they would lose the rest.
#[test]
fn test_election_choose_leader_leaves_out_who_ends_before_a_snapshot() {
    let shard = new_shard(&["s1", "s2", "s3"]);
    let leader = |shard: &ShardMetadata, members: &[(&str, i64, i64)], preferred| {
        let choice = choose_leader(PICK, shard, &fenced(members), preferred);
        let followers = choice.followers.len();
        (choice.leader.server, followers, choice.left)
    };
    let behind = ("s1", 4, 80);
    let chosen = leader(&shard, &[behind, ("s2", -1, 100)], Some("s1"));
    assert_eq!(chosen, (server("s2"), 1, None));
    let chosen = leader(&shard, &[behind, ("s2", -1, 90), ("s3", -1, 100)], None);
    assert_eq!(chosen, (server("s3"), 2, None));
    // One with the entries up to there, and more, leads
    let chosen = leader(&shard, &[behind, ("s2", -1, 100), ("s3", 4, 100)], None);
    assert_eq!(chosen, (server("s3"), 2, None));
    // A member that has nothing at all says nothing
    let chosen = leader(&shard, &[behind, ("s2", -1, -1)], None);
    assert_eq!(chosen, (server("s1"), 1, None));

    // The same for the member that leaves, on either side
    let changing = ShardMetadata {
        ensemble_change: change("s4", "s3").into(),
        ..shard
    };
    let chosen = leader(
        &changing,
        &[("s4", 4, 80), ("s1", -1, 100), ("s2", 4, 70)],
        None,
    );
    assert_eq!(chosen, (server("s1"), 1, None));
    let chosen = leader(
        &changing,
        &[("s4", -1, 100), ("s1", 4, 80), ("s2", 4, 70)],
        None,
    );
    assert_eq!(chosen, (server("s4"), 2, Some(server("s3"))));
}

/// A log of an earlier term can go on past what a snapshot has: its last entries were never committed, as a log of a
/// later term that ends before it tells. It must not lead either, on whichever side of a pending change that one is.
#[test]
fn test_election_choose_leader_leaves_out_a_log_of_an_earlier_term() {
    let shard = new_shard(&["s1", "s2", "s3"]);
    let members = fenced(&[("s1", 2, 40), ("s2", -1, 50), ("s3", 1, 60)]);
    let choice = choose_leader(PICK, &shard, &members, Some("s3"));
    assert_eq!(choice.leader.server, server("s2"));
    assert_eq!(choice.followers.len(), 2);
    // Without the later term, nothing tells
    let choice = choose_leader(PICK, &shard, &members[1..], None);
    assert_eq!(choice.leader.server, server("s3"));

    // Only the member that leaves has the later term
    let changing = ShardMetadata {
        ensemble_change: change("s6", "s5").into(),
        ..new_shard(&["s1", "s2", "s3", "s4", "s5"])
    };
    let members = fenced(&[("s6", 2, 40), ("s1", 1, 60), ("s4", -1, 50), ("s5", -1, 45)]);
    let choice = choose_leader(PICK, &changing, &members, None);
    assert_eq!(choice.leader.server, server("s4"));
    assert_eq!(choice.change, Some(change("s6", "s5")));
}
