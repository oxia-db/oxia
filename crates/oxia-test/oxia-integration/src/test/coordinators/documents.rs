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

use std::time::Instant;

use oxia_coord_metadata::MemoryStore;
use oxia_proto::io::oxia::proto::v1::ClusterConfiguration;

use super::*;
use crate::join;

/// Longer than anything that has a limit here.
const LONG: Duration = Duration::from_secs(60);

/// The documents that two coordinators share, and how each reaches them.
struct Shared {
    store: MemoryStore,
    record: Arc<Record>,
}

impl Shared {
    fn new() -> Self {
        Shared {
            store: MemoryStore::new(),
            record: Record::new(2),
        }
    }

    /// The documents of the coordinator `i`.
    fn documents(&self, i: usize) -> RemoteDocuments {
        let documents = MemoryProvider::new(&self.store, &format!("coordinator-{i}"));
        RemoteDocuments::new(i, Arc::clone(&self.record), documents)
    }

    fn set_link(&self, i: usize, link: Link) {
        self.record.change(|state| state.links[i] = link);
    }

    fn leases(&self) -> usize {
        self.record.lock().leases
    }
}

fn status(instance_id: &str) -> ClusterStatus {
    ClusterStatus {
        instance_id: instance_id.to_owned(),
        ..ClusterStatus::default()
    }
}

/// Whether `event` comes within `limit`.
async fn comes_within(limit: Duration, event: impl Future<Output = ()>) -> bool {
    oxia_rt::timeout(limit, event).await.is_ok()
}

#[test]
fn test_documents_record_each_status_that_is_stored() {
    crate::test(
        "test_documents_record_each_status_that_is_stored",
        || async {
            let shared = Shared::new();
            let documents = shared.documents(0);
            let missing = documents.load::<ClusterStatus>().await.unwrap().version;
            let first = documents.store(&status("a"), &missing).await.unwrap();
            let outdated = documents.store(&status("b"), &missing).await;
            assert!(matches!(
                outdated,
                Err(MetadataError::VersionOutdated(DocumentKind::Status))
            ));
            documents.store(&status("c"), &first).await.unwrap();
            let config = ClusterConfiguration::default();
            documents.store(&config, &missing).await.unwrap();
            let loaded = documents.load::<ClusterStatus>().await.unwrap();
            assert_eq!(loaded.document, status("c"));
            assert_eq!(shared.record.lock().statuses, [status("a"), status("c")]);
        },
    );
}

/// The status can still be read, and the configuration again once it is repaired.
#[test]
fn test_broken_configuration_is_not_read() {
    crate::test("test_broken_configuration_is_not_read", || async {
        let shared = Shared::new();
        let documents = shared.documents(0);
        shared.record.change(|state| state.is_config_broken = true);
        let broken = documents.load::<ClusterConfiguration>().await.unwrap_err();
        assert!(
            matches!(
                broken,
                MetadataError::DocumentInvalid {
                    kind: DocumentKind::Configuration,
                    ..
                }
            ),
            "{broken}"
        );
        documents.load::<ClusterStatus>().await.unwrap();
        shared.record.change(|state| state.is_config_broken = false);
        documents.load::<ClusterConfiguration>().await.unwrap();
    });
}

/// The one that is cut off gets no answer, and stops to lead after 12 s, by its own clock: nobody tells it. One that is
/// back before that goes on.
#[test]
fn test_coordinator_that_is_cut_off_finds_out_by_itself() {
    crate::test(
        "test_coordinator_that_is_cut_off_finds_out_by_itself",
        || async {
            let shared = Shared::new();
            let documents = shared.documents(0);
            documents.become_leader().await.unwrap();
            assert_eq!(documents.leader().as_deref(), Some("coordinator-0"));
            // It asks again for the lease that it has
            documents.become_leader().await.unwrap();
            assert_eq!(shared.leases(), 1);

            let lost = async {
                documents.leadership_lost().await;
                Instant::now()
            };
            let cut_off = async {
                shared.set_link(0, Link::CutOff);
                let asked = Instant::now();
                let failed = documents.load::<ClusterStatus>().await.unwrap_err();
                assert_eq!(failed.to_string(), "the documents don't answer");
                assert_eq!(asked.elapsed().as_secs(), REQUEST_TIMEOUT.as_secs());
                shared.set_link(0, Link::Connected);
                oxia_rt::sleep(LONG).await;
                shared.set_link(0, Link::CutOff);
                Instant::now()
            };
            let (lost, cut_off) = join(lost, cut_off).await;
            assert_eq!((lost - cut_off).as_secs(), RENEW_DEADLINE.as_secs());

            // It can't give up its leadership, nor does it by its end
            documents.close().await;
            drop(documents);
            let next = shared.documents(1);
            let leads = async { next.become_leader().await.unwrap() };
            assert!(!comes_within(LONG, leads).await);
            shared.store.revoke_leadership();
            next.become_leader().await.unwrap();
            assert_eq!(shared.leases(), 2);
        },
    );
}

/// What a paused coordinator sent arrives once it goes on, and it hears by then that it doesn't lead.
#[test]
fn test_coordinator_that_is_paused_goes_on_where_it_was() {
    crate::test(
        "test_coordinator_that_is_paused_goes_on_where_it_was",
        || async {
            let shared = Shared::new();
            let (documents, next) = (shared.documents(0), shared.documents(1));
            documents.become_leader().await.unwrap();
            shared.set_link(0, Link::Paused);
            let sent = status("late");
            let late = documents.store(&sent, &Version::Missing);
            let pause = async {
                shared.store.revoke_leadership();
                next.become_leader().await.unwrap();
                next.store(&status("next"), &Version::Missing)
                    .await
                    .unwrap();
                assert!(!comes_within(LONG, documents.leadership_lost()).await);
                shared.set_link(0, Link::Connected);
            };
            let (late, ()) = join(late, pause).await;
            assert!(matches!(late, Err(MetadataError::VersionOutdated(_))));
            assert!(comes_within(LONG, documents.leadership_lost()).await);
            assert_eq!(shared.record.lock().statuses, [status("next")]);
        },
    );
}

/// It still changes the documents, and hears that it doesn't lead only once it is told.
#[test]
fn test_coordinator_that_is_misled_goes_on_as_if_it_led() {
    crate::test(
        "test_coordinator_that_is_misled_goes_on_as_if_it_led",
        || async {
            let shared = Shared::new();
            let documents = shared.documents(0);
            documents.become_leader().await.unwrap();
            shared.set_link(0, Link::Misled);
            shared.store.revoke_leadership();
            assert!(!comes_within(LONG, documents.leadership_lost()).await);
            let stored = documents.store(&status("a"), &Version::Missing).await;
            stored.unwrap();
            shared.set_link(0, Link::Connected);
            assert!(comes_within(LONG, documents.leadership_lost()).await);
        },
    );
}

/// A standby hears of a change of the configuration, and gets the lease, only while it reaches the documents.
#[test]
fn test_standby_that_is_cut_off_waits_until_it_is_back() {
    crate::test(
        "test_standby_that_is_cut_off_waits_until_it_is_back",
        || async {
            let shared = Shared::new();
            let (leader, standby) = (shared.documents(0), shared.documents(1));
            leader.become_leader().await.unwrap();
            let changed = async {
                standby.config_changed().await;
                Instant::now()
            };
            let leads = async {
                standby.become_leader().await.unwrap();
                Instant::now()
            };
            let cut_off = async {
                oxia_rt::sleep(LONG).await;
                shared.set_link(1, Link::CutOff);
                oxia_rt::sleep(LONG).await;
                let config = ClusterConfiguration::default();
                leader.store(&config, &Version::Missing).await.unwrap();
                leader.close().await;
                oxia_rt::sleep(LONG).await;
                let back = Instant::now();
                shared.set_link(1, Link::Connected);
                back
            };
            let ((changed, leads), back) = join(join(changed, leads), cut_off).await;
            assert!(changed >= back && leads >= back);
            assert_eq!(standby.leader().as_deref(), Some("coordinator-1"));
        },
    );
}

/// Whether it waits for its turn or for the network.
#[test]
fn test_standby_that_closes_does_not_lead_any_more() {
    crate::test(
        "test_standby_that_closes_does_not_lead_any_more",
        || async {
            let shared = Shared::new();
            let leader = shared.documents(0);
            leader.become_leader().await.unwrap();
            for link in [Link::Connected, Link::CutOff] {
                let standby = shared.documents(1);
                shared.set_link(1, link);
                let close = async {
                    oxia_rt::sleep(LONG).await;
                    standby.close().await;
                };
                let (leads, ()) = join(standby.become_leader(), close).await;
                assert!(matches!(leads, Err(MetadataError::Closed)));
            }
            assert_eq!(shared.leases(), 1);
        },
    );
}
