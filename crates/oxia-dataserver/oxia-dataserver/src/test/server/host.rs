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

use super::fixtures::*;
use super::*;

#[test]
fn test_server_start_on_runs_on_its_host() {
    Runtime::block_on_compio(|runtime| async move {
        let disks = Disks::default();
        let leader_host = TestHost::new(&disks, &runtime);
        let follower_host = TestHost::new(&disks, &runtime);
        let leader = Server::start_on(&leader_host, leader_host.options(2))
            .await
            .unwrap();
        let follower = Server::start_on(&follower_host, follower_host.options(2))
            .await
            .unwrap();
        assert_ne!(leader.internal_port(), follower.internal_port());
        assert_ne!(leader.public_port(), leader.internal_port());
        let follower_address = format!("127.0.0.1:{}", follower.internal_port());
        let leader_client = connect(&runtime, leader.internal_port()).await;
        let follower_client = connect(&runtime, follower.internal_port()).await;
        bind(&leader_client).await;
        bind(&follower_client).await;

        let head: NewTermResponse =
            coordinate(&follower_client, NEW_TERM, &new_term_request(1)).await;
        let _: NewTermResponse = coordinate(&leader_client, NEW_TERM, &new_term_request(1)).await;
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [(
                follower_address.clone(),
                head.head_entry_id.into_option().unwrap(),
            )]
            .into_iter()
            .collect(),
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse =
            coordinate(&leader_client, BECOME_LEADER, &become_leader).await;
        let assignment = ShardAssignment {
            shard: 0,
            leader: format!("127.0.0.1:{}", leader.public_port()).into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![assignment],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..ShardAssignments::default()
        };
        let assignments = assignments.encode_to_vec();
        let messages: [&[u8]; 1] = [&assignments];
        let (pushed, _push) =
            start(&leader_client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &messages).await;
        let (_, (code, message, _)) = answer(pushed).await;
        assert_eq!(code, "0", "{message}");
        let public_client = connect(&runtime, leader.public_port()).await;
        let write = PbWriteRequest {
            puts: vec![put("key", "value")],
            ..PbWriteRequest::default()
        };
        let headers = [("shard-id", "0"), ("namespace", DEFAULT_NAMESPACE)];
        let messages: [&[u8]; 1] = [&write.encode_to_vec()];
        let (call, _send) = start(&public_client, WRITE_STREAM, &headers, &messages).await;
        let (messages, (code, message, _)) = answer(call).await;
        assert_eq!((code.as_str(), messages.len()), ("0", 1), "{message}");
        let status = GetStatusRequest {
            shard: 0,
            ..GetStatusRequest::default()
        };
        let status: GetStatusResponse = coordinate(&leader_client, GET_STATUS, &status).await;
        assert_eq!(status.commit_offset, 0);
        drop((leader_client, follower_client, public_client));
        leader.close().await;
        follower.close().await;
        assert!(
            TestHost::manifest_written(&disks),
            "each server wrote its MANIFEST on its disk"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_server_start_on_refuses_authentication_on_a_port() {
    let error = Runtime::block_on_compio(async |runtime| {
        let host = TestHost::new(&Disks::default(), &runtime);
        let mut options = host.options(1);
        options.server.internal.auth.provider = PROVIDER_OIDC.to_owned();
        Server::start_on(&host, options).await.unwrap_err()
    })
    .expect("compio starts");
    assert!(matches!(error, StartError::Unsupported(_)), "{error}");
    assert_eq!(
        error.to_string(),
        "a host doesn't serve TLS or authentication on a port"
    );
}

#[test]
fn test_server_start_on_fails_as_its_host() {
    Runtime::block_on_compio(|runtime| async move {
        let disks = Disks::default();
        let host = TestHost::new(&disks, &runtime);
        let mut options = host.options(1);
        options.server.public.bind_address = "refused:0".to_owned();
        let error = Server::start_on(&host, options).await.unwrap_err();
        assert!(matches!(error, StartError::Bind(_)), "{error}");
        let mut options = host.options(1);
        options.server.internal.bind_address = "refused:0".to_owned();
        let error = Server::start_on(&host, options).await.unwrap_err();
        assert!(matches!(error, StartError::Bind(_)), "{error}");

        let host = TestHost::new(&disks, &runtime);
        host.fs.fail_at(1);
        let error = Server::start_on(&host, host.options(1)).await.unwrap_err();
        assert!(matches!(error, StartError::Snapshots(_)), "{error}");
        // The operations of the disk after the removal of the snapshots read or
        // write the manifest
        let manifest_failed = async |n| {
            let host = TestHost::new(&disks, &runtime);
            host.fs.fail_at(n);
            let error = Server::start_on(&host, host.options(1)).await.unwrap_err();
            matches!(error, StartError::Manifest(_))
        };
        let mut n = 1;
        while !manifest_failed(n).await {
            n += 1;
        }

        // Options that don't validate, and TLS that can't be configured, on a
        // port or for the replication
        let mut options = host.options(1);
        options.storage.wal.dir = PathBuf::from("/data/db");
        let error = Server::start_on(&host, options).await.unwrap_err();
        assert!(matches!(error, StartError::Options(_)), "{error}");
        let invalid_tls = TlsOptions {
            enabled: Some(true),
            min_version: 0x0301,
            ..TlsOptions::default()
        };
        let mut options = host.options(1);
        options.server.public.tls = invalid_tls.clone();
        let error = Server::start_on(&host, options).await.unwrap_err();
        assert!(matches!(error, StartError::Tls(_)), "{error}");
        let mut options = host.options(1);
        options.replication.tls = invalid_tls;
        let error = Server::start_on(&host, options).await.unwrap_err();
        assert!(matches!(error, StartError::Tls(_)), "{error}");
    })
    .expect("compio starts");
}

fn host_options(cores: usize) -> Options {
    let mut options = Options::default();
    options.server.cores = cores;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir = PathBuf::from("/data/db");
    options.feature_flags.authority_validation = Some(false);
    options
}

/// The disks of the servers of a test, to check what they wrote.
type Disks = Rc<RefCell<Vec<SimFs>>>;

struct TestHost {
    runtime: Runtime,
    fs: SimFs,
    wal_dir: tempfile::TempDir,
}

impl TestHost {
    fn options(&self, cores: usize) -> Options {
        let mut options = host_options(cores);
        options.storage.wal.dir = self.wal_dir.path().to_path_buf();
        options
    }

    fn new(disks: &Disks, runtime: &Runtime) -> TestHost {
        let fs = SimFs::new();
        disks.borrow_mut().push(fs.clone());
        TestHost {
            runtime: runtime.clone(),
            fs,
            wal_dir: tempfile::tempdir().unwrap(),
        }
    }

    fn manifest_written(disks: &Disks) -> bool {
        let manifest = Path::new("/data/db").join("MANIFEST");
        disks
            .borrow()
            .iter()
            .all(|fs| fs.durable(&manifest).is_some())
    }
}

impl Host for TestHost {
    type Fs = SimFs;

    fn fs(&self) -> SimFs {
        self.fs.clone()
    }

    fn runtime(&self) -> Runtime {
        self.runtime.clone()
    }
}
