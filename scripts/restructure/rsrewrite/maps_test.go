// Copyright 2023-2026 The Oxia Authors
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

package main

import "testing"

// useMap loads one map of ../maps alone.
func useMap(t *testing.T, name string) {
	t.Helper()
	maps = nil
	roots = map[string]bool{}
	loadMaps("../maps/" + name)
}

// The paths that moved to another crate than their parent module: a longer
// entry has to win over the parent's.
func TestMapsRewriteMovedPaths(t *testing.T) {
	cases := []struct{ m, old, want string }{
		{"A.map", "oxia_dataserver::controller::lead::index_key", "oxia_dataserver::db::index_keys::index_key"},
		{"C.map", "oxia_testing::sim::Cluster", "oxia_integration::Cluster"},
		{"C.map", "oxia_testing::sim", "oxia_integration"},
		{"C.map", "oxia_testing::maelstrom::node::Node", "oxia_maelstrom::maelstrom::node::Node"},
		{"D.map", "oxia_common::rpc::grpc::Code", "oxia_error::Code"},
		{"D.map", "oxia_common::rpc::grpc::MAX_SEND_MESSAGE_LEN", "oxia_rpc::grpc::MAX_SEND_MESSAGE_LEN"},
		{"D.map", "oxia_common::constant::DEFAULT_NAMESPACE", "oxia_config::DEFAULT_NAMESPACE"},
		{"D.map", "oxia_common::constant::ProtocolError", "oxia_error::ProtocolError"},
		{"D.map", "oxia_common::codec::read_yaml", "oxia_yaml::read_yaml"},
		{"D.map", "oxia_common::codec::tests::test_read_yaml", "oxia_yaml::codec::tests::test_read_yaml"},
		{"D.map", "oxia_common::rpc::grpc_server::listener::bind", "oxia_http::bind"},
		{"D.map", "oxia_common::rpc::grpc_server::listener::bind::maps_ipv4", "oxia_http::maps_ipv4"},
		{"D.map", "oxia_common::rpc::grpc_server::listener::tests::bind::test_split_host_port", "oxia_http::listener::tests::test_split_host_port"},
		{"D.map", "oxia_common::rpc::grpc_server::listener::tests::bind::test_grpc_server_start_returns_listen_error", "oxia_rpc::grpc_server::listener::tests::bind::test_grpc_server_start_returns_listen_error"},
		{"D.map", "oxia_common::rpc::grpcmetrics::RpcType", "oxia_rpc::grpcmetrics::RpcType"},
		{"D.map", "oxia_common::rpc::auth::AuthOptions", "oxia_auth::AuthOptions"},
		{"D.map", "oxia_common::rpc::sim_faults::GrpcFaults", "oxia_rpc::sim_faults::GrpcFaults"},
		{"E.map", "oxia_dataserver::db::kvstore::Kv", "oxia_db::kvstore::Kv"},
		{"E.map", "oxia_dataserver::feature::Features", "oxia_db::feature::Features"},
		{"E.map", "oxia_dataserver::wal::log::Wal", "oxia_wal::log::Wal"},
	}
	for _, c := range cases {
		useMap(t, c.m)
		if got := rewritePath(c.old, "-", "-"); got != c.want {
			t.Errorf("%s: %s -> %s, want %s", c.m, c.old, got, c.want)
		}
	}
}

// A use tree is regrouped by the new parent of each leaf.
func TestRewriteUsesSplitsATree(t *testing.T) {
	useMap(t, "D.map")
	got := rewriteRust("use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};\n", "oxia_dataserver", "oxia_dataserver")
	want := "use oxia_config::DEFAULT_NAMESPACE;\nuse oxia_error::ProtocolError;\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A string names a path in full, never relative to the crate.
func TestStringsKeepFullPaths(t *testing.T) {
	useMap(t, "E.map")
	got := rewriteRust("const LOG_TARGET: &str = \"oxia_dataserver::db\";\n", "oxia_db", "oxia_dataserver")
	if want := "const LOG_TARGET: &str = \"oxia_db\";\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
