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

/// Go's TestNewDefaultClientsetFailsWithoutCluster.
#[test]
fn test_new_default_clientset_fails_without_cluster() {
    let error = ApiServer::from_pod().unwrap_err().to_string();
    assert!(error.contains("KUBERNETES_SERVICE_HOST"), "{error}");
    ApiServer::try_new("10.96.0.1", "").unwrap_err();
}

#[test]
fn test_api_server_of_a_pod() {
    let server = ApiServer::try_new("10.96.0.1", "443").unwrap();
    assert_eq!(server.address, "https://10.96.0.1:443");
    let directory = "/var/run/secrets/kubernetes.io/serviceaccount";
    assert_eq!(server.ca_file, format!("{directory}/ca.crt"));
    assert_eq!(
        server.token_file,
        PathBuf::from(format!("{directory}/token"))
    );

    let server = ApiServer::try_new("fd00::1", "443").unwrap();
    assert_eq!(server.address, "https://[fd00::1]:443");
}
