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

use crate::DocumentKind;
use crate::metadata::tests::fixtures::{config, standby, status, store_with};

/// Those that read while there is no snapshot wait for one load, and a load that fails is reported to each
/// without being kept.
#[compio::test]
async fn test_metadata_reads_return_status_load_error() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = standby(&store);
    faults.fail_loads(DocumentKind::Status);
    let error = metadata.status().await.unwrap_err();
    assert_eq!(error.to_string(), "load failure");

    faults.load.take();
    faults.status_loads.set(0);
    let (first, second) = tokio::join!(metadata.status(), metadata.status());
    assert_eq!(*first.unwrap(), status());
    assert_eq!(*second.unwrap(), status());
    assert_eq!(faults.status_loads.get(), 1);
    metadata.close().await;
}
