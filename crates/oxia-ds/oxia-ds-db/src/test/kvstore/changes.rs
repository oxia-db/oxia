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

use oxia_key::compare::Encoder;
use oxia_rt::spawn;
use roble::sim::SimFs;

use super::super::tests::{new_kv, put_all, simulate};
use crate::DbError;
use crate::kvstore::Kv;

/// A flush fails at each of its operations in turn. The store then flushes again, or takes no change any
/// more, if its MANIFEST failed: the next flush, the next snapshot, and the writes that need a flush panic.
/// Opened again, it goes on. Go panics as the MANIFEST fails, through the logger that it gives Pebble. Not in
/// the Go tests.
#[compio::test]
async fn test_kv_changes_panic_once_the_manifest_failed() {
    for change in ["flush", "snapshot", "write"] {
        let mut panics = 0;
        for n in 1.. {
            let has_failed = simulate(async |factory, fs| {
                let kv = new_kv(&factory, Encoder::Natural).await;
                put_all(&kv, &[b"a"]).await;
                let ops = fs.ops();
                fs.fail_at(n);
                let flushed = kv.flush().await;
                fs.stop_failing();
                let has_failed = fs.ops() - ops >= n;
                if let Err(error) = flushed {
                    assert!(error.to_string().contains("simulated failure"), "{error}");
                    let changed = spawn(async move { make(change, &kv).await.map(|()| kv) }).await;
                    let Ok(changed) = changed else {
                        panics += 1;
                        // As the server starts again
                        fs.crash();
                        let kv = new_kv(&factory, Encoder::Natural).await;
                        make(change, &kv).await.unwrap();
                        return kv.close().await.map(|()| has_failed).unwrap();
                    };
                    changed.unwrap().close().await.unwrap();
                } else {
                    kv.close().await.unwrap();
                }
                has_failed
            });
            if !has_failed.await {
                break;
            }
        }
        assert!(panics > 0, "{change}");
    }
}

async fn make(change: &str, kv: &Kv<SimFs>) -> Result<(), DbError> {
    match change {
        "flush" => kv.flush().await,
        "snapshot" => kv.snapshot().await?.close().await,
        _ => {
            // More than the memtables hold
            let value = vec![0; 1 << 20];
            for key in 0..6u8 {
                let mut batch = kv.write_batch();
                batch.put(&[key], &value)?;
                batch.commit().await?;
            }
            Ok(())
        }
    }
}
