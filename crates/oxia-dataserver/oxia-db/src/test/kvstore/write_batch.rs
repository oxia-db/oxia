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
use roble::sim::SimFs;

use super::super::*;
use super::fixtures::*;

#[test]
fn test_kv_get_within_batch() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        let mut batch = kv.write_batch();
        batch.put(b"a", b"0").unwrap();
        batch.put(b"b", b"1").unwrap();
        batch.put(b"c", b"2").unwrap();
        assert_eq!(batch.get(b"a").await.unwrap(), Some(b"0".to_vec()));
        assert_eq!(batch.get(b"non-existent").await.unwrap(), None);
        batch.commit().await.unwrap();

        let mut batch = kv.write_batch();
        assert_eq!(batch.get(b"a").await.unwrap(), Some(b"0".to_vec()));
        batch.put(b"a", b"00").unwrap();
        assert_eq!(batch.get(b"a").await.unwrap(), Some(b"00".to_vec()));
        batch.delete(b"a").unwrap();
        assert_eq!(batch.get(b"a").await.unwrap(), None);
        drop(batch);
        kv.close().await.unwrap();
    });
}

/// A batch's get fails, or finds what it finds when nothing fails, when one of
/// the operations of the filesystem fails as it reads the store.
#[test]
fn test_kv_batch_get_read_failure() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            let mut batch = kv.write_batch();
            Ok((batch.get(b"c").await?, batch.get(b"d").await?))
        })
        .await;
    });
}
