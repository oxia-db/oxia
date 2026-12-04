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

package client

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia/common/concurrent"
	"github.com/oxia-db/oxia/oxiad/dataserver"
)

type testStruct struct {
	A string `json:"a"`
	B int    `json:"b"`
}

func TestCache_Empty(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	value, version, err := cache.Get(context.Background(), "/non-existing-key")
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)
	assert.Equal(t, oxia.Version{}, version)
	assert.Equal(t, testStruct{}, value)

	value, version, err = cache.Get(context.Background(), "/non-existing-key/child")
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)
	assert.Equal(t, oxia.Version{}, version)
	assert.Equal(t, testStruct{}, value)

	err = cache.Delete(context.Background(), "/non-existing-key")
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)

	err = cache.Delete(context.Background(), "/non-existing-key/child")
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)

	assert.NoError(t, cache.Close())
	assert.NoError(t, client.Close())
}

func TestCache_InsertionDeletion(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	k1 := newKey()
	v1 := testStruct{"hello", 1}
	_, version1, err := cache.Put(context.Background(), k1, v1, oxia.ExpectedRecordNotExists())
	assert.NoError(t, err)
	assert.EqualValues(t, 0, version1.ModificationsCount)

	v2 := testStruct{"hello", 2}
	_, version2, err := cache.Put(context.Background(), k1, v2, oxia.ExpectedRecordNotExists())
	assert.ErrorIs(t, err, oxia.ErrUnexpectedVersionId)
	assert.Equal(t, oxia.Version{}, version2)

	value, version, err := cache.Get(context.Background(), k1)
	assert.NoError(t, err)
	assert.EqualValues(t, 0, version.ModificationsCount)
	assert.Equal(t, v1, value)

	err = cache.ReadModifyUpdate(context.Background(), k1, func(existingValue oxia.Optional[testStruct]) (testStruct, error) {
		return testStruct{
			A: existingValue.MustGet().A,
			B: 3,
		}, nil
	})
	assert.NoError(t, err)

	value, version, err = cache.Get(context.Background(), k1)
	assert.NoError(t, err)
	assert.EqualValues(t, 1, version.ModificationsCount)
	assert.Equal(t, testStruct{"hello", 3}, value)

	err = cache.ReadModifyUpdate(context.Background(), k1, func(existingValue oxia.Optional[testStruct]) (testStruct, error) {
		ev, ok := existingValue.Get()
		assert.True(t, ok)
		return testStruct{
			A: ev.A,
			B: 4,
		}, nil
	})
	assert.NoError(t, err)

	value, version, err = cache.Get(context.Background(), k1)
	assert.NoError(t, err)
	assert.EqualValues(t, 2, version.ModificationsCount)
	assert.Equal(t, testStruct{"hello", 4}, value)

	assert.NoError(t, cache.Close())
	assert.NoError(t, client.Close())
}

func TestCache_PutOutSideTheCache(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	k1 := newKey()
	v1 := testStruct{"hello", 1}
	data, err := json.Marshal(v1)
	assert.NoError(t, err)
	_, version1, err := client.Put(context.Background(), k1, data, oxia.ExpectedRecordNotExists())
	assert.NoError(t, err)
	assert.EqualValues(t, 0, version1.ModificationsCount)

	value, version, err := cache.Get(context.Background(), k1)
	assert.NoError(t, err)
	assert.EqualValues(t, 0, version.ModificationsCount)
	assert.Equal(t, v1, value)
}

func TestCache_DeserializationFailure(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	k1 := newKey()
	_, _, err = client.Put(context.Background(), k1, []byte("invalid json"))
	assert.NoError(t, err)

	value, version, err := cache.Get(context.Background(), k1)
	assert.Error(t, err)
	assert.Equal(t, oxia.Version{}, version)
	assert.Equal(t, testStruct{}, value)
}

func TestCache_ConcurrentUpdate(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client1, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	client2, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache1, err := oxia.NewCache[testStruct](client1, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	cache2, err := oxia.NewCache[testStruct](client2, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	k1 := newKey()
	v1 := testStruct{"hello", 1}
	_, version1, err := cache1.Put(context.Background(), k1, v1, oxia.ExpectedRecordNotExists())
	assert.NoError(t, err)
	assert.EqualValues(t, 0, version1.ModificationsCount)

	wg := concurrent.NewWaitGroup(2)
	wg1 := concurrent.NewWaitGroup(1)
	wg2 := concurrent.NewWaitGroup(1)
	wgResult := concurrent.NewWaitGroup(2)
	var isFirstTime atomic.Bool
	isFirstTime.Store(true)

	go func() {
		err := cache1.ReadModifyUpdate(context.Background(), k1, func(existingValue oxia.Optional[testStruct]) (testStruct, error) {
			if isFirstTime.Load() {
				wg.Done()
				_ = wg1.Wait(context.Background())
			}
			ev := existingValue.MustGet()
			return testStruct{ev.A, ev.B + 1}, nil
		})
		assert.NoError(t, err)
		wgResult.Done()
	}()

	go func() {
		err := cache2.ReadModifyUpdate(context.Background(), k1, func(existingValue oxia.Optional[testStruct]) (testStruct, error) {
			if isFirstTime.Load() {
				wg.Done()
				_ = wg2.Wait(context.Background())
			}
			ev := existingValue.MustGet()
			return testStruct{ev.A, ev.B + 1}, nil
		})

		assert.NoError(t, err)
		wgResult.Done()
	}()

	// Wait for both go-routines to read the existing version
	_ = wg.Wait(context.Background())

	// Unblock both of them to and cause the conflict
	isFirstTime.Store(false)
	wg1.Done()
	wg2.Done()

	// Wait for both operations to complete
	_ = wgResult.Wait(context.Background())

	value, version, err := cache1.Get(context.Background(), k1)
	assert.NoError(t, err)
	assert.EqualValues(t, 2, version.ModificationsCount)
	assert.Equal(t, testStruct{"hello", 3}, value)

	value, version, err = cache2.Get(context.Background(), k1)
	assert.NoError(t, err)
	assert.EqualValues(t, 2, version.ModificationsCount)
	assert.Equal(t, testStruct{"hello", 3}, value)

	assert.NoError(t, cache1.Close())
	assert.NoError(t, client1.Close())

	assert.NoError(t, cache2.Close())
	assert.NoError(t, client2.Close())
}

// TestCache_GetNotFoundTwice verifies that calling Get() twice on a non-existing
// key does not panic. This is a regression test for a bug where the negative cache
// entry was stored with a double-wrapped optional type (*optional[Optional[...]]),
// causing a type assertion panic on the second Get() when the entry was served from
// the ristretto cache.
func TestCache_GetNotFoundTwice(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	key := "/non-existing-key-twice"

	// First Get: triggers load(), which stores a negative cache entry
	value, version, err := cache.Get(context.Background(), key)
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)
	assert.Equal(t, oxia.Version{}, version)
	assert.Equal(t, testStruct{}, value)

	// Wait for ristretto to commit the async Set, then verify the second Get
	// doesn't panic (regression: double-wrapped optional type caused panic)
	assert.Eventually(t, func() bool {
		var ok bool
		assert.NotPanics(t, func() {
			value, version, err = cache.Get(context.Background(), key)
			ok = assert.ErrorIs(t, oxia.ErrKeyNotFound, err) &&
				assert.Equal(t, oxia.Version{}, version) &&
				assert.Equal(t, testStruct{}, value)
		})
		return ok
	}, 5*time.Second, 50*time.Millisecond)

	assert.NoError(t, cache.Close())
	assert.NoError(t, client.Close())
}

// TestCache_GetNotFoundThenPut verifies that a key can transition from "not found"
// (negative cache entry) to a valid value without type assertion issues.
func TestCache_GetNotFoundThenPut(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	key := newKey()

	// Get non-existing key to populate negative cache entry
	_, _, err = cache.Get(context.Background(), key)
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)

	// Wait for ristretto async set, then verify still not found from cache
	assert.Eventually(t, func() bool {
		_, _, err = cache.Get(context.Background(), key)
		return err != nil
	}, 5*time.Second, 50*time.Millisecond)
	assert.ErrorIs(t, oxia.ErrKeyNotFound, err)

	// Now put a value for this key
	v := testStruct{"hello", 42}
	_, _, err = cache.Put(context.Background(), key, v)
	assert.NoError(t, err)

	// Get should now return the value (Put invalidates the cache, so load() is called)
	value, _, err := cache.Get(context.Background(), key)
	assert.NoError(t, err)
	assert.Equal(t, v, value)

	assert.NoError(t, cache.Close())
	assert.NoError(t, client.Close())
}

// TestCache_DeleteRange verifies that the notification of a range deletion made
// by another client evicts all the cached records in the range, not only the
// one at its start.
func TestCache_DeleteRange(t *testing.T) {
	standaloneServer, err := dataserver.NewStandalone(dataserver.NewTestConfig(t.TempDir()))
	assert.NoError(t, err)
	defer standaloneServer.Close()

	client, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	otherClient, err := oxia.NewSyncClient(standaloneServer.ServiceAddr())
	assert.NoError(t, err)

	ctx := context.Background()
	values := map[string]testStruct{
		"/a": {"a", 1},
		"/b": {"b", 2},
		"/c": {"c", 3},
	}
	for key, value := range values {
		data, err := json.Marshal(value)
		assert.NoError(t, err)
		_, _, err = otherClient.Put(ctx, key, data)
		assert.NoError(t, err)
	}

	// The cache only receives the notifications of the writes made after its
	// creation, so the puts above can't evict the records it caches here
	cache, err := oxia.NewCache[testStruct](client, json.Marshal, json.Unmarshal)
	assert.NoError(t, err)

	for key, value := range values {
		cachedValue, _, err := cache.Get(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, value, cachedValue)
	}

	assert.NoError(t, otherClient.DeleteRange(ctx, "/a", "/c"))

	for _, key := range []string{"/a", "/b"} {
		assert.EventuallyWithT(t, func(c *assert.CollectT) {
			value, _, err := cache.Get(ctx, key)
			assert.ErrorIs(c, err, oxia.ErrKeyNotFound, "%s: %+v", key, value)
		}, 10*time.Second, 10*time.Millisecond)
	}

	value, _, err := cache.Get(ctx, "/c")
	assert.NoError(t, err)
	assert.Equal(t, values["/c"], value)

	assert.NoError(t, cache.Close())
	assert.NoError(t, client.Close())
	assert.NoError(t, otherClient.Close())
}
