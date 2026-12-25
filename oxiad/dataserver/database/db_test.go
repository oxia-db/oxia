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

package database

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	stdtime "time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "google.golang.org/protobuf/proto"

	"github.com/oxia-db/oxia/oxiad/common/crc"
	"github.com/oxia-db/oxia/oxiad/common/errs"
	"github.com/oxia-db/oxia/oxiad/common/feature"

	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"

	"github.com/oxia-db/oxia/oxiad/dataserver/wal"

	"github.com/oxia-db/oxia/common/compare"
	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/time"

	"github.com/oxia-db/oxia/common/proto"
)

func TestDBSimple(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	req := &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{ // Should succeed: no version check
				Key:               "a",
				Value:             []byte("0"),
				ExpectedVersionId: nil,
			},
			{ // Should succeed: asserting that the key does not exist
				Key:               "b",
				Value:             []byte("1"),
				ExpectedVersionId: pb.Int64(-1),
			},
			{ // Should fail: the version would mean that the key exists
				Key:               "c",
				Value:             []byte("2"),
				ExpectedVersionId: pb.Int64(0),
			},
			{ // Should fail: the version would mean that the key exists
				Key:               "d",
				Value:             []byte("3"),
				ExpectedVersionId: pb.Int64(0),
			},
			{ // Should succeed: asserting that the key does not exist
				Key:               "c",
				Value:             []byte("1"),
				ExpectedVersionId: pb.Int64(-1),
			},
		},
		Deletes: []*proto.DeleteRequest{
			{ // Should fail, non-existing key
				Key:               "non-existing",
				ExpectedVersionId: pb.Int64(-1),
			},
			{ // Should fail, version mismatch
				Key:               "c",
				ExpectedVersionId: pb.Int64(1),
			},
			{ // Should succeed, the key was inserted in the batch
				Key:               "c",
				ExpectedVersionId: pb.Int64(2),
			},
			{ // Should fail: the key was already just deleted
				Key:               "c",
				ExpectedVersionId: nil,
			},
		},
	}

	res, err := db.ProcessWrite(req, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 5, len(res.Puts))
	r0 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r0.Status)
	assert.EqualValues(t, 0, r0.Version.VersionId)
	assert.EqualValues(t, 0, r0.Version.ModificationsCount)

	r1 := res.Puts[1]
	assert.Equal(t, proto.Status_OK, r1.Status)
	assert.EqualValues(t, 1, r1.Version.VersionId)
	assert.EqualValues(t, 0, r1.Version.ModificationsCount)

	r2 := res.Puts[2]
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, r2.Status)
	assert.Nil(t, r2.Version)

	r3 := res.Puts[3]
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, r3.Status)
	assert.Nil(t, r3.Version)

	r4 := res.Puts[4]
	assert.Equal(t, proto.Status_OK, r4.Status)
	assert.EqualValues(t, 2, r4.Version.VersionId)
	assert.EqualValues(t, 0, r4.Version.ModificationsCount)

	assert.Equal(t, 4, len(res.Deletes))
	r5 := res.Deletes[0]
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, r5.Status)

	r6 := res.Deletes[1]
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, r6.Status)

	r7 := res.Deletes[2]
	assert.Equal(t, proto.Status_OK, r7.Status)

	r8 := res.Deletes[3]
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, r8.Status)

	// TODO: Add the request call and the verification
	// Second batch
	// req = &proto.WriteRequest{
	//	Puts: []*proto.PutRequest{
	//		{ // Should succeed: no version check
	//			Key:             "a",
	//			Value:         []byte("00"),
	//			ExpectedVersion: nil,
	//		},
	//		{ // Should succeed: The version currently in the store is 0, the update just above will change
	//			// the version, though we do the verification before the batch is applied
	//			Key:             "a",
	//			Value:         []byte("111"),
	//			ExpectedVersion: pb.Int64(0),
	//		},
	//		{ // Should fail: the key already exists
	//			Key:             "b",
	//			Value:         []byte("2"),
	//			ExpectedVersion: pb.Int64(-1),
	//		},
	//		{ // Should succeed: the version is correct
	//			Key:             "b",
	//			Value:         []byte("2"),
	//			ExpectedVersion: pb.Int64(0),
	//		},
	//	},
	//	Deletes: []*proto.DeleteRequest{
	//		{ // Should fail: the key was not inserted before the batch
	//			Key:             "a",
	//			ExpectedVersion: nil,
	//		},
	//		{ // Should fail: the key was not inserted before the batch
	//			Key:             "c",
	//			ExpectedVersion: pb.Int64(-1),
	//		},
	//		{ // Should fail: the key was not inserted before the batch
	//			Key:             "c",
	//			ExpectedVersion: pb.Int64(0),
	//		},
	//	},
	// }

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

var updateGolden = flag.Bool("update", false, "write the databases of testdata from the database")

// The time of the first entry of the golden databases, in milliseconds:
// 2026-01-01T00:00:00Z.
const goldenTimestamp uint64 = 1_767_225_600_000

// The shards of the golden databases: shard 0 sorts its keys hierarchically,
// and shard 1 naturally.
var goldenShards = []struct {
	keySorting proto.KeySortingType
	encoder    compare.Encoder
}{
	{proto.KeySortingType_HIERARCHICAL, compare.EncoderHierarchical},
	{proto.KeySortingType_NATURAL, compare.EncoderNatural},
}

// TestDBGolden checks the databases that the shards write against the
// committed ones that the Rust port is tested with (crates/oxia-dataserver), so
// that their records can't drift from what the Go code writes. Every shard
// applies the same entries, with every feature enabled, and is flushed after
// the second and the third: Pebble compacts those two tables into one in the
// last level, below the table of the last flush, which shadows some of their
// records. That flush is the one of a new term, which the shard records after
// the entries, with the options that ToDbOption takes from a NewTerm with
// every feature, at the time of the clock. Pebble's files differ from one run
// to the next, e.g. by the creation time of each table in the MANIFEST, so the
// test compares the records that Pebble reads back, which testdata lists
// beside the databases. Regenerate them with:
//
//	go test ./oxiad/dataserver/database -run TestDBGolden -update
func TestDBGolden(t *testing.T) {
	options := kvstore.NewFactoryOptionsForTest(t)
	factory, err := kvstore.NewPebbleKVFactory(options)
	require.NoError(t, err)
	// At the time of the first entry, no notification is past the retention:
	// the trimming deletes none
	clock := &time.MockedClock{}
	clock.Set(int64(goldenTimestamp))
	for shard, golden := range goldenShards {
		db, err := NewDB(constant.DefaultNamespace, int64(shard), factory, golden.keySorting, stdtime.Hour, clock)
		require.NoError(t, err)
		for offset, entry := range goldenEntries() {
			timestamp := goldenTimestamp + uint64(offset)
			if entry.control != nil {
				_, err = db.ProcessControlRequest(entry.control, int64(offset), timestamp, NoOpCallback)
			} else {
				_, err = db.ProcessWrite(entry.write, int64(offset), timestamp, NoOpCallback)
			}
			require.NoError(t, err)
			if entry.flush {
				require.NoError(t, db.Flush())
			}
		}
		require.NoError(t, db.UpdateTerm(1, ToDbOption(&proto.NewTermOptions{
			EnableNotifications: true,
			KeySorting:          golden.keySorting,
			Features:            feature.SupportedFeatures(),
		})))
		require.NoError(t, db.Close())
	}
	require.NoError(t, factory.Close())

	checkGoldenDatabases(t, filepath.Join(options.DataDir, constant.DefaultNamespace))
}

func TestDBSameKeyMutations(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{ // Should succeed: no version check
				Key:               "k1",
				Value:             []byte("v0"),
				ExpectedVersionId: nil,
			},
		},
	}

	t0 := now()
	writeRes, err := db.ProcessWrite(writeReq, 0, t0, NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 1, len(writeRes.Puts))
	r0 := writeRes.Puts[0]
	assert.Equal(t, proto.Status_OK, r0.Status)
	assert.EqualValues(t, 0, r0.Version.VersionId)
	assert.Equal(t, t0, r0.Version.CreatedTimestamp)
	assert.Equal(t, t0, r0.Version.ModifiedTimestamp)

	writeReq = &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{ // Should succeed: version is correct
				Key:               "k1",
				Value:             []byte("v1"),
				ExpectedVersionId: pb.Int64(0),
			},
			{ // Should fail: version has now changed to 1
				Key:               "k1",
				Value:             []byte("v2"),
				ExpectedVersionId: pb.Int64(0),
			},
		},
		Deletes: []*proto.DeleteRequest{
			{ // Should fail: the key was not inserted before the batch
				Key:               "k1",
				ExpectedVersionId: pb.Int64(0),
			},
		},
	}

	t1 := now()
	writeRes, err = db.ProcessWrite(writeReq, 1, t1, NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 2, len(writeRes.Puts))
	r0 = writeRes.Puts[0]
	assert.Equal(t, proto.Status_OK, r0.Status)
	assert.EqualValues(t, writeRes.Puts[0].Version.VersionId, r0.Version.VersionId)
	assert.EqualValues(t, 1, r0.Version.ModificationsCount)
	assert.Equal(t, t0, r0.Version.CreatedTimestamp)
	assert.Equal(t, t1, r0.Version.ModifiedTimestamp)

	r1 := writeRes.Puts[1]
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, r1.Status)
	assert.Nil(t, r1.Version)

	r2 := writeRes.Deletes[0]
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, r2.Status)

	getRes, err := db.Get(&proto.GetRequest{
		// Should return version v1
		Key:          "k1",
		IncludeValue: true,
	})
	assert.NoError(t, err)

	assert.Equal(t, proto.Status_OK, getRes.Status)
	assert.EqualValues(t, writeRes.Puts[0].Version.VersionId, getRes.Version.VersionId)
	assert.Equal(t, "v1", string(getRes.Value))
	assert.Equal(t, t0, getRes.Version.CreatedTimestamp)
	assert.Equal(t, t1, getRes.Version.ModifiedTimestamp)

	getRes, err = db.Get(&proto.GetRequest{
		// Should return version v1, with no value
		Key:          "k1",
		IncludeValue: false,
	})
	assert.NoError(t, err)

	assert.Equal(t, proto.Status_OK, getRes.Status)
	assert.EqualValues(t, writeRes.Puts[0].Version.VersionId, getRes.Version.VersionId)
	assert.Nil(t, getRes.Value)
	assert.Equal(t, t0, getRes.Version.CreatedTimestamp)
	assert.Equal(t, t1, getRes.Version.ModifiedTimestamp)

	getRes, err = db.Get(&proto.GetRequest{
		// Should fail since the key is not there
		Key:          "non-existing",
		IncludeValue: true,
	})
	assert.NoError(t, err)

	assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status)
	assert.Nil(t, getRes.Version)
	assert.Nil(t, getRes.Value)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDBGetClientIdentity(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	res, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "k",
		Value:            []byte("v"),
		PartitionKey:     pb.String("pk"),
		ClientIdentity:   pb.String("client-1"),
		SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: "s"}},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, res.Puts[0].Status)

	withValue, err := db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, "v", string(withValue.Value))
	assert.Equal(t, "client-1", withValue.Version.GetClientIdentity())

	withoutValue, err := db.Get(&proto.GetRequest{Key: "k"})
	assert.NoError(t, err)
	assert.Nil(t, withoutValue.Value)
	assert.Equal(t, "client-1", withoutValue.Version.GetClientIdentity())

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDBList(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}, {
			Key:   "b",
			Value: []byte("b"),
		}, {
			Key:   "c",
			Value: []byte("c"),
		}, {
			Key:   "d",
			Value: []byte("d"),
		}, {
			Key:   "e",
			Value: []byte("e"),
		}},
	}

	writeRes, err := db.ProcessWrite(writeReq, wal.InvalidOffset, now(), NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 5, len(writeRes.Puts))

	listReq1 := &proto.ListRequest{
		StartInclusive: "a",
		EndExclusive:   "c",
	}
	listReq2 := &proto.ListRequest{
		StartInclusive: "a",
		EndExclusive:   "d",
	}
	listReq3 := &proto.ListRequest{
		StartInclusive: "xyz",
		EndExclusive:   "zzz",
	}

	// ["a", "c")
	keys1 := keyIteratorToSlice(db.List(listReq1))
	assert.Len(t, keys1, 2)
	assert.Equal(t, "a", keys1[0])
	assert.Equal(t, "b", keys1[1])

	// ["a", "d")
	keys2 := keyIteratorToSlice(db.List(listReq2))
	assert.Len(t, keys2, 3)
	assert.Equal(t, "a", keys2[0])
	assert.Equal(t, "b", keys2[1])
	assert.Equal(t, "c", keys2[2])

	// ["xyz", "zzz")
	keys3 := keyIteratorToSlice(db.List(listReq3))
	assert.Len(t, keys3, 0)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func keyIteratorToSlice(it kvstore.KeyIterator, err error) []string {
	assert.NoError(nil, err)
	var keys []string
	for ; it.Valid(); it.Next() {
		keys = append(keys, it.Key())
	}
	_ = it.Close()
	return keys
}

func TestDBDeleteRange(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}, {
			Key:   "b",
			Value: []byte("b"),
		}, {
			Key:   "c",
			Value: []byte("c"),
		}, {
			Key:   "d",
			Value: []byte("d"),
		}, {
			Key:   "e",
			Value: []byte("e"),
		}},
	}

	_, err = db.ProcessWrite(writeReq, wal.InvalidOffset, 0, NoOpCallback)
	assert.NoError(t, err)

	writeReq = &proto.WriteRequest{
		DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "b",
			EndExclusive:   "c",
		}, {
			StartInclusive: "b",
			EndExclusive:   "e",
		}},
	}

	writeRes, err := db.ProcessWrite(writeReq, wal.InvalidOffset, 0, NoOpCallback)
	assert.NoError(t, err)

	keys := make([]string, 0)
	listIt, err := db.List(&proto.ListRequest{
		StartInclusive: "a",
		EndExclusive:   "z",
	})

	assert.NoError(t, err)
	for ; listIt.Valid(); listIt.Next() {
		keys = append(keys, listIt.Key())
	}
	err = listIt.Close()
	assert.NoError(t, err)

	assert.Equal(t, 2, len(writeRes.DeleteRanges))
	assert.Equal(t, proto.Status_OK, writeRes.DeleteRanges[0].Status)
	assert.Equal(t, proto.Status_OK, writeRes.DeleteRanges[1].Status)

	// ["a", "z")
	assert.Equal(t, 2, len(keys))
	assert.Equal(t, "a", keys[0])
	assert.Equal(t, "e", keys[1])

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

// A delete range that fails to apply must close its iterator: a leaked one
// keeps the sstables it read referenced, and closing the DB then panics.
func TestDBDeleteRangeErrorClosesIterator(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)

	// UpdateTerm flushes, so the delete range scan reads from an sstable
	require.NoError(t, db.UpdateTerm(1, TermOptions{NotificationsEnabled: true}))

	_, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}, {
			Key:   "b",
			Value: []byte("b"),
		}},
	}, 0, 0, NoOpCallback)
	require.NoError(t, err)

	// Without an end, the range reaches the internal keys, and the notifications
	// value is not a storage entry
	_, err = db.ProcessWrite(&proto.WriteRequest{
		DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "a",
		}},
	}, 1, 0, NoOpCallback)
	assert.ErrorContains(t, err, "failed to Deserialize storage entry")

	assert.NotPanics(t, func() {
		assert.NoError(t, db.Close())
	})
	assert.NoError(t, factory.Close())
}

// A delete range whose start sorts after its end deletes nothing. Its scan used
// to trip a Pebble invariant, which exits the process in the race and
// invariants builds.
func TestDBDeleteRangeInvertedRange(t *testing.T) {
	for _, test := range []struct {
		name       string
		keySorting proto.KeySortingType
		start, end string
	}{
		{"natural", proto.KeySortingType_NATURAL, "c", "a"},
		{"hierarchical", proto.KeySortingType_HIERARCHICAL, "c", "a"},
		// The empty key sorts first with the hierarchical encoder
		{"hierarchical empty end", proto.KeySortingType_HIERARCHICAL, "b", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			db, err := NewDB(constant.DefaultNamespace, 1, factory, test.keySorting, 0, time.SystemClock)
			require.NoError(t, err)

			_, err = db.ProcessWrite(&proto.WriteRequest{
				Puts: []*proto.PutRequest{{Key: "a"}, {Key: "b"}, {Key: "c"}},
			}, 0, 0, NoOpCallback)
			require.NoError(t, err)

			res, err := db.ProcessWrite(&proto.WriteRequest{
				DeleteRanges: []*proto.DeleteRangeRequest{{
					StartInclusive: test.start,
					EndExclusive:   test.end,
				}},
			}, 1, 0, NoOpCallback)
			require.NoError(t, err)
			assert.Equal(t, proto.Status_OK, res.DeleteRanges[0].Status)
			assert.Equal(t, []string{"a", "b", "c"}, keyIteratorToSlice(db.List(&proto.ListRequest{})))

			assert.NoError(t, db.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

// A write request that can't be applied is rejected: it has no effect, and
// only its offset is recorded, so that its log entry counts as applied. The
// database must stay the same as on a replica that dropped the request without
// recording it, like a leader that answered the client with the error.
func TestDB_RejectedWrite(t *testing.T) {
	setup := &proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:   "a",
		Value: []byte("a"),
	}, {
		Key:              "s",
		Value:            []byte("s"),
		PartitionKey:     pb.String("s"),
		SequenceKeyDelta: []uint64{1, 1},
	}, {
		Key:   "t-",
		Value: []byte("t"),
	}}}
	next := &proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:   "b",
		Value: []byte("b"),
	}}}

	for _, test := range []struct {
		name     string
		rejected *proto.WriteRequest
		cause    error
	}{{
		name: "missing-sequence-deltas",
		rejected: &proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:              "s",
			Value:            []byte("s"),
			PartitionKey:     pb.String("s"),
			SequenceKeyDelta: []uint64{1},
		}}},
		cause: errs.ErrDBInvalidSequentialKey,
	}, {
		// The last key of the prefix is "t-"
		name: "invalid-sequence-key",
		rejected: &proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:              "t",
			Value:            []byte("t"),
			PartitionKey:     pb.String("t"),
			SequenceKeyDelta: []uint64{1},
		}}},
		cause: errs.ErrDBInvalidSequentialKey,
	}, {
		// Without an end, the range reaches the notification records
		name: "delete-range-without-end",
		rejected: &proto.WriteRequest{DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "a",
		}}},
		cause: errs.ErrDBInvalidSystemRecord,
	}} {
		t.Run(test.name, func(t *testing.T) {
			newDB := func() DB {
				factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, factory.Close()) })
				db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, db.Close()) })
				db.EnableFeature(proto.Feature_FEATURE_DB_CHECKSUM)
				return db
			}
			rejecting, dropping := newDB(), newDB()

			for _, db := range []DB{rejecting, dropping} {
				_, err := db.ProcessWrite(pb.Clone(setup).(*proto.WriteRequest), 0, 100, NoOpCallback)
				require.NoError(t, err)
			}
			checksum := rejecting.ReadChecksum()

			_, err := rejecting.ProcessWrite(test.rejected, 1, 101, NoOpCallback)
			assert.ErrorIs(t, err, errs.ErrDBWriteRejected)
			assert.ErrorIs(t, err, test.cause)
			commitOffset, err := rejecting.ReadCommitOffset()
			require.NoError(t, err)
			assert.EqualValues(t, 1, commitOffset)
			assert.Equal(t, checksum, rejecting.ReadChecksum())

			for _, db := range []DB{rejecting, dropping} {
				_, err := db.ProcessWrite(pb.Clone(next).(*proto.WriteRequest), 2, 102, NoOpCallback)
				require.NoError(t, err)
			}
			assert.Equal(t, dropping.ReadChecksum(), rejecting.ReadChecksum())
			assert.Equal(t, dumpKV(t, dropping), dumpKV(t, rejecting))
		})
	}
}

// A failure that is not caused by the request leaves the request to be
// retried, with nothing recorded: a storage error, or a value that fails to
// deserialize without being a notification record, i.e. a damaged one.
func TestDB_FailedWriteIsNotRejected(t *testing.T) {
	for _, test := range []struct {
		name     string
		request  *proto.WriteRequest
		callback UpdateOperationCallback
		cause    string
	}{{
		name: "storage-failure",
		request: &proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:   "b",
			Value: []byte("b"),
		}}},
		callback: &failingCallback{err: errors.New("storage failure")},
		cause:    "storage failure",
	}, {
		name: "put-over-damaged-value",
		request: &proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:   "x",
			Value: []byte("x"),
		}}},
		callback: NoOpCallback,
		cause:    "failed to Deserialize storage entry",
	}, {
		name: "delete-range-over-damaged-value",
		request: &proto.WriteRequest{DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "a",
			EndExclusive:   "z",
		}}},
		callback: NoOpCallback,
		cause:    "failed to Deserialize storage entry",
	}} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			require.NoError(t, err)

			_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
				Key:   "a",
				Value: []byte("a"),
			}}}, 0, 0, NoOpCallback)
			require.NoError(t, err)

			// A value that is not a storage entry, at a regular key
			batch := db.RawKV().NewWriteBatch()
			require.NoError(t, batch.Put("x", []byte{0x08, 0x01}))
			require.NoError(t, batch.Commit())
			require.NoError(t, batch.Close())

			_, err = db.ProcessWrite(test.request, 1, 0, test.callback)
			assert.ErrorContains(t, err, test.cause)
			assert.NotErrorIs(t, err, errs.ErrDBWriteRejected)

			commitOffset, err := db.ReadCommitOffset()
			require.NoError(t, err)
			assert.EqualValues(t, 0, commitOffset)

			assert.NoError(t, db.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

type failingCallback struct {
	noopCallback
	err error
}

func (c *failingCallback) OnPut(kvstore.WriteBatch, *Notifications, *proto.PutRequest, *proto.StorageEntry, feature.Checker) (proto.Status, error) {
	return proto.Status_OK, c.err
}

// dumpKV returns every key of the database, internal ones included, with its
// raw value.
func dumpKV(t *testing.T, db DB) map[string]string {
	t.Helper()
	it, err := db.RawKV().RangeScan("", "", kvstore.ShowInternalKeys)
	require.NoError(t, err)
	defer func() { assert.NoError(t, it.Close()) }()

	kvs := map[string]string{}
	for ; it.Valid(); it.Next() {
		value, err := it.Value()
		require.NoError(t, err)
		kvs[it.Key()] = string(value)
	}
	return kvs
}

func TestDB_ReadCommitOffset(t *testing.T) {
	offset := int64(13)

	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	commitOffset, err := db.ReadCommitOffset()
	assert.NoError(t, err)
	assert.Equal(t, wal.InvalidOffset, commitOffset)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}},
	}
	_, err = db.ProcessWrite(writeReq, offset, 0, NoOpCallback)
	assert.NoError(t, err)

	commitOffset, err = db.ReadCommitOffset()
	assert.NoError(t, err)
	assert.Equal(t, offset, commitOffset)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_EnabledFeaturePersistence(t *testing.T) {
	const commitOffset = int64(7)

	for _, enabledFeature := range []proto.Feature{
		proto.Feature_FEATURE_DB_CHECKSUM,
		proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION,
		proto.Feature_FEATURE_ORDERED_WRITES,
		proto.Feature_FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
		proto.Feature_FEATURE_SEQUENCE_LAST_KEY_SEPARATOR,
		proto.Feature_FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
		proto.Feature_FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS,
		proto.Feature_FEATURE_SEQUENCE_KEY_VALIDATION,
		proto.Feature_FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
	} {
		t.Run(enabledFeature.String(), func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			assert.NoError(t, err)
			db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			assert.NoError(t, err)

			assert.False(t, db.IsFeatureEnabled(enabledFeature))

			_, err = db.ProcessControlRequest(&proto.ControlRequest{
				Value: &proto.ControlRequest_FeatureEnable{
					FeatureEnable: &proto.FeatureEnableRequest{
						Features: []proto.Feature{enabledFeature},
					},
				},
			}, commitOffset, 0, NoOpCallback)
			assert.NoError(t, err)
			assert.True(t, db.IsFeatureEnabled(enabledFeature))
			assert.NoError(t, db.Close())

			db, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			assert.NoError(t, err)
			assert.True(t, db.IsFeatureEnabled(enabledFeature))

			restoredCommitOffset, err := db.ReadCommitOffset()
			assert.NoError(t, err)
			assert.Equal(t, commitOffset, restoredCommitOffset)

			assert.NoError(t, db.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

func TestDB_OrderedWrites(t *testing.T) {
	// The client issued: put(k, v1), delete(k), put(k, v2) expecting k to
	// not exist, put(r/1), delete-range(r/), put(r/2)
	newRequest := func(withOpIndex bool) *proto.WriteRequest {
		opIndex := func(i uint32) uint32 {
			if withOpIndex {
				return i
			}
			return 0
		}
		return &proto.WriteRequest{
			Puts: []*proto.PutRequest{
				{Key: "k", Value: []byte("v1"), OpIndex: opIndex(0)},
				{Key: "k", Value: []byte("v2"), ExpectedVersionId: pb.Int64(-1), OpIndex: opIndex(2)},
				{Key: "r/1", Value: []byte("r1"), OpIndex: opIndex(3)},
				{Key: "r/2", Value: []byte("r2"), OpIndex: opIndex(5)},
			},
			Deletes: []*proto.DeleteRequest{
				{Key: "k", OpIndex: opIndex(1)},
			},
			DeleteRanges: []*proto.DeleteRangeRequest{
				{StartInclusive: "r/", EndExclusive: "r/~", OpIndex: opIndex(4)},
			},
		}
	}

	legacyPutStatuses := []proto.Status{proto.Status_OK, proto.Status_UNEXPECTED_VERSION_ID, proto.Status_OK, proto.Status_OK}
	for _, test := range []struct {
		name              string
		enabled           bool
		withOpIndex       bool
		expectPutStatuses []proto.Status
		expectValues      map[string]string // Keys not listed must not exist
	}{
		{"feature disabled", false, true, legacyPutStatuses, map[string]string{}},
		{"no op index", true, false, legacyPutStatuses, map[string]string{}},
		{"ordered", true, true,
			[]proto.Status{proto.Status_OK, proto.Status_OK, proto.Status_OK, proto.Status_OK},
			map[string]string{"k": "v2", "r/2": "r2"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			assert.NoError(t, err)
			db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			assert.NoError(t, err)
			if test.enabled {
				db.EnableFeature(proto.Feature_FEATURE_ORDERED_WRITES)
			}

			res, err := db.ProcessWrite(newRequest(test.withOpIndex), 0, 0, NoOpCallback)
			assert.NoError(t, err)

			// The responses stay grouped by type, in the order of the requests
			assert.Len(t, res.Puts, len(test.expectPutStatuses))
			for i, status := range test.expectPutStatuses {
				assert.Equal(t, status, res.Puts[i].Status, "put %d", i)
			}
			assert.Len(t, res.Deletes, 1)
			assert.Equal(t, proto.Status_OK, res.Deletes[0].Status)
			assert.Len(t, res.DeleteRanges, 1)
			assert.Equal(t, proto.Status_OK, res.DeleteRanges[0].Status)

			for _, key := range []string{"k", "r/1", "r/2"} {
				getRes, err := db.Get(&proto.GetRequest{Key: key, IncludeValue: true})
				assert.NoError(t, err)
				if value, ok := test.expectValues[key]; ok {
					assert.Equal(t, proto.Status_OK, getRes.Status, key)
					assert.Equal(t, value, string(getRes.Value), key)
				} else {
					assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status, key)
				}
			}

			assert.NoError(t, db.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

func TestDB_SecondaryIndexNameValidation(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	legacyPut := &proto.PutRequest{
		Key:   "legacy",
		Value: []byte("legacy"),
		SecondaryIndexes: []*proto.SecondaryIndex{{
			IndexName:    "tenant/users",
			SecondaryKey: "email",
		}},
	}
	response, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{legacyPut}}, 0, 0, FailureCallback{})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, response.GetPuts()[0].GetStatus())

	_, err = db.ProcessControlRequest(&proto.ControlRequest{
		Value: &proto.ControlRequest_FeatureEnable{
			FeatureEnable: &proto.FeatureEnableRequest{
				Features: []proto.Feature{proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION},
			},
		},
	}, 1, 0, NoOpCallback)
	assert.NoError(t, err)

	callbackPut := &proto.PutRequest{
		Key:   FailureCallbackKey,
		Value: []byte("invalid"),
		SecondaryIndexes: []*proto.SecondaryIndex{{
			IndexName:    "tenant/users",
			SecondaryKey: "email",
		}},
	}
	sequencePut := &proto.PutRequest{
		Key:              "sequence",
		Value:            []byte("invalid"),
		PartitionKey:     pb.String("sequence"),
		SequenceKeyDelta: []uint64{1},
		SecondaryIndexes: []*proto.SecondaryIndex{
			{IndexName: "valid", SecondaryKey: "key"},
			{IndexName: "invalid/name", SecondaryKey: "key"},
		},
	}
	validPut := &proto.PutRequest{
		Key:   "valid",
		Value: []byte("valid"),
		SecondaryIndexes: []*proto.SecondaryIndex{{
			IndexName:    "tenant",
			SecondaryKey: "users/email",
		}},
	}
	response, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{callbackPut, sequencePut, validPut},
	}, 2, 0, FailureCallback{})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_INVALID_ARGUMENT, response.GetPuts()[0].GetStatus())
	assert.Equal(t, proto.Status_INVALID_ARGUMENT, response.GetPuts()[1].GetStatus())
	assert.Equal(t, proto.Status_OK, response.GetPuts()[2].GetStatus())
	assert.Equal(t, "sequence", sequencePut.GetKey())
	assert.EqualValues(t, 1, response.GetPuts()[2].GetVersion().GetVersionId())

	for _, key := range []string{FailureCallbackKey, "sequence"} {
		getResponse, getErr := db.Get(&proto.GetRequest{Key: key})
		assert.NoError(t, getErr)
		assert.Equal(t, proto.Status_KEY_NOT_FOUND, getResponse.GetStatus())
	}
	for _, key := range []string{"legacy", "valid"} {
		getResponse, getErr := db.Get(&proto.GetRequest{Key: key})
		assert.NoError(t, getErr)
		assert.Equal(t, proto.Status_OK, getResponse.GetStatus())
	}

	commitOffset, err := db.ReadCommitOffset()
	assert.NoError(t, err)
	assert.EqualValues(t, 2, commitOffset)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_RecoverFeatureFlagsRejectsMalformedKeys(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	batch := testDB.(*db).kv.NewWriteBatch()
	err = testDB.(*db).addASCIILong(featureFlagKeyPrefix+"/1/extra", 1, batch, 0)
	assert.NoError(t, err)
	assert.NoError(t, batch.Commit())
	assert.NoError(t, batch.Close())
	assert.NoError(t, testDB.Close())

	testDB, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.Nil(t, testDB)
	assert.ErrorContains(t, err, "invalid feature flag key")

	assert.NoError(t, factory.Close())
}

func TestDB_RecoverFeatureFlagsRejectsUnsupportedFeature(t *testing.T) {
	const unknownFeature = proto.Feature(999)

	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	// Plant a flag for a feature id this binary does not implement, as an
	// upgraded leader would have written before this binary was rolled back.
	batch := testDB.(*db).kv.NewWriteBatch()
	err = testDB.(*db).addASCIILong(featureFlagKey(unknownFeature), int64(unknownFeature), batch, 0)
	assert.NoError(t, err)
	assert.NoError(t, batch.Commit())
	assert.NoError(t, batch.Close())
	assert.NoError(t, testDB.Close())

	testDB, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.Nil(t, testDB)
	assert.ErrorIs(t, err, constant.ErrUnsupportedFeatures)

	// A store leaked by the failed open would still hold the Pebble lock and
	// fail the re-open.
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	assert.NoError(t, kv.Close())

	assert.NoError(t, factory.Close())
}

func TestDB_ProcessControlRequestRejectsUnsupportedFeature(t *testing.T) {
	const unknownFeature = proto.Feature(999)

	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	_, err = testDB.ProcessControlRequest(&proto.ControlRequest{
		Value: &proto.ControlRequest_FeatureEnable{
			FeatureEnable: &proto.FeatureEnableRequest{
				Features: []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, unknownFeature},
			},
		},
	}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, constant.ErrUnsupportedFeatures)
	assert.False(t, testDB.IsFeatureEnabled(unknownFeature))
	assert.False(t, testDB.IsFeatureEnabled(proto.Feature_FEATURE_DB_CHECKSUM))
	assert.Empty(t, testDB.EnabledFeatures())

	// The rejected flags must not have been persisted either.
	assert.NoError(t, testDB.Close())
	testDB, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	assert.Empty(t, testDB.EnabledFeatures())

	assert.NoError(t, testDB.Close())
	assert.NoError(t, factory.Close())
}

func TestDb_UpdateTermPinnedFeatures(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	options := ToDbOption(&proto.NewTermOptions{
		EnableNotifications: true,
		Features:            []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM},
	})
	assert.NoError(t, testDB.UpdateTerm(4, options))
	assert.NoError(t, testDB.Close())

	// Reopen and verify the pinned feature set survives restarts.
	testDB, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	term, restored, err := testDB.ReadTerm()
	assert.NoError(t, err)
	assert.EqualValues(t, 4, term)
	assert.Equal(t, []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}, restored.Features)

	assert.NoError(t, testDB.Close())
	assert.NoError(t, factory.Close())
}

func TestDb_UpdateTerm(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	term, options, err := db.ReadTerm()
	assert.NoError(t, err)
	assert.Equal(t, wal.InvalidOffset, term)
	assert.Equal(t, TermOptions{}, options)

	err = db.UpdateTerm(1, TermOptions{NotificationsEnabled: true})
	assert.NoError(t, err)

	term, options, err = db.ReadTerm()
	assert.NoError(t, err)
	assert.EqualValues(t, 1, term)
	assert.Equal(t, TermOptions{NotificationsEnabled: true}, options)

	assert.NoError(t, db.Close())

	// Reopen and verify the term is maintained
	db, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	term, _, err = db.ReadTerm()
	assert.NoError(t, err)
	assert.EqualValues(t, 1, term)

	assert.NoError(t, factory.Close())
}

func TestDb_SetSplitFilter(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	assert.Nil(t, db.SplitFilter())

	filter := &SplitFilter{MinHash: 100, MaxHash: 200, ParentTerm: 3}
	assert.NoError(t, db.SetSplitFilter(filter))
	assert.Equal(t, filter, db.SplitFilter())
	assert.NoError(t, db.Close())

	// Reopen and verify the filter is maintained
	db, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	assert.Equal(t, filter, db.SplitFilter())

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_Delete(t *testing.T) {
	offset := int64(13)

	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}},
	}
	_, err = db.ProcessWrite(writeReq, offset, 0, NoOpCallback)
	assert.NoError(t, err)

	assert.NoError(t, db.Delete())

	// Reopen and verify the db is empty
	db, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	getRes, err := db.Get(&proto.GetRequest{
		Key:          "a",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status)

	assert.NoError(t, factory.Close())
}

func TestDB_FloorCeiling(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_HIERARCHICAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("0"),
			// }, { // Intentionally skipped
			//	Key:   "b",
			//	Value: []byte("1"),
		}, {
			Key:   "c",
			Value: []byte("2"),
		}, {
			Key:   "d",
			Value: []byte("3"),
		}, {
			Key:   "e",
			Value: []byte("4"),
		}},
	}
	_, err = db.ProcessWrite(writeReq, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	// ---------------------------------------------------------------

	getRes, err := db.Get(&proto.GetRequest{Key: "a", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "0", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "a", IncludeValue: true, ComparisonType: proto.KeyComparisonType_EQUAL})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "0", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "a", ComparisonType: proto.KeyComparisonType_FLOOR})
	assert.NoError(t, err)
	assert.Equal(t, "a", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "a", ComparisonType: proto.KeyComparisonType_CEILING})
	assert.NoError(t, err)
	assert.Equal(t, "a", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "a", ComparisonType: proto.KeyComparisonType_LOWER})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status)

	getRes, err = db.Get(&proto.GetRequest{Key: "a", ComparisonType: proto.KeyComparisonType_HIGHER})
	assert.NoError(t, err)
	assert.Equal(t, "c", getRes.GetKey())

	// ---------------------------------------------------------------

	getRes, err = db.Get(&proto.GetRequest{Key: "b"})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status)

	getRes, err = db.Get(&proto.GetRequest{Key: "b", ComparisonType: proto.KeyComparisonType_EQUAL})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status)

	getRes, err = db.Get(&proto.GetRequest{Key: "b", ComparisonType: proto.KeyComparisonType_FLOOR})
	assert.NoError(t, err)
	assert.Equal(t, "a", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "b", ComparisonType: proto.KeyComparisonType_CEILING})
	assert.NoError(t, err)
	assert.Equal(t, "c", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "b", ComparisonType: proto.KeyComparisonType_LOWER})
	assert.NoError(t, err)
	assert.Equal(t, "a", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "b", ComparisonType: proto.KeyComparisonType_HIGHER})
	assert.NoError(t, err)
	assert.Equal(t, "c", getRes.GetKey())

	// ---------------------------------------------------------------

	getRes, err = db.Get(&proto.GetRequest{Key: "c", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "2", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "c", IncludeValue: true, ComparisonType: proto.KeyComparisonType_EQUAL})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "2", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "c", ComparisonType: proto.KeyComparisonType_FLOOR})
	assert.NoError(t, err)
	assert.Equal(t, "c", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "c", ComparisonType: proto.KeyComparisonType_CEILING})
	assert.NoError(t, err)
	assert.Equal(t, "c", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "c", ComparisonType: proto.KeyComparisonType_LOWER})
	assert.NoError(t, err)
	assert.Equal(t, "a", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "c", ComparisonType: proto.KeyComparisonType_HIGHER})
	assert.NoError(t, err)
	assert.Equal(t, "d", getRes.GetKey())

	// ---------------------------------------------------------------

	getRes, err = db.Get(&proto.GetRequest{Key: "d", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "3", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "d", IncludeValue: true, ComparisonType: proto.KeyComparisonType_EQUAL})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "3", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "d", ComparisonType: proto.KeyComparisonType_FLOOR})
	assert.NoError(t, err)
	assert.Equal(t, "d", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "d", ComparisonType: proto.KeyComparisonType_CEILING})
	assert.NoError(t, err)
	assert.Equal(t, "d", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "d", ComparisonType: proto.KeyComparisonType_LOWER})
	assert.NoError(t, err)
	assert.Equal(t, "c", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "d", ComparisonType: proto.KeyComparisonType_HIGHER})
	assert.NoError(t, err)
	assert.Equal(t, "e", getRes.GetKey())

	// ---------------------------------------------------------------

	getRes, err = db.Get(&proto.GetRequest{Key: "e", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "4", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "e", IncludeValue: true, ComparisonType: proto.KeyComparisonType_EQUAL})
	assert.NoError(t, err)
	assert.Equal(t, "", getRes.GetKey())
	assert.Equal(t, "4", string(getRes.GetValue()))

	getRes, err = db.Get(&proto.GetRequest{Key: "e", ComparisonType: proto.KeyComparisonType_FLOOR})
	assert.NoError(t, err)
	assert.Equal(t, "e", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "e", ComparisonType: proto.KeyComparisonType_CEILING})
	assert.NoError(t, err)
	assert.Equal(t, "e", getRes.GetKey())

	getRes, err = db.Get(&proto.GetRequest{Key: "e", ComparisonType: proto.KeyComparisonType_LOWER})
	assert.NoError(t, err)
	assert.Equal(t, "d", getRes.GetKey())

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDBGetUnsupportedComparisonType(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_HIERARCHICAL, 0, time.SystemClock)
	assert.NoError(t, err)

	_, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{{Key: "a", Value: []byte("0")}},
	}, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	getRes, err := db.Get(&proto.GetRequest{Key: "a", ComparisonType: proto.KeyComparisonType(99)})
	assert.Error(t, err)
	assert.Nil(t, getRes)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_SequentialKeys(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		SequenceKeyDelta: []uint64{3},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{0},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	resp, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:               "a",
		Value:             []byte("0"),
		PartitionKey:      pb.String("x"),
		ExpectedVersionId: pb.Int64(1),
		SequenceKeyDelta:  []uint64{5},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, resp.GetPuts()[0].Status)

	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{5},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, resp.GetPuts()[0].Status)
	assert.Equal(t, fmt.Sprintf("a-%020d", 5), resp.GetPuts()[0].GetKey())

	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{3},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, resp.GetPuts()[0].Status)
	assert.Equal(t, fmt.Sprintf("a-%020d", 8), resp.GetPuts()[0].GetKey())

	// Add an extra sequence
	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{6, 9},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, resp.GetPuts()[0].Status)
	assert.Equal(t, fmt.Sprintf("a-%020d-%020d", 14, 9), resp.GetPuts()[0].GetKey())

	// We cannot pass less sequence keys than what already present
	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{2},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	// Put bad existing suffix
	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:          "b+xxxx",
		Value:        []byte("0"),
		PartitionKey: pb.String("x"),
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "b",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{2},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, resp.GetPuts()[0].Status)
	assert.Equal(t, fmt.Sprintf("b-%020d", 2), resp.GetPuts()[0].GetKey())

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:          "c+.....",
		Value:        []byte("0"),
		PartitionKey: pb.String("x"),
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "c",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{2},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, resp.GetPuts()[0].Status)
	assert.Equal(t, fmt.Sprintf("c-%020d", 2), resp.GetPuts()[0].GetKey())

	// With 3 sequences
	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{6, 9, 15},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, resp.GetPuts()[0].Status)
	assert.Equal(t, fmt.Sprintf("a-%020d-%020d-%020d", 20, 18, 15), resp.GetPuts()[0].GetKey())
}

// A sequential key is the last key of the sequence plus the delta. When
// reading the last key fails, the put must fail: taking the sequence for empty
// would restart it and overwrite its first keys.
func TestDB_SequentialKeysReadFailure(t *testing.T) {
	options := kvstore.NewFactoryOptionsForTest(t)
	factory, err := kvstore.NewPebbleKVFactory(options)
	require.NoError(t, err)
	defer factory.Close()
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)
	defer db.Close()

	// The keys of the sequence go into an sstable of their own, which the
	// notifications trimmer doesn't read
	for _, key := range []string{fmt.Sprintf("a-%020d", 1), fmt.Sprintf("a-%020d", 2)} {
		putStorageEntry(t, db.RawKV(), key, pb.String("x"))
	}
	require.NoError(t, db.RawKV().Flush())

	// Make the sstable unreadable, so that reading it fails with an I/O error.
	// Pebble doesn't open a table it just flushed: the put below is the first
	// to open it.
	ssts, err := filepath.Glob(filepath.Join(options.DataDir, constant.DefaultNamespace, "shard-1", "*.sst"))
	require.NoError(t, err)
	require.Len(t, ssts, 1)
	require.NoError(t, os.Chmod(ssts[0], 0))
	t.Cleanup(func() { _ = os.Chmod(ssts[0], 0600) })
	if f, err := os.Open(ssts[0]); err == nil {
		assert.NoError(t, f.Close())
		t.Skip("the sstable is still readable, as when running as root")
	}

	resp, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("3"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{1},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, os.ErrPermission, "response: %v", resp)
}

func TestDB_SequentialKeysOverflow(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	// A delta that lands exactly on the max sequence value overflows too: the
	// last key of a sequence is looked up below "<prefix>-<max>", so the next
	// put would restart the sequence below it.
	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{maxSequence},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	// Seed a small sequence, then a huge delta that would wrap uint64 back onto
	// an earlier key must be rejected instead of silently overwriting it.
	resp, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "b",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{5},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("b-%020d", 5), resp.GetPuts()[0].GetKey())

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "b",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{maxSequence},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "b",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{maxSequence - 5},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	// The rejected puts left the tail untouched: a normal delta keeps advancing
	// from 5, so no earlier entry was clobbered.
	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "b",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{3},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("b-%020d", 8), resp.GetPuts()[0].GetKey())

	// Overflow at a non-leading sequence position is rejected too.
	resp, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "c",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{2, 4},
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("c-%020d-%020d", 2, 4), resp.GetPuts()[0].GetKey())

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "c",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{1, maxSequence},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "c",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{1, maxSequence - 4},
	}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_SequenceTailSharedPrefix(t *testing.T) {
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		for _, test := range []struct {
			enabled bool
			keys    []string
		}{
			// Without the feature, the puts continue the sequences from the plain
			// keys, like on the versions that take them as their last keys, so
			// that the replicas apply the same keys. "users" can't continue from
			// "users+eu-west": its put is rejected.
			{false, []string{"orders-00000000000000002026", "orders-00000000000000002027", ""}},
			{true, []string{"orders-00000000000000000001", "orders-00000000000000000002",
				"users-00000000000000000001"}},
		} {
			t.Run(fmt.Sprintf("%v/enabled=%v", keySorting, test.enabled), func(t *testing.T) {
				factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
				require.NoError(t, err)
				db, err := NewDB(constant.DefaultNamespace, 1, factory, keySorting, 0, time.SystemClock)
				require.NoError(t, err)
				if test.enabled {
					db.EnableFeature(proto.Feature_FEATURE_SEQUENCE_LAST_KEY_SEPARATOR)
				}

				// Plain keys made of the prefix of an empty sequence, then a byte
				// that sorts before "-": they are the last keys below the sequence
				_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
					{Key: "orders+archive-2025"},
					{Key: "users+eu-west"},
				}}, 0, 0, NoOpCallback)
				require.NoError(t, err)

				var keys []string
				for _, prefix := range []string{"orders", "orders", "users"} {
					res, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
						{Key: prefix, PartitionKey: pb.String("x"), SequenceKeyDelta: []uint64{1}},
					}}, 0, 0, NoOpCallback)
					if err != nil {
						assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)
						keys = append(keys, "")
					} else {
						keys = append(keys, res.Puts[0].GetKey())
					}
				}
				assert.Equal(t, test.keys, keys)

				assert.NoError(t, db.Close())
				assert.NoError(t, factory.Close())
			})
		}
	}
}

func TestDBSequentialKeysTailNotOfTheSequence(t *testing.T) {
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		for _, test := range []struct {
			enabled bool
			keys    []string
		}{
			{false, []string{"seq-00000000000000000006", "seq-00000000000000000006"}},
			{true, []string{"", ""}},
		} {
			t.Run(fmt.Sprintf("%v/enabled=%v", keySorting, test.enabled), func(t *testing.T) {
				factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
				require.NoError(t, err)
				db, err := NewDB(constant.DefaultNamespace, 1, factory, keySorting, 0, time.SystemClock)
				require.NoError(t, err)
				if test.enabled {
					db.EnableFeature(proto.Feature_FEATURE_SEQUENCE_LAST_KEY_SEPARATOR)
				}

				_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
					{Key: "seq-05"},
				}}, 0, 0, NoOpCallback)
				require.NoError(t, err)

				var keys []string
				for i := range 2 {
					res, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
						{Key: "seq", PartitionKey: pb.String("x"), SequenceKeyDelta: []uint64{1}},
					}}, int64(i+1), 0, NoOpCallback)
					if err != nil {
						assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)
						keys = append(keys, "")
					} else {
						keys = append(keys, res.Puts[0].GetKey())
					}
				}
				assert.Equal(t, test.keys, keys)

				assert.NoError(t, db.Close())
				assert.NoError(t, factory.Close())
			})
		}
	}
}

func TestDB_SequenceKeyValidation(t *testing.T) {
	for _, test := range []struct {
		name        string
		put         *proto.PutRequest
		expectedErr error
	}{
		{"missing partition key", &proto.PutRequest{Key: "a", SequenceKeyDelta: []uint64{1}}, errs.ErrDBInvalidSequentialKey},
		{"first delta is zero", &proto.PutRequest{Key: "a", PartitionKey: pb.String("x"), SequenceKeyDelta: []uint64{0}},
			errs.ErrDBInvalidSequentialKey},
		{"overflow", &proto.PutRequest{Key: "max", PartitionKey: pb.String("x"), SequenceKeyDelta: []uint64{2}},
			errs.ErrDBInvalidSequentialKey},
		{"not a sequence key", &proto.PutRequest{Key: "plain", PartitionKey: pb.String("x"), SequenceKeyDelta: []uint64{1}},
			errs.ErrDBInvalidSequentialKey},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			assert.NoError(t, err)
			db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			assert.NoError(t, err)

			// A sequence close to the max value, and a key with the prefix of a
			// sequence that is not part of it
			_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
				{Key: "max", PartitionKey: pb.String("x"), SequenceKeyDelta: []uint64{maxSequence - 1}},
				{Key: "plain-"},
			}}, 0, 0, NoOpCallback)
			assert.NoError(t, err)
			keys := keyIteratorToSlice(db.List(&proto.ListRequest{}))

			sw, err := db.GetSequenceUpdates(test.put.Key)
			assert.NoError(t, err)
			select { // Drop the current last key of the sequence
			case <-sw.Ch():
			default:
			}

			// Without the feature, the whole write request is rejected
			_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
				test.put,
				{Key: "valid", Value: []byte("0")},
			}}, 1, 0, NoOpCallback)
			assert.ErrorIs(t, err, errs.ErrDBWriteRejected)
			assert.ErrorIs(t, err, test.expectedErr)
			assert.Equal(t, keys, keyIteratorToSlice(db.List(&proto.ListRequest{})))

			// With the feature, only the put is rejected, and the rest of the
			// request applies
			db.EnableFeature(proto.Feature_FEATURE_SEQUENCE_KEY_VALIDATION)
			res, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
				test.put,
				{Key: "valid", Value: []byte("0")},
			}}, 2, 0, NoOpCallback)
			require.NoError(t, err)
			assert.Equal(t, proto.Status_INVALID_ARGUMENT, res.Puts[0].Status)
			assert.Nil(t, res.Puts[0].Key)
			assert.Equal(t, proto.Status_OK, res.Puts[1].Status)
			commitOffset, err := db.ReadCommitOffset()
			assert.NoError(t, err)
			assert.EqualValues(t, 2, commitOffset)

			assert.Equal(t, append(keys, "valid"), keyIteratorToSlice(db.List(&proto.ListRequest{})))
			assert.Empty(t, sw.Ch())

			assert.NoError(t, sw.Close())
			assert.NoError(t, db.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

// With FEATURE_SEQUENCE_KEY_VALIDATION, a part of the sequence without a delta
// in the put keeps its value.
func TestDB_SequenceKeyMissingDeltas(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	put := func(offset int64, deltas ...uint64) (string, error) {
		res, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:              "a",
			Value:            []byte("0"),
			PartitionKey:     pb.String("x"),
			SequenceKeyDelta: deltas,
		}}}, offset, 0, NoOpCallback)
		if err != nil {
			return "", err
		}
		assert.Equal(t, proto.Status_OK, res.Puts[0].Status)
		return res.Puts[0].GetKey(), nil
	}

	key, err := put(0, 1, 2, 3)
	assert.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("a-%020d-%020d-%020d", 1, 2, 3), key)

	// Without the feature, the whole write request is rejected
	_, err = put(1, 1)
	assert.ErrorIs(t, err, errs.ErrDBWriteRejected)
	assert.ErrorIs(t, err, errs.ErrDBInvalidSequentialKey)

	db.EnableFeature(proto.Feature_FEATURE_SEQUENCE_KEY_VALIDATION)
	key, err = put(2, 1)
	assert.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("a-%020d-%020d-%020d", 2, 2, 3), key)

	key, err = put(3, 5, 1)
	assert.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("a-%020d-%020d-%020d", 7, 3, 3), key)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func rangeScanIteratorToSlice(it RangeScanIterator, err error) []string {
	assert.NoError(nil, err)
	var keys []string
	for ; it.Valid(); it.Next() {
		v, err := it.Value()
		assert.NoError(nil, err)
		keys = append(keys, v.GetKey())
	}
	_ = it.Close()
	return keys
}

func TestDBRangeScan(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}, {
			Key:   "b",
			Value: []byte("b"),
		}, {
			Key:   "c",
			Value: []byte("c"),
		}, {
			Key:   "d",
			Value: []byte("d"),
		}, {
			Key:   "e",
			Value: []byte("e"),
		}},
	}

	writeRes, err := db.ProcessWrite(writeReq, wal.InvalidOffset, now(), NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 5, len(writeRes.Puts))

	rangeScanReq1 := &proto.RangeScanRequest{
		StartInclusive: "a",
		EndExclusive:   "c",
	}
	rangeScanReq2 := &proto.RangeScanRequest{
		StartInclusive: "a",
		EndExclusive:   "d",
	}
	rangeScanReq3 := &proto.RangeScanRequest{
		StartInclusive: "xyz",
		EndExclusive:   "zzz",
	}

	// ["a", "c")
	keys1 := rangeScanIteratorToSlice(db.RangeScan(rangeScanReq1))
	assert.Len(t, keys1, 2)
	assert.Equal(t, "a", keys1[0])
	assert.Equal(t, "b", keys1[1])

	// ["a", "d")
	keys2 := rangeScanIteratorToSlice(db.RangeScan(rangeScanReq2))
	assert.Len(t, keys2, 3)
	assert.Equal(t, "a", keys2[0])
	assert.Equal(t, "b", keys2[1])
	assert.Equal(t, "c", keys2[2])

	// ["xyz", "zzz")
	keys3 := rangeScanIteratorToSlice(db.RangeScan(rangeScanReq3))
	assert.Len(t, keys3, 0)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDBRangeScanWithoutValues(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, db.Close())
		assert.NoError(t, factory.Close())
	}()

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
		{Key: "a", Value: []byte("0")},
		{Key: "b", Value: []byte("1")},
	}}, wal.InvalidOffset, now(), NoOpCallback)
	require.NoError(t, err)

	it, err := db.RangeScan(&proto.RangeScanRequest{StartInclusive: "a", EndExclusive: "c", IncludeValues: new(false)})
	require.NoError(t, err)
	var records []*proto.GetResponse
	for ; it.Valid(); it.Next() {
		record, err := it.Value()
		require.NoError(t, err)
		records = append(records, record)
	}
	require.NoError(t, it.Close())

	require.Len(t, records, 2)
	for i, key := range []string{"a", "b"} {
		assert.Equal(t, key, records[i].GetKey())
		assert.Nil(t, records[i].Value)
		assert.Equal(t, int64(i), records[i].GetVersion().GetVersionId())
	}
}

func TestDb_versionId(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	req := &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:   "a",
				Value: []byte("0"),
			},
			{
				Key:   "a",
				Value: []byte("1"),
			},
			{
				Key:   "a",
				Value: []byte("2"),
			},
		},
	}

	res, err := db.ProcessWrite(req, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 3, len(res.Puts))
	r0 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r0.Status)
	assert.EqualValues(t, 0, r0.Version.VersionId)
	assert.EqualValues(t, 0, r0.Version.ModificationsCount)

	r1 := res.Puts[1]
	assert.Equal(t, proto.Status_OK, r1.Status)
	assert.EqualValues(t, 1, r1.Version.VersionId)
	assert.EqualValues(t, 1, r1.Version.ModificationsCount)

	r2 := res.Puts[2]
	assert.Equal(t, proto.Status_OK, r2.Status)
	assert.EqualValues(t, 2, r2.Version.VersionId)
	assert.EqualValues(t, 2, r2.Version.ModificationsCount)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

var _ UpdateOperationCallback = &FailureCallback{}

type FailureCallback struct{}

const FailureCallbackKey = "failure"

func (FailureCallback) ValidatePut(req *proto.PutRequest, features feature.Checker) proto.Status {
	if !features.IsFeatureEnabled(proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION) {
		return proto.Status_OK
	}

	for _, secondaryIndex := range req.SecondaryIndexes {
		if strings.IndexByte(secondaryIndex.GetIndexName(), '/') >= 0 {
			return proto.Status_INVALID_ARGUMENT
		}
	}
	return proto.Status_OK
}

func (f FailureCallback) OnPut(_ kvstore.WriteBatch, _ *Notifications, req *proto.PutRequest, _ *proto.StorageEntry, _ feature.Checker) (proto.Status, error) {
	if req.Key == FailureCallbackKey {
		return proto.Status_SESSION_DOES_NOT_EXIST, errors.New("failure injection")
	}
	return proto.Status_OK, nil
}
func (f FailureCallback) OnDeleteWithEntry(_ kvstore.WriteBatch, _ *Notifications, key string, _ *proto.StorageEntry, _ feature.Checker) error {
	if key == FailureCallbackKey {
		return errors.New("failure injection")
	}
	return nil
}

func TestDBVersionIDWithError(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	errReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:   "/version-id/success",
				Value: []byte("3"),
			},
			{
				Key:   FailureCallbackKey,
				Value: []byte("0"),
			},
			{
				Key:   FailureCallbackKey,
				Value: []byte("2"),
			},
		},
	}
	_, err = db.ProcessWrite(errReq, 0, 0, &FailureCallback{})
	assert.Error(t, err)

	req := &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:   "a",
				Value: []byte("0"),
			},
			{
				Key:   "b",
				Value: []byte("1"),
			},
			{
				Key:   "c",
				Value: []byte("2"),
			},
		},
	}

	res, err := db.ProcessWrite(req, 0, 0, &FailureCallback{})
	assert.NoError(t, err)

	assert.Equal(t, 3, len(res.Puts))
	r0 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r0.Status)
	assert.EqualValues(t, 0, r0.Version.VersionId)
	assert.EqualValues(t, 0, r0.Version.ModificationsCount)

	r1 := res.Puts[1]
	assert.Equal(t, proto.Status_OK, r1.Status)
	assert.EqualValues(t, 1, r1.Version.VersionId)
	assert.EqualValues(t, 0, r1.Version.ModificationsCount)

	r2 := res.Puts[2]
	assert.Equal(t, proto.Status_OK, r2.Status)
	assert.EqualValues(t, 2, r2.Version.VersionId)
	assert.EqualValues(t, 0, r2.Version.ModificationsCount)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_SequentialKeysNotification(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	sw, err := db.GetSequenceUpdates("a")
	assert.NoError(t, err)

	assert.Empty(t, sw.Ch())

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		SequenceKeyDelta: []uint64{3},
		PartitionKey:     pb.String("x"),
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	n1 := <-sw.Ch()
	assert.Equal(t, fmt.Sprintf("a-%020d", 3), n1)

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("1"),
		SequenceKeyDelta: []uint64{5},
		PartitionKey:     pb.String("x"),
	}, {
		Key:              "a",
		Value:            []byte("1"),
		SequenceKeyDelta: []uint64{10},
		PartitionKey:     pb.String("x"),
	}}}, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	// Only get notification of the last value
	n2 := <-sw.Ch()
	assert.Equal(t, fmt.Sprintf("a-%020d", 18), n2)

	assert.Empty(t, sw.Ch())
	assert.NoError(t, sw.Close())

	// Create a new one will get notification of existing last key
	sw2, err := db.GetSequenceUpdates("a")
	assert.NoError(t, err)

	n2 = <-sw2.Ch()
	assert.Equal(t, fmt.Sprintf("a-%020d", 18), n2)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

// The sequence waiters are only notified of the keys of a committed batch:
// neither a rejected sequential put nor a request rejected after its
// sequential put leaves a key behind.
func TestDB_SequentialKeysNotificationRejectedWrite(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)

	sw, err := db.GetSequenceUpdates("a")
	require.NoError(t, err)

	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:              "a",
		Value:            []byte("0"),
		PartitionKey:     pb.String("x"),
		SequenceKeyDelta: []uint64{1, 1},
	}}}, 0, 0, NoOpCallback)
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("a-%020d-%020d", 1, 1), <-sw.Ch())

	for offset, request := range []*proto.WriteRequest{{
		// Fewer deltas than the parts of the sequence
		Puts: []*proto.PutRequest{{
			Key:              "a",
			Value:            []byte("1"),
			PartitionKey:     pb.String("x"),
			SequenceKeyDelta: []uint64{1},
		}},
	}, {
		Puts: []*proto.PutRequest{{
			Key:              "a",
			Value:            []byte("1"),
			PartitionKey:     pb.String("x"),
			SequenceKeyDelta: []uint64{1, 1},
		}, {
			// No partition key
			Key:              "b",
			Value:            []byte("1"),
			SequenceKeyDelta: []uint64{1},
		}},
	}} {
		_, err = db.ProcessWrite(request, int64(offset)+1, 0, NoOpCallback)
		assert.ErrorIs(t, err, errs.ErrDBWriteRejected)
		assert.Empty(t, sw.Ch())
	}

	assert.NoError(t, sw.Close())
	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

// A subscription to the updates of a sequence starts from its highest key. The
// sequence takes values up to the max of a uint64, so the read of its highest
// key covers that whole range: a subscriber of a sequence past the max of an
// int64 gets its highest key, not the highest one below that bound.
func TestDBGetSequenceUpdatesAboveMaxInt64(t *testing.T) {
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			db, err := NewDB(constant.DefaultNamespace, 1, factory, keySorting, 0, time.SystemClock)
			require.NoError(t, err)

			for _, delta := range []uint64{5, 1 << 63} {
				_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
					Key:              "a",
					Value:            []byte("0"),
					PartitionKey:     pb.String("x"),
					SequenceKeyDelta: []uint64{delta},
				}}}, 0, 0, NoOpCallback)
				require.NoError(t, err)
			}

			sw, err := db.GetSequenceUpdates("a")
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("a-%020d", uint64(5+1<<63)), <-sw.Ch())

			assert.NoError(t, sw.Close())
			assert.NoError(t, db.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

func TestDB_OverrideVersionId(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	// Put with overridden version id and modifications count
	res, err := db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:                        "a",
				Value:                      []byte("v0"),
				OverrideVersionId:          pb.Int64(100),
				OverrideModificationsCount: pb.Int64(5),
			},
		},
	}, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	assert.Equal(t, 1, len(res.Puts))
	r0 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r0.Status)
	assert.EqualValues(t, 100, r0.Version.VersionId)
	assert.EqualValues(t, 5, r0.Version.ModificationsCount)

	// Verify via Get
	getRes, err := db.Get(&proto.GetRequest{Key: "a", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, getRes.Status)
	assert.EqualValues(t, 100, getRes.Version.VersionId)
	assert.EqualValues(t, 5, getRes.Version.ModificationsCount)
	assert.Equal(t, "v0", string(getRes.Value))

	// Next auto-generated version should be past the overridden value
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:   "b",
				Value: []byte("v1"),
			},
		},
	}, 1, 0, NoOpCallback)
	assert.NoError(t, err)

	r1 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r1.Status)
	assert.EqualValues(t, 0, r1.Version.VersionId)

	// Conditional write on overridden version should work
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:               "a",
				Value:             []byte("v2"),
				ExpectedVersionId: pb.Int64(100),
			},
		},
	}, 2, 0, NoOpCallback)
	assert.NoError(t, err)

	r2 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r2.Status)
	assert.EqualValues(t, 1, r2.Version.VersionId)
	// modifications_count should be 6 (overridden 5 + 1 increment)
	assert.EqualValues(t, 6, r2.Version.ModificationsCount)

	// Override only version_id without modifications_count
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{
				Key:               "c",
				Value:             []byte("v3"),
				OverrideVersionId: pb.Int64(200),
			},
		},
	}, 3, 0, NoOpCallback)
	assert.NoError(t, err)

	r3 := res.Puts[0]
	assert.Equal(t, proto.Status_OK, r3.Status)
	assert.EqualValues(t, 200, r3.Version.VersionId)
	assert.EqualValues(t, 0, r3.Version.ModificationsCount) // New key, default 0

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

// Until the shard has negotiated FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS, -1
// keeps being compared against the stored version id. A replica that replays
// the log entry of a leader which does not have the feature applies it the way
// that leader did, instead of rejecting the write and keeping data that the
// leader committed at the same offset.
func TestDBCheckExpectedVersionIdNotExistsWithoutFeature(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)
	require.False(t, db.IsFeatureEnabled(proto.Feature_FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS))

	res, err := db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "a", Value: []byte("v0"), OverrideVersionId: pb.Int64(versionIdNotExists)},
			{Key: "b", Value: []byte("v0"), OverrideVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 0, 0, NoOpCallback)
	require.NoError(t, err)
	require.Equal(t, proto.Status_OK, res.Puts[0].Status)
	require.EqualValues(t, versionIdNotExists, res.Puts[0].Version.VersionId)

	// The put overwrites the record and the delete removes it, as before
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "a", Value: []byte("v1"), ExpectedVersionId: pb.Int64(versionIdNotExists)},
		},
		Deletes: []*proto.DeleteRequest{
			{Key: "b", ExpectedVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 1, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, res.Puts[0].Status)
	assert.Equal(t, proto.Status_OK, res.Deletes[0].Status)

	getRes, err := db.Get(&proto.GetRequest{Key: "a", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, getRes.Status)
	assert.Equal(t, "v1", string(getRes.Value))

	getRes, err = db.Get(&proto.GetRequest{Key: "b"})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, getRes.Status)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

// A put can store -1 as the version id of a record, with
// override_version_id, and -1 is also the version id that a put or a delete
// expects to assert that the record does not exist. Once the shard enables
// FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS the assertion fails on the record, so
// a client can't be told that it created a key it only overwrote.
func TestDBCheckExpectedVersionIdRejectsNotExistsOnExistingRecord(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)

	// The feature reaches every replica of the shard as a log entry of its own,
	// so the rule starts at the same offset on all of them
	_, err = db.ProcessControlRequest(&proto.ControlRequest{
		Value: &proto.ControlRequest_FeatureEnable{
			FeatureEnable: &proto.FeatureEnableRequest{
				Features: []proto.Feature{proto.Feature_FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS},
			},
		},
	}, 0, 0, NoOpCallback)
	require.NoError(t, err)

	res, err := db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "a", Value: []byte("v0"), OverrideVersionId: pb.Int64(versionIdNotExists)},
			{Key: "b", Value: []byte("v0"), OverrideVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 1, 0, NoOpCallback)
	require.NoError(t, err)
	require.Equal(t, proto.Status_OK, res.Puts[0].Status)
	require.EqualValues(t, versionIdNotExists, res.Puts[0].Version.VersionId)

	// The put keeps the record, and its value
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "a", Value: []byte("v1"), ExpectedVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 2, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, res.Puts[0].Status)

	getRes, err := db.Get(&proto.GetRequest{Key: "a", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, getRes.Status)
	assert.Equal(t, "v0", string(getRes.Value))

	// The delete keeps it too
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Deletes: []*proto.DeleteRequest{
			{Key: "b", ExpectedVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 3, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, res.Deletes[0].Status)

	getRes, err = db.Get(&proto.GetRequest{Key: "b", IncludeValue: false})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, getRes.Status)

	// A record that doesn't exist still passes the assertion
	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "c", Value: []byte("v0"), ExpectedVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 4, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, res.Puts[0].Status)
	assert.NoError(t, db.Close())

	// The feature outlives a restart, so the replay of the next entries keeps
	// the same rule
	db, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	require.NoError(t, err)
	assert.True(t, db.IsFeatureEnabled(proto.Feature_FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS))

	res, err = db.ProcessWrite(&proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "a", Value: []byte("v2"), ExpectedVersionId: pb.Int64(versionIdNotExists)},
		},
	}, 5, 0, NoOpCallback)
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_UNEXPECTED_VERSION_ID, res.Puts[0].Status)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_ChecksumPersistence(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	testDB.EnableFeature(proto.Feature_FEATURE_DB_CHECKSUM)

	initialChecksum := testDB.(*db).committedChecksum.Load().Value()
	assert.NotNil(t, initialChecksum)
	assert.EqualValues(t, crc.Checksum(0).Value(), initialChecksum)

	// Write some data
	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("value-a"),
		}},
	}
	_, err = testDB.ProcessWrite(writeReq, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	// Checksum should have changed
	checksum1 := testDB.(*db).committedChecksum.Load().Value()
	assert.NotNil(t, checksum1)
	assert.NotEqual(t, initialChecksum, checksum1)

	// Close and reopen the database
	assert.NoError(t, testDB.Close())

	testDB, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	// Checksum should be restored
	restoredChecksum := testDB.(*db).committedChecksum.Load().Value()
	assert.NotNil(t, restoredChecksum)
	assert.Equal(t, checksum1, restoredChecksum)

	assert.NoError(t, testDB.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_ResetChecksumKeepsFeatureEnabled(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	testDB.EnableFeature(proto.Feature_FEATURE_DB_CHECKSUM)

	testDB.ResetChecksum()

	assert.Equal(t, crc.Checksum(0), testDB.ReadChecksum())
	assert.True(t, testDB.IsFeatureEnabled(proto.Feature_FEATURE_DB_CHECKSUM))

	assert.NoError(t, testDB.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_ChecksumUpdatesOnWrite(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	testDB.EnableFeature(proto.Feature_FEATURE_DB_CHECKSUM)

	checksums := make([]uint32, 0)
	checksums = append(checksums, testDB.(*db).committedChecksum.Load().Value())

	// Perform multiple writes and track checksums
	for i := 0; i < 5; i++ {
		writeReq := &proto.WriteRequest{
			Puts: []*proto.PutRequest{{
				Key:   fmt.Sprintf("key-%d", i),
				Value: []byte(fmt.Sprintf("value-%d", i)),
			}},
		}
		_, err = testDB.ProcessWrite(writeReq, int64(i), 0, NoOpCallback)
		assert.NoError(t, err)

		cs := testDB.(*db).committedChecksum.Load()
		checksums = append(checksums, cs.Value())
	}

	// All checksums should be different
	for i := 0; i < len(checksums); i++ {
		for j := i + 1; j < len(checksums); j++ {
			assert.NotEqual(t, checksums[i], checksums[j],
				"checksum at index %d should differ from checksum at index %d", i, j)
		}
	}

	assert.NoError(t, testDB.Close())
	assert.NoError(t, factory.Close())
}

func TestDB_ChecksumDeterministic(t *testing.T) {
	// Create two databases and perform the same operations
	// They should end up with the same checksum

	factory1, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db1, err := NewDB(constant.DefaultNamespace, 1, factory1, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	db1.EnableFeature(proto.Feature_FEATURE_DB_CHECKSUM)

	factory2, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db2, err := NewDB(constant.DefaultNamespace, 1, factory2, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	db2.EnableFeature(proto.Feature_FEATURE_DB_CHECKSUM)

	// Perform same writes on both databases
	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{
			{Key: "a", Value: []byte("1")},
			{Key: "b", Value: []byte("2")},
			{Key: "c", Value: []byte("3")},
		},
	}

	_, err = db1.ProcessWrite(writeReq, 0, 0, NoOpCallback)
	assert.NoError(t, err)
	_, err = db2.ProcessWrite(writeReq, 0, 0, NoOpCallback)
	assert.NoError(t, err)

	cs1 := db1.(*db).committedChecksum.Load().Value()
	cs2 := db2.(*db).committedChecksum.Load().Value()

	assert.Equal(t, cs1, cs2, "same operations should produce same checksum")

	assert.NoError(t, db1.Close())
	assert.NoError(t, db2.Close())
	assert.NoError(t, factory1.Close())
	assert.NoError(t, factory2.Close())
}

func TestDB_ShowInternalKeys(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)

	writeReq := &proto.WriteRequest{
		Puts: []*proto.PutRequest{{
			Key:   "a",
			Value: []byte("a"),
		}, {
			Key:   "b",
			Value: []byte("b"),
		}, {
			Key:   "c",
			Value: []byte("c"),
		}, {
			Key:   "__oxia/a-test",
			Value: []byte("x"),
		}},
	}

	_, err = db.ProcessWrite(writeReq, wal.InvalidOffset, now(), NoOpCallback)
	assert.NoError(t, err)

	listReq1 := &proto.ListRequest{
		StartInclusive: "a",
		EndExclusive:   "",
	}

	keys1 := keyIteratorToSlice(db.List(listReq1))
	assert.Len(t, keys1, 3)
	assert.Equal(t, "a", keys1[0])
	assert.Equal(t, "b", keys1[1])
	assert.Equal(t, "c", keys1[2])

	listReq2 := &proto.ListRequest{
		StartInclusive:      "a",
		EndExclusive:        "",
		IncludeInternalKeys: true,
	}

	keys2 := keyIteratorToSlice(db.List(listReq2))
	assert.Equal(t, "a", keys2[0])
	assert.Equal(t, "b", keys2[1])
	assert.Equal(t, "c", keys2[2])
	assert.Equal(t, "__oxia/a-test", keys2[3])

	// Range Scan

	scanIt, err := db.RangeScan(&proto.RangeScanRequest{
		StartInclusive:      "a",
		EndExclusive:        "",
		IncludeInternalKeys: false,
	})
	assert.NoError(t, err)
	gr, _ := scanIt.Value()
	assert.Equal(t, "a", *gr.Key)
	assert.True(t, scanIt.Next())
	gr, _ = scanIt.Value()
	assert.Equal(t, "b", *gr.Key)
	assert.True(t, scanIt.Next())
	gr, _ = scanIt.Value()
	assert.Equal(t, "c", *gr.Key)
	assert.False(t, scanIt.Next())
	assert.False(t, scanIt.Valid())

	assert.NoError(t, scanIt.Close())

	scanIt, err = db.RangeScan(&proto.RangeScanRequest{
		StartInclusive:      "a",
		EndExclusive:        "",
		IncludeInternalKeys: true,
	})
	assert.NoError(t, err)
	gr, _ = scanIt.Value()
	assert.Equal(t, "a", *gr.Key)
	assert.True(t, scanIt.Next())
	gr, _ = scanIt.Value()
	assert.Equal(t, "b", *gr.Key)
	assert.True(t, scanIt.Next())
	gr, _ = scanIt.Value()
	assert.Equal(t, "c", *gr.Key)
	assert.True(t, scanIt.Next())
	gr, _ = scanIt.Value()
	assert.Equal(t, "__oxia/a-test", *gr.Key)
	assert.True(t, scanIt.Next())
	assert.True(t, scanIt.Valid())

	assert.NoError(t, scanIt.Close())

	// Gets
	gr, err = db.Get(&proto.GetRequest{
		Key:            "c",
		IncludeValue:   true,
		ComparisonType: proto.KeyComparisonType_HIGHER,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, gr.Status)

	_, err = db.Get(&proto.GetRequest{
		Key:            "z",
		IncludeValue:   true,
		ComparisonType: proto.KeyComparisonType_CEILING,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, gr.Status)

	gr, err = db.Get(&proto.GetRequest{
		Key:            "__oxia/a-test",
		IncludeValue:   true,
		ComparisonType: proto.KeyComparisonType_EQUAL,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, gr.Status)

	assert.NoError(t, db.Close())
	assert.NoError(t, factory.Close())
}

// The deserialized metadata aliases nothing: the source buffer is Pebble-owned
// memory that is released right after deserialization, so every retained field
// must survive the buffer being overwritten. Value is intentionally dropped.
func TestDeserializeMetadata(t *testing.T) {
	sessionId := int64(42)
	clientIdentity := "client-1"
	partitionKey := "part-key"
	entry := &proto.StorageEntry{
		Value:                 []byte("payload-bytes"),
		VersionId:             7,
		ModificationsCount:    3,
		CreationTimestamp:     100,
		ModificationTimestamp: 200,
		SessionId:             &sessionId,
		ClientIdentity:        &clientIdentity,
		PartitionKey:          &partitionKey,
		SecondaryIndexes: []*proto.SecondaryIndex{
			{IndexName: "idx", SecondaryKey: "sk"},
		},
	}
	buf, err := entry.MarshalVT()
	assert.NoError(t, err)

	se := proto.StorageEntryFromVTPool()
	defer se.ReturnToVTPool()
	assert.NoError(t, DeserializeMetadata(buf, se))

	for i := range buf {
		buf[i] = 0xAA
	}

	assert.Nil(t, se.Value)
	assert.EqualValues(t, 7, se.VersionId)
	assert.EqualValues(t, 3, se.ModificationsCount)
	assert.EqualValues(t, 100, se.CreationTimestamp)
	assert.EqualValues(t, 200, se.ModificationTimestamp)
	assert.EqualValues(t, 42, *se.SessionId)
	assert.Equal(t, "client-1", *se.ClientIdentity)
	assert.Equal(t, "part-key", *se.PartitionKey)
	assert.Equal(t, 1, len(se.SecondaryIndexes))
	assert.Equal(t, "idx", se.SecondaryIndexes[0].IndexName)
	assert.Equal(t, "sk", se.SecondaryIndexes[0].SecondaryKey)
}

// A record can fail to deserialize after its value: the entry must not keep the
// value, which aliases the source buffer, as the pool keeps the Value capacity.
func TestDeserializeMetadataFailureDropsValue(t *testing.T) {
	buf, err := (&proto.StorageEntry{Value: []byte("payload-bytes")}).MarshalVT()
	assert.NoError(t, err)
	// Then the version id, field 2, with the wire type of a length-delimited field
	buf = append(buf, 2<<3|2, 0)

	se := proto.StorageEntryFromVTPool()
	defer se.ReturnToVTPool()
	assert.ErrorContains(t, DeserializeMetadata(buf, se), "wrong wireType")
	assert.Nil(t, se.Value)
}

// applyPut must detach the request's value from the pooled entry before
// returning it: ResetVT keeps the Value capacity, and a pooled Deserialize, like
// the split filter's, appends into it. In the zero-copy apply of a WAL entry,
// that capacity runs to the end of the entry payload, which the other
// operations of the entry still alias.
func TestApplyPutDetachesRequestValue(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	testDB, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.NoError(t, err)
	d := testDB.(*db)

	stored, err := (&proto.StorageEntry{Value: []byte("overwritten")}).MarshalVT()
	assert.NoError(t, err)

	// Several rounds: the Deserialize needs the pool Get to return the entry
	// that applyPut just recycled, which holds on the same P but is not
	// guaranteed by sync.Pool (preemption or a GC can break the chain in any
	// single round)
	const payloadText = "value, then the rest of the payload"
	for range 10 {
		payload := []byte(payloadText)
		batch := d.kv.NewWriteBatch()
		err := d.applyPut(batch, &atomic.Int64{}, nil, &proto.PutRequest{
			Key:   "key",
			Value: payload[:len("value")],
		}, 0, NoOpCallback, false, &proto.PutResponse{}, &proto.Version{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, batch.Close())

		se := proto.StorageEntryFromVTPool()
		assert.NoError(t, Deserialize(stored, se))
		se.ReturnToVTPool()

		assert.Equal(t, payloadText, string(payload))
	}

	assert.NoError(t, testDB.Close())
	assert.NoError(t, factory.Close())
}

func TestNewDBFailsOnInvalidNamespace(t *testing.T) {
	factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })

	_, err = NewDB("../escape", 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
	assert.ErrorContains(t, err, "path traversal")
}

// The database refuses to open on an internal record that it cannot read back,
// rather than serving the shard from a wrong state.
func TestNewDBFailsOnCorruptedInternalRecord(t *testing.T) {
	for _, test := range []struct {
		name        string
		key         string
		value       []byte
		errContains string
	}{
		{"last-version-id", commitLastVersionIdKey, []byte{0xff}, "failed to Deserialize storage entry"},
		{"checksum", commitChecksumKey, marshalEntry(t, "abc"), "expected integer"},
		{"negative-feature", featureFlagKeyPrefix + "/-1", marshalEntry(t, "-1"), "invalid feature flag key"},
		{"unpadded-feature", featureFlagKeyPrefix + "/1", marshalEntry(t, "1"), "invalid feature flag key"},
		{"split-filter-entry", splitFilterKey, []byte{0xff}, "failed to Deserialize storage entry"},
		{"split-filter", splitFilterKey, marshalEntry(t, "{"), "invalid split filter"},
		{"deferred-split-filter-entry", deferredSplitFilterKey, []byte{0xff}, "failed to Deserialize storage entry"},
		{"deferred-split-filter", deferredSplitFilterKey, marshalEntry(t, "{"), "invalid deferred split filter"},
		{"inherited-notifications-entry", inheritedNotificationsKey, []byte{0xff}, "failed to Deserialize storage entry"},
		{"inherited-notifications", inheritedNotificationsKey, marshalEntry(t, "{"), "invalid inherited notifications"},
		{"notification-key", notificationsPrefix + "/!", marshalEntry(t, ""), "failed to read last notification offset"},
		{"trimmed-notifications", trimmedNotificationsKey, marshalEntry(t, "abc"),
			"failed to read trimmed notifications offset"},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, factory.Close()) })
			db, err := NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			require.NoError(t, err)
			putRawKey(t, db.RawKV(), test.key, test.value)
			require.NoError(t, db.Close())

			_, err = NewDB(constant.DefaultNamespace, 1, factory, proto.KeySortingType_NATURAL, 0, time.SystemClock)
			assert.ErrorContains(t, err, test.errContains)

			// The failed open released the store
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
			require.NoError(t, err)
			assert.NoError(t, kv.Close())
		})
	}
}

func TestDBProcessControlRequestRejectsUnknownType(t *testing.T) {
	db := newNotificationsTestDB(t)

	_, err := db.ProcessControlRequest(&proto.ControlRequest{}, 0, 0, NoOpCallback)
	assert.ErrorContains(t, err, "unknown control request type")
	commitOffset, err := db.ReadCommitOffset()
	require.NoError(t, err)
	assert.EqualValues(t, -1, commitOffset)
}

func TestDBProcessWriteFailsWhenDeleteRangeCallbackFails(t *testing.T) {
	db := newNotificationsTestDB(t)
	_, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{
		{Key: FailureCallbackKey, Value: []byte("v")},
	}}, 0, 0, NoOpCallback)
	require.NoError(t, err)

	_, err = db.ProcessWrite(&proto.WriteRequest{DeleteRanges: []*proto.DeleteRangeRequest{
		{StartInclusive: "a", EndExclusive: "z"},
	}}, 1, 0, FailureCallback{})
	assert.ErrorContains(t, err, "failed to callback on delete range")

	res, err := db.Get(&proto.GetRequest{Key: FailureCallbackKey})
	require.NoError(t, err)
	assert.Equal(t, proto.Status_OK, res.Status)
}

func TestDBProcessWriteLogsOperationsAtDebugLevel(t *testing.T) {
	testDB := newNotificationsTestDB(t)
	var logs strings.Builder
	testDB.(*db).log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	_, err := testDB.ProcessWrite(&proto.WriteRequest{
		Puts:         []*proto.PutRequest{{Key: "a", Value: []byte("v")}, {Key: "b", Value: []byte("v")}},
		Deletes:      []*proto.DeleteRequest{{Key: "a"}},
		DeleteRanges: []*proto.DeleteRangeRequest{{StartInclusive: "b", EndExclusive: "c"}},
	}, 0, 0, NoOpCallback)
	require.NoError(t, err)

	assert.Contains(t, logs.String(), "Applied put operation")
	assert.Contains(t, logs.String(), "Applied delete operation")
	assert.Contains(t, logs.String(), "Applied delete range operation")
}

func TestDBGetFailsOnCorruptedRecord(t *testing.T) {
	db := newNotificationsTestDB(t)
	putRawKey(t, db.RawKV(), "a", []byte{0xff})

	_, err := db.Get(&proto.GetRequest{Key: "a", IncludeValue: true})
	assert.ErrorContains(t, err, "failed to Deserialize storage entry")
}

// The notifications are not storage entries: a scan of the internal keys
// returns them as they are stored.
func TestDBRangeScanReturnsNotificationsAsStored(t *testing.T) {
	db := newNotificationsTestDB(t)
	_, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{Key: "a", Value: []byte("v")}}},
		0, 0, NoOpCallback)
	require.NoError(t, err)
	stored := dumpKV(t, db)

	it, err := db.RangeScan(&proto.RangeScanRequest{
		StartInclusive:      notificationsPrefix + "/",
		EndExclusive:        notificationsPrefix + "0",
		IncludeInternalKeys: true,
	})
	require.NoError(t, err)
	var count int
	for ; it.Valid(); it.Next() {
		res, err := it.Value()
		require.NoError(t, err)
		assert.Equal(t, stored[res.GetKey()], string(res.Value))
		count++
	}
	assert.NoError(t, it.Close())
	assert.Equal(t, 1, count)
}

func TestDBRangeScanCopiesNotificationsOutOfTheIterator(t *testing.T) {
	d, kv := newHookedTestDB(t)
	for i := range 2 {
		_, err := d.ProcessWrite(&proto.WriteRequest{
			Puts: []*proto.PutRequest{{Key: fmt.Sprintf("k%d", i), Value: []byte("v")}},
		}, int64(i), 0, NoOpCallback)
		require.NoError(t, err)
	}
	stored := dumpKV(t, d)
	kv.recycleValues.Store(true)

	it, err := d.RangeScan(&proto.RangeScanRequest{
		StartInclusive:      notificationsPrefix + "/",
		EndExclusive:        notificationsPrefix + "0",
		IncludeInternalKeys: true,
	})
	require.NoError(t, err)
	var responses []*proto.GetResponse
	for ; it.Valid(); it.Next() {
		res, err := it.Value()
		require.NoError(t, err)
		responses = append(responses, res)
	}
	require.NoError(t, it.Close())

	require.Len(t, responses, 2)
	for _, res := range responses {
		assert.Equal(t, stored[res.GetKey()], string(res.Value))
	}
}

func TestDBRangeScanFailsOnCorruptedRecord(t *testing.T) {
	db := newNotificationsTestDB(t)
	putRawKey(t, db.RawKV(), "a", []byte{0xff})

	it, err := db.RangeScan(&proto.RangeScanRequest{StartInclusive: "a", EndExclusive: "b"})
	require.NoError(t, err)
	require.True(t, it.Valid())
	_, err = it.Value()
	assert.ErrorContains(t, err, "failed to Deserialize storage entry")
	assert.NoError(t, it.Close())
}

func TestDBReadTermWithoutOptions(t *testing.T) {
	db := newNotificationsTestDB(t)
	putRawKey(t, db.RawKV(), termKey, marshalEntry(t, "5"))

	term, options, err := db.ReadTerm()
	require.NoError(t, err)
	assert.EqualValues(t, 5, term)
	assert.Equal(t, TermOptions{}, options)
}

func TestDBReadTermFailsOnCorruptedRecords(t *testing.T) {
	for _, test := range []struct {
		name    string
		records map[string][]byte
	}{
		{"term", map[string][]byte{termKey: marshalEntry(t, "abc")}},
		{"options-entry", map[string][]byte{termKey: marshalEntry(t, "5"), termOptionsKey: {0xff}}},
		{"options-json", map[string][]byte{termKey: marshalEntry(t, "5"), termOptionsKey: marshalEntry(t, "{")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newNotificationsTestDB(t)
			for key, value := range test.records {
				putRawKey(t, db.RawKV(), key, value)
			}

			term, _, err := db.ReadTerm()
			assert.Error(t, err)
			assert.Equal(t, wal.InvalidTerm, term)
		})
	}
}

// Opening a database releases its store when it fails to read the state of
// the shard: the next open gets it.
func TestNewDBFailsWhenReadFails(t *testing.T) {
	for _, test := range []struct {
		name string
		op   string
		key  string
	}{
		{"feature-flags", opKeyRangeScan, featureFlagKeyPrefix + "/"},
		{"last-notification", opGet, lastNotificationKey},
	} {
		t.Run(test.name, func(t *testing.T) {
			pebbleFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, pebbleFactory.Close()) })
			kv := &hookedKV{}
			kv.failOn(test.op, test.key)
			retention := 12 * maxNotificationTrimmingInterval

			_, err = NewDB(constant.DefaultNamespace, 1, &hookedKVFactory{Factory: pebbleFactory, kv: kv},
				proto.KeySortingType_NATURAL, retention, time.SystemClock)
			assert.ErrorIs(t, err, errInjected)

			d, err := NewDB(constant.DefaultNamespace, 1, pebbleFactory, proto.KeySortingType_NATURAL, retention,
				time.SystemClock)
			require.NoError(t, err)
			assert.NoError(t, d.Close())
		})
	}
}

func TestDBProcessControlRequestFailsWhenWriteFails(t *testing.T) {
	checksum := proto.Feature_FEATURE_DB_CHECKSUM
	for _, test := range []struct {
		name string
		op   string
		key  string
	}{
		{"commit-offset", opBatchPutMarshalable, commitOffsetKey},
		{"feature-flag", opBatchPutMarshalable, featureFlagKey(checksum)},
		{"commit", opBatchCommit, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, kv := newHookedTestDB(t)
			kv.failOn(test.op, test.key)

			_, err := d.ProcessControlRequest(&proto.ControlRequest{Value: &proto.ControlRequest_FeatureEnable{
				FeatureEnable: &proto.FeatureEnableRequest{Features: []proto.Feature{checksum}},
			}}, 0, 0, NoOpCallback)
			assert.ErrorIs(t, err, errInjected)
			assert.False(t, d.IsFeatureEnabled(checksum))
			assertCommitOffset(t, d, kv, -1)
		})
	}
}

func TestDBProcessWriteFailsWhenWriteFails(t *testing.T) {
	for _, test := range []struct {
		name string
		op   string
		key  string
	}{
		{"record", opBatchPutMarshalable, "a"},
		{"commit-offset", opBatchPutMarshalable, commitOffsetKey},
		{"last-version-id", opBatchPutMarshalable, commitLastVersionIdKey},
		{"notifications", opBatchPutMarshalable, notificationKey(1)},
		{"checksum", opBatchPutMarshalable, commitChecksumKey},
		{"commit", opBatchCommit, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, kv := newHookedTestDB(t)
			_, err := d.ProcessControlRequest(&proto.ControlRequest{Value: &proto.ControlRequest_FeatureEnable{
				FeatureEnable: &proto.FeatureEnableRequest{Features: []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}},
			}}, 0, 0, NoOpCallback)
			require.NoError(t, err)
			checksum := d.ReadChecksum()
			kv.failOn(test.op, test.key)

			_, err = d.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{Key: "a", Value: []byte("v")}}},
				1, 0, NoOpCallback)
			assert.ErrorIs(t, err, errInjected)
			assert.Equal(t, checksum, d.ReadChecksum())
			assertCommitOffset(t, d, kv, 0)
			assert.False(t, keyExists(t, d.kv, "a"))
		})
	}
}

// A rejected write is recorded as applied, with no effect: the failure to
// record it fails the write.
func TestDBProcessWriteFailsWhenRejectedWriteFailsToBeRecorded(t *testing.T) {
	for _, test := range []struct {
		name string
		op   string
		key  string
	}{
		{"commit-offset", opBatchPutMarshalable, commitOffsetKey},
		{"commit", opBatchCommit, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, kv := newHookedTestDB(t)
			kv.failOn(test.op, test.key)

			// A sequential put without a partition key is rejected
			_, err := d.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
				Key: "a", Value: []byte("v"), SequenceKeyDelta: []uint64{1},
			}}}, 0, 0, NoOpCallback)
			assert.ErrorIs(t, err, errInjected)
			assert.NotErrorIs(t, err, errs.ErrDBWriteRejected)
			assertCommitOffset(t, d, kv, -1)
		})
	}
}

func TestDBProcessWriteDeleteFailsWhenWriteFails(t *testing.T) {
	d, kv := newHookedTestDB(t)
	putStorageEntry(t, d.kv, "a", nil)
	kv.failOn(opBatchDelete, "a")

	_, err := d.ProcessWrite(&proto.WriteRequest{Deletes: []*proto.DeleteRequest{{Key: "a"}}}, 0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errInjected)
	assert.True(t, keyExists(t, d.kv, "a"))
}

func TestDBProcessWriteDeleteRangeFailsWhenStorageFails(t *testing.T) {
	for _, test := range []struct {
		name string
		op   string
		key  string
	}{
		{"scan", opBatchRangeScan, ""},
		{"value", opValue, "b"},
		{"close", opIteratorClose, ""},
		{"delete", opBatchDelete, "b"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, kv := newHookedTestDB(t)
			putStorageEntry(t, d.kv, "a", nil)
			putStorageEntry(t, d.kv, "b", nil)
			kv.failOn(test.op, test.key)

			_, err := d.ProcessWrite(&proto.WriteRequest{DeleteRanges: []*proto.DeleteRangeRequest{{
				StartInclusive: "a", EndExclusive: "c",
			}}}, 0, 0, NoOpCallback)
			assert.ErrorIs(t, err, errInjected)
			assert.True(t, keyExists(t, d.kv, "a"))
			assert.True(t, keyExists(t, d.kv, "b"))
		})
	}
}

func TestDBListFailsWhenScanFails(t *testing.T) {
	d, kv := newHookedTestDB(t)
	// A child that holds records it doesn't keep scans their values
	setLeftChildFilter(t, d)
	kv.failOn(opRangeScan, "")

	_, err := d.List(&proto.ListRequest{})
	assert.ErrorIs(t, err, errInjected)
}

func TestDBKeyPrefixIteratorFailsWhenScanFails(t *testing.T) {
	d, kv := newHookedTestDB(t)
	kv.failOn(opKeyPrefixIterator, "")

	_, err := d.KeyPrefixIterator("a", "")
	assert.ErrorIs(t, err, errInjected)
	_, err = d.ListPrefix("a", "")
	assert.ErrorIs(t, err, errInjected)
}

func TestDBUpdateTermFailsWhenWriteFails(t *testing.T) {
	for _, key := range []string{termKey, termOptionsKey} {
		t.Run(key, func(t *testing.T) {
			d, kv := newHookedTestDB(t)
			kv.failOn(opBatchPutMarshalable, key)

			err := d.UpdateTerm(5, TermOptions{NotificationsEnabled: true})
			assert.ErrorIs(t, err, errInjected)
			kv.failure.Store(nil)
			term, _, err := d.ReadTerm()
			require.NoError(t, err)
			assert.Equal(t, wal.InvalidTerm, term)
		})
	}
}

func TestDBUpdateTermFailsWhenMarshalFails(t *testing.T) {
	d, _ := newHookedTestDB(t)
	d.marshalJSON = failingMarshal[any]

	err := d.UpdateTerm(5, TermOptions{NotificationsEnabled: true})
	assert.ErrorIs(t, err, errInjected)
	term, _, err := d.ReadTerm()
	require.NoError(t, err)
	assert.Equal(t, wal.InvalidTerm, term)
}

func TestDBProcessWriteFailsWhenNotificationsMarshalFails(t *testing.T) {
	d, kv := newHookedTestDB(t)
	cacheNotifications(t, d)
	d.marshalNotifications = failingMarshal[*proto.NotificationBatch]

	_, err := d.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{Key: "a", Value: []byte("v")}}},
		0, 0, NoOpCallback)
	assert.ErrorIs(t, err, errInjected)
	assert.False(t, keyExists(t, kv, "a"))
}

func TestDBGetSequenceUpdatesFailsWhenScanFails(t *testing.T) {
	d, kv := newHookedTestDB(t)
	kv.failOn(opKeyRangeScanReverse, "")

	sw, err := d.GetSequenceUpdates("a")
	assert.ErrorIs(t, err, errInjected)
	assert.Nil(t, sw)
	assert.Empty(t, d.sequenceWaiterTracker.(*sequenceWaiterTracker).waiters)
}

func TestGetStorageEntryMetadataFailsWhenReleaseFails(t *testing.T) {
	for _, test := range []struct {
		name  string
		value []byte
	}{
		{"entry", marshalEntry(t, "v")},
		// The failure to release the read is a storage failure, which doesn't
		// reject the request as a notification record would
		{"corrupted-entry", []byte{0xff}},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, kv := newHookedTestDB(t)
			putRawKey(t, d.kv, "a", test.value)
			kv.failOn(opBatchGetClose, "a")
			batch := d.kv.NewWriteBatch()
			defer batch.Close()

			se, err := GetStorageEntryMetadata(batch, "a")
			assert.ErrorIs(t, err, errInjected)
			assert.Nil(t, se)
		})
	}
}

// assertCommitOffset asserts that the commit offset of the database d, over
// kv, is expected.
func assertCommitOffset(t *testing.T, d DB, kv *hookedKV, expected int64) {
	t.Helper()
	kv.failure.Store(nil)
	offset, err := d.ReadCommitOffset()
	require.NoError(t, err)
	assert.Equal(t, expected, offset)
}

// marshalEntry returns the stored bytes of a storage entry holding value.
func marshalEntry(t *testing.T, value string) []byte {
	t.Helper()
	b, err := (&proto.StorageEntry{Value: []byte(value)}).MarshalVT()
	require.NoError(t, err)
	return b
}

// newHookedTestDB returns a database over a hookedKV, which all its components
// read and write through, and whose notifications trimmer stays idle.
func newHookedTestDB(t *testing.T) (*db, *hookedKV) {
	t.Helper()
	pebbleFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, pebbleFactory.Close()) })
	kv := &hookedKV{}
	d, err := NewDB(constant.DefaultNamespace, 1, &hookedKVFactory{Factory: pebbleFactory, kv: kv},
		proto.KeySortingType_NATURAL, 12*maxNotificationTrimmingInterval, time.SystemClock)
	require.NoError(t, err)
	t.Cleanup(func() {
		kv.failure.Store(nil)
		assert.NoError(t, d.Close())
	})
	return d.(*db), kv
}

// errInjected is the failure that hookedKV injects.
var errInjected = errors.New("injected failure")

// The calls of hookedKV, and of the write batches, iterators and closers it
// returns, that a test can make fail.
const (
	opGet                 = "Get"
	opGetClose            = "Get.Close"
	opKeyRangeScan        = "KeyRangeScan"
	opKeyRangeScanReverse = "KeyRangeScanReverse"
	opKeyIteratorClose    = "KeyIterator.Close"
	opKeyPrefixIterator   = "KeyPrefixIterator"
	opRangeScan           = "RangeScan"
	opFlush               = "Flush"
	opLookup              = "Lookup"
	opValue               = "Value"
	opIteratorError       = "Error"
	opIteratorClose       = "Close"
	opBatchPut            = "Batch.Put"
	opBatchPutMarshalable = "Batch.PutMarshalable"
	opBatchDelete         = "Batch.Delete"
	opBatchDeleteRange    = "Batch.DeleteRange"
	opBatchGetClose       = "Batch.Get.Close"
	opBatchRangeScan      = "Batch.RangeScan"
	opBatchCommit         = "Batch.Commit"
	opBatchClose          = "Batch.Close"
)

// kvFailure makes the calls of op fail with err: the ones on key, or all of
// them if key is empty.
type kvFailure struct {
	op  string
	key string
	err error
}

// hookedKV wraps a KV, along with the write batches, iterators and closers it
// returns: a call fails with the failure that the test injects for it, after
// the call is made if it returns something to release. afterRangeScan runs
// once the next RangeScan created its iterator. scanBounds, if set, returns
// the bounds that KeyRangeScan and KeyRangeScanReverse scan instead.
type hookedKV struct {
	kvstore.KV
	afterRangeScan func()
	scanBounds     func(op, lowerBound, upperBound string) (string, string)
	failure        atomic.Pointer[kvFailure]
	failures       atomic.Int64
	recycleValues  atomic.Bool
}

// failOn makes the calls of op on key, or on any key if empty, fail with
// errInjected.
func (kv *hookedKV) failOn(op, key string) {
	kv.failWith(op, key, errInjected)
}

func (kv *hookedKV) failWith(op, key string, err error) {
	kv.failure.Store(&kvFailure{op: op, key: key, err: err})
}

// injected returns the failure of the call of op on key, or nil.
func (kv *hookedKV) injected(op, key string) error {
	if f := kv.failure.Load(); f != nil && f.op == op && (f.key == "" || f.key == key) {
		kv.failures.Add(1)
		return f.err
	}
	return nil
}

func (kv *hookedKV) NewWriteBatch() kvstore.WriteBatch {
	return &hookedWriteBatch{WriteBatch: kv.KV.NewWriteBatch(), kv: kv}
}

func (kv *hookedKV) Get(key string, comparisonType kvstore.ComparisonType, opts kvstore.IteratorOpts) (
	string, []byte, io.Closer, error) {
	if err := kv.injected(opGet, key); err != nil {
		return "", nil, nil, err
	}
	storedKey, value, closer, err := kv.KV.Get(key, comparisonType, opts)
	if err != nil {
		return storedKey, value, closer, err
	}
	return storedKey, value, &hookedCloser{Closer: closer, err: kv.injected(opGetClose, storedKey)}, nil
}

func (kv *hookedKV) KeyRangeScan(lowerBound, upperBound string, opts kvstore.IteratorOpts) (
	kvstore.KeyIterator, error) {
	if err := kv.injected(opKeyRangeScan, lowerBound); err != nil {
		return nil, err
	}
	if kv.scanBounds != nil {
		lowerBound, upperBound = kv.scanBounds(opKeyRangeScan, lowerBound, upperBound)
	}
	it, err := kv.KV.KeyRangeScan(lowerBound, upperBound, opts)
	if err != nil {
		return nil, err
	}
	return &hookedKeyIterator{KeyIterator: it, kv: kv}, nil
}

func (kv *hookedKV) KeyRangeScanReverse(lowerBound, upperBound string, opts kvstore.IteratorOpts) (
	kvstore.ReverseKeyIterator, error) {
	if err := kv.injected(opKeyRangeScanReverse, lowerBound); err != nil {
		return nil, err
	}
	if kv.scanBounds != nil {
		lowerBound, upperBound = kv.scanBounds(opKeyRangeScanReverse, lowerBound, upperBound)
	}
	it, err := kv.KV.KeyRangeScanReverse(lowerBound, upperBound, opts)
	if err != nil {
		return nil, err
	}
	return &hookedReverseKeyIterator{ReverseKeyIterator: it, kv: kv}, nil
}

func (kv *hookedKV) KeyPrefixIterator(prefix, end string) (kvstore.PrefixIterator, error) {
	if err := kv.injected(opKeyPrefixIterator, prefix); err != nil {
		return nil, err
	}
	it, err := kv.KV.KeyPrefixIterator(prefix, end)
	if err != nil {
		return nil, err
	}
	return &hookedPrefixIterator{PrefixIterator: it, kv: kv}, nil
}

func (kv *hookedKV) RangeScan(lowerBound, upperBound string, opts kvstore.IteratorOpts) (
	kvstore.KeyValueIterator, error) {
	if err := kv.injected(opRangeScan, lowerBound); err != nil {
		return nil, err
	}
	it, err := kv.KV.RangeScan(lowerBound, upperBound, opts)
	if hook := kv.afterRangeScan; hook != nil {
		kv.afterRangeScan = nil
		hook()
	}
	if err != nil {
		return nil, err
	}
	return &hookedKeyValueIterator{KeyValueIterator: it, kv: kv}, nil
}

func (kv *hookedKV) Seek(key string, comparisonType kvstore.ComparisonType) (kvstore.KeyValueIterator, error) {
	it, err := kv.KV.Seek(key, comparisonType)
	if err != nil {
		return nil, err
	}
	return &hookedKeyValueIterator{KeyValueIterator: it, kv: kv}, nil
}

func (kv *hookedKV) Flush() error {
	if err := kv.injected(opFlush, ""); err != nil {
		return err
	}
	return kv.KV.Flush()
}

// hookedWriteBatch is a write batch of hookedKV.
type hookedWriteBatch struct {
	kvstore.WriteBatch
	kv *hookedKV
}

func (b *hookedWriteBatch) Put(key string, value []byte) error {
	if err := b.kv.injected(opBatchPut, key); err != nil {
		return err
	}
	return b.WriteBatch.Put(key, value)
}

func (b *hookedWriteBatch) PutMarshalable(key string, m kvstore.ProtoMarshalable) error {
	if err := b.kv.injected(opBatchPutMarshalable, key); err != nil {
		return err
	}
	return b.WriteBatch.PutMarshalable(key, m)
}

func (b *hookedWriteBatch) Delete(key string) error {
	if err := b.kv.injected(opBatchDelete, key); err != nil {
		return err
	}
	return b.WriteBatch.Delete(key)
}

func (b *hookedWriteBatch) DeleteRange(lowerBound, upperBound string) error {
	if err := b.kv.injected(opBatchDeleteRange, lowerBound); err != nil {
		return err
	}
	return b.WriteBatch.DeleteRange(lowerBound, upperBound)
}

func (b *hookedWriteBatch) Get(key string) ([]byte, io.Closer, error) {
	value, closer, err := b.WriteBatch.Get(key)
	if err != nil {
		return value, closer, err
	}
	return value, &hookedCloser{Closer: closer, err: b.kv.injected(opBatchGetClose, key)}, nil
}

func (b *hookedWriteBatch) RangeScan(lowerBound, upperBound string) (kvstore.KeyValueIterator, error) {
	if err := b.kv.injected(opBatchRangeScan, lowerBound); err != nil {
		return nil, err
	}
	it, err := b.WriteBatch.RangeScan(lowerBound, upperBound)
	if err != nil {
		return nil, err
	}
	return &hookedKeyValueIterator{KeyValueIterator: it, kv: b.kv}, nil
}

func (b *hookedWriteBatch) Commit() error {
	if err := b.kv.injected(opBatchCommit, ""); err != nil {
		return err
	}
	return b.WriteBatch.Commit()
}

func (b *hookedWriteBatch) Close() error {
	err := b.WriteBatch.Close()
	if injected := b.kv.injected(opBatchClose, ""); injected != nil {
		return injected
	}
	return err
}

// hookedKeyIterator is a key iterator of hookedKV.
type hookedKeyIterator struct {
	kvstore.KeyIterator
	kv *hookedKV
}

func (it *hookedKeyIterator) Close() error {
	err := it.KeyIterator.Close()
	if injected := it.kv.injected(opKeyIteratorClose, ""); injected != nil {
		return injected
	}
	return err
}

// hookedReverseKeyIterator is a reverse key iterator of hookedKV.
type hookedReverseKeyIterator struct {
	kvstore.ReverseKeyIterator
	kv *hookedKV
}

func (it *hookedReverseKeyIterator) Close() error {
	err := it.ReverseKeyIterator.Close()
	if injected := it.kv.injected(opKeyIteratorClose, ""); injected != nil {
		return injected
	}
	return err
}

// hookedKeyValueIterator is an iterator of hookedKV.
type hookedKeyValueIterator struct {
	kvstore.KeyValueIterator
	kv       *hookedKV
	valueBuf []byte
}

func (it *hookedKeyValueIterator) Value() ([]byte, error) {
	if err := it.kv.injected(opValue, it.Key()); err != nil {
		return nil, err
	}
	value, err := it.KeyValueIterator.Value()
	if err != nil || !it.kv.recycleValues.Load() {
		return value, err
	}
	if cap(it.valueBuf) < len(value) {
		it.valueBuf = make([]byte, len(value))
	}
	it.valueBuf = it.valueBuf[:len(value)]
	copy(it.valueBuf, value)
	return it.valueBuf, nil
}

func (it *hookedKeyValueIterator) Next() bool {
	clear(it.valueBuf)
	return it.KeyValueIterator.Next()
}

func (it *hookedKeyValueIterator) Prev() bool {
	clear(it.valueBuf)
	return it.KeyValueIterator.Prev()
}

func (it *hookedKeyValueIterator) Error() error {
	if err := it.kv.injected(opIteratorError, ""); err != nil {
		return err
	}
	return it.KeyValueIterator.Error()
}

func (it *hookedKeyValueIterator) Close() error {
	err := it.KeyValueIterator.Close()
	if injected := it.kv.injected(opIteratorClose, ""); injected != nil {
		return injected
	}
	return err
}

// hookedPrefixIterator is a prefix iterator of hookedKV.
type hookedPrefixIterator struct {
	kvstore.PrefixIterator
	kv *hookedKV
}

func (it *hookedPrefixIterator) Lookup(key string) ([]byte, error) {
	if err := it.kv.injected(opLookup, key); err != nil {
		return nil, err
	}
	return it.PrefixIterator.Lookup(key)
}

// hookedCloser releases a read of hookedKV, and then fails with err, if set.
type hookedCloser struct {
	io.Closer
	err error
}

func (c *hookedCloser) Close() error {
	err := c.Closer.Close()
	if c.err != nil {
		return c.err
	}
	return err
}

// hookedKVFactory opens the KV of a database with the factory, wrapped in kv.
type hookedKVFactory struct {
	kvstore.Factory
	kv *hookedKV
}

func (f *hookedKVFactory) NewKV(namespace string, shardId int64, keySorting proto.KeySortingType) (kvstore.KV, error) {
	kv, err := f.Factory.NewKV(namespace, shardId, keySorting)
	if err != nil {
		return nil, err
	}
	f.kv.KV = kv
	return f.kv, nil
}

func failingMarshal[T any](T) ([]byte, error) {
	return nil, errInjected
}

// goldenEntry is an entry that the shards of the golden databases apply: a
// control request or a write request, after which the database is flushed if
// flush is set.
type goldenEntry struct {
	control *proto.ControlRequest
	write   *proto.WriteRequest
	flush   bool
}

// goldenEntries returns the entries of the golden databases, in the order of
// their offsets. The last two are left to the last flush, whose table
// shadows records of the earlier ones: an overwrite of "/a", the deletion of
// "/a/b", and the deletion of a range of more keys than are deleted one by one.
func goldenEntries() []goldenEntry {
	put := func(key, value string) *proto.PutRequest {
		return &proto.PutRequest{Key: key, Value: []byte(value)}
	}
	ranged := make([]*proto.PutRequest, DeleteRangeThreshold+1)
	for i := range ranged {
		ranged[i] = put(fmt.Sprintf("/range/%03d", i), fmt.Sprintf("range-%d", i))
	}
	return []goldenEntry{
		{control: &proto.ControlRequest{Value: &proto.ControlRequest_FeatureEnable{
			FeatureEnable: &proto.FeatureEnableRequest{Features: feature.SupportedFeatures()},
		}}},
		{write: &proto.WriteRequest{Puts: []*proto.PutRequest{
			put("/a", "a-1"),
			put("/a/b", "a/b"),
			{Key: "/a/b/c", Value: []byte("a/b/c"), PartitionKey: pb.String("p"), ClientIdentity: pb.String("client")},
			put("/a//", "a//"),
			put("b", "b"),
			// Not valid UTF-8: a key can be any bytes
			put("/\x80", "invalid"),
			{Key: "/seq", Value: []byte("seq"), PartitionKey: pb.String("p"), SequenceKeyDelta: []uint64{1}},
		}}, flush: true},
		{write: &proto.WriteRequest{Puts: ranged}, flush: true},
		{write: &proto.WriteRequest{
			Puts:         []*proto.PutRequest{put("/a", "a-2")},
			Deletes:      []*proto.DeleteRequest{{Key: "/a/b"}},
			DeleteRanges: []*proto.DeleteRangeRequest{{StartInclusive: "/range/", EndExclusive: "/range/~"}},
		}},
		{write: &proto.WriteRequest{Puts: []*proto.PutRequest{put("/c", "c")}}},
	}
}

// checkGoldenDatabases checks the records of the databases in dir, the
// namespace of the golden databases, against the committed lists, and the
// committed databases against them too.
func checkGoldenDatabases(t *testing.T, dir string) {
	t.Helper()
	committedDir := filepath.Join("testdata", constant.DefaultNamespace)
	if *updateGolden {
		require.NoError(t, os.RemoveAll(committedDir))
		require.NoError(t, os.CopyFS(committedDir, os.DirFS(dir)))
	}
	for shard, golden := range goldenShards {
		name := fmt.Sprintf("shard-%d", shard)
		records := listRecords(t, filepath.Join(dir, name), golden.encoder)
		list := filepath.Join("testdata", name+".records")
		if *updateGolden {
			require.NoError(t, os.WriteFile(list, []byte(records), 0o600))
		}
		committed, err := os.ReadFile(list)
		require.NoError(t, err)
		assert.Equal(t, string(committed), records, "regenerate with -update")
		assert.Equal(t, string(committed), listRecords(t, filepath.Join(committedDir, name), golden.encoder))
	}
}

// listRecords lists the records of the database in dir as Pebble reads them,
// from a copy, so that opening it changes nothing in dir: a line per record,
// with its key as stored, its key as encoder decodes it, and its value, in
// hexadecimal.
func listRecords(t *testing.T, dir string, encoder compare.Encoder) string {
	t.Helper()
	cp := t.TempDir()
	require.NoError(t, os.CopyFS(cp, os.DirFS(dir)))
	db, err := pebble.Open(cp, &pebble.Options{ReadOnly: true})
	require.NoError(t, err)
	it, err := db.NewIter(nil)
	require.NoError(t, err)
	var records strings.Builder
	for valid := it.First(); valid; valid = it.Next() {
		fmt.Fprintf(&records, "%x %x %x\n", it.Key(), encoder.Decode(it.Key()), it.Value())
	}
	require.NoError(t, it.Close())
	require.NoError(t, db.Close())
	return records.String()
}
