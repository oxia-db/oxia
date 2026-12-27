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

package follow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oxia-db/oxia/oxiad/common/errs"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/multierr"
	"google.golang.org/protobuf/encoding/protojson"
	pb "google.golang.org/protobuf/proto"

	"github.com/oxia-db/oxia/oxiad/dataserver/option"

	"github.com/oxia-db/oxia/common/rpc"
	constant2 "github.com/oxia-db/oxia/oxiad/dataserver/constant"
	"github.com/oxia-db/oxia/oxiad/dataserver/controller/lead"
	"github.com/oxia-db/oxia/oxiad/dataserver/database"
	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"

	"github.com/oxia-db/oxia/oxiad/dataserver/wal"

	"github.com/oxia-db/oxia/common/concurrent"
	"github.com/oxia-db/oxia/common/constant"
	time2 "github.com/oxia-db/oxia/common/time"
	"github.com/oxia-db/oxia/oxiad/common/logging"

	"github.com/oxia-db/oxia/common/proto"
)

func init() {
	logging.ConfigureLogger()
}

func newTestWalFactory(t *testing.T) wal.Factory {
	t.Helper()

	return wal.NewWalFactory(&wal.FactoryOptions{
		BaseWalDir:  t.TempDir(),
		SegmentSize: 128 * 1024,
	})
}

func TestFollower(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())

	fenceRes, err := fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.Equal(t, constant2.InvalidEntryId, fenceRes.HeadEntryId)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	truncateResp, err := fc.Truncate(&proto.TruncateRequest{
		Term: 1,
		HeadEntryId: &proto.EntryId{
			Term:   1,
			Offset: 0,
		},
	})
	assert.NoError(t, err)
	assert.EqualValues(t, 1, truncateResp.HeadEntryId.Term)
	assert.Equal(t, wal.InvalidOffset, truncateResp.HeadEntryId.Offset)

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())

	stream := rpc.NewMockServerReplicateStream()

	wg := concurrent.NewWaitGroup(1)

	go func() {
		_ = fc.AppendEntries(stream, 1)
		stream.Cancel()
		wg.Done()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))

	// Wait for response
	response := stream.GetResponse()

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())

	assert.EqualValues(t, 0, response.Offset)

	// Write next entry
	stream.AddRequest(createAddRequest(t, 1, 1, map[string]string{"a": "4", "b": "5"}, wal.InvalidOffset))

	// Wait for response
	response = stream.GetResponse()
	assert.EqualValues(t, 1, response.Offset)

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	// close follower
	assert.NoError(t, fc.Close())

	// new term to test if we can continue replicate messages
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 2})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 2, fc.Term())
	truncateResp, err = fc.Truncate(&proto.TruncateRequest{
		Term: 2,
		HeadEntryId: &proto.EntryId{
			Term:   1,
			Offset: 0,
		},
	})
	assert.NoError(t, err)
	assert.EqualValues(t, 2, truncateResp.HeadEntryId.Term)

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	stream = rpc.NewMockServerReplicateStream()
	wg2 := concurrent.NewWaitGroup(1)
	go func() {
		err := fc.AppendEntries(stream, 2)
		assert.ErrorIs(t, err, context.Canceled)
		stream.Cancel()
		wg2.Done()
	}()
	stream.AddRequest(createAddRequest(t, 2, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))
	// Wait for response
	response = stream.GetResponse()
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 0, response.Offset)
	// Write next entry
	stream.AddRequest(createAddRequest(t, 2, 1, map[string]string{"a": "4", "b": "5"}, wal.InvalidOffset))

	// Wait for response
	response = stream.GetResponse()
	assert.EqualValues(t, 1, response.Offset)

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 2, fc.Term())

	stream.AddRequest(createAddRequest(t, 2, 2, map[string]string{"a": "4", "b": "5"}, wal.InvalidOffset))
	response = stream.GetResponse()
	assert.EqualValues(t, 2, response.Offset)
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 2, fc.Term())

	// Double-check the values in the DB
	// Keys are not there because they were not part of the commit offset
	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "a",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, dbRes.Status)

	dbRes, err = fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "b",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, dbRes.Status)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())

	_ = wg2.Wait(context.Background())
}

func TestReadingUpToCommitOffset(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	_, err = fc.Truncate(&proto.TruncateRequest{
		Term: 1,
		HeadEntryId: &proto.EntryId{
			Term:   0,
			Offset: wal.InvalidOffset,
		},
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))

	stream.AddRequest(createAddRequest(t, 1, 1, map[string]string{"a": "2", "b": "3"},
		// Commit offset points to previous entry
		0))

	// Wait for acks
	r1 := stream.GetResponse()

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())

	assert.EqualValues(t, 0, r1.Offset)

	r2 := stream.GetResponse()

	assert.EqualValues(t, 1, r2.Offset)

	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 0
	}, 10*time.Second, 10*time.Millisecond)

	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "a",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("0"), dbRes.Value)

	dbRes, err = fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "b",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("1"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_RestoreCommitOffset(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	db, err := database.NewDB(constant.DefaultNamespace, shardId, kvFactory, proto.KeySortingType_HIERARCHICAL, 1*time.Hour, time2.SystemClock)
	assert.NoError(t, err)
	_, err = db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:   "xx",
		Value: []byte(""),
	}}}, 9, 0, database.NoOpCallback)
	assert.NoError(t, err)

	assert.NoError(t, db.UpdateTerm(6, database.TermOptions{}))
	assert.NoError(t, db.Close())

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 6, fc.Term())
	assert.EqualValues(t, 9, fc.CommitOffset())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// If a follower receives a commit offset from the leader that is ahead
// of the current follower head offset, it needs to advance the commit
// offset only up to the current head.
func TestFollower_AdvanceCommitOffsetToHead(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, 10))

	// Wait for acks
	r1 := stream.GetResponse()

	assert.EqualValues(t, 0, r1.Offset)

	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 0
	}, 10*time.Second, 10*time.Millisecond)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_NewTerm(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	// We cannot fence with earlier term
	fr, err := fc.NewTerm(&proto.NewTermRequest{Term: 0})
	assert.Nil(t, fr)
	assert.Equal(t, constant.ErrInvalidTerm, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	// A fence with same term needs to be accepted
	fr, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NotNil(t, fr)
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	// Higher term will work
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 3})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 3, fc.Term())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_DuplicateNewTermInFollowerState(t *testing.T) {
	var shardId int64 = 5
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, 10))

	// Wait for acks
	r1 := stream.GetResponse()

	assert.EqualValues(t, 0, r1.Offset)

	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 0
	}, 10*time.Second, 10*time.Millisecond)

	r, err := fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.NotNil(t, r)
	assert.EqualValues(t, r1.Offset, r.HeadEntryId.Offset)
	assert.EqualValues(t, 1, r.HeadEntryId.Term)

	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 1, map[string]string{"a": "1", "b": "2"}, 11))

	// Wait for acks
	r2 := stream.GetResponse()

	assert.EqualValues(t, 1, r2.Offset)

	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 1
	}, 10*time.Second, 10*time.Millisecond)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// After a leader reconnection, the entries are resent from the last ack
// position known to the leader. The follower might already have them and
// must still ack them, otherwise the leader would not make progress.
func TestFollower_DuplicateEntryAckAfterReconnect(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)

	stream := rpc.NewMockServerReplicateStream()
	wg := concurrent.NewWaitGroup(1)
	go func() {
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		wg.Done()
	}()

	for i := int64(0); i < 10; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"a": "0"}, wal.InvalidOffset))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}

	// Simulate a leader reconnection: the acks were lost, so all the entries
	// are resent, followed by new entries
	stream.Cancel()
	assert.NoError(t, wg.Wait(context.Background()))

	stream = rpc.NewMockServerReplicateStream()
	wg = concurrent.NewWaitGroup(1)
	go func() {
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		wg.Done()
	}()

	for i := int64(0); i < 10; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"a": "0"}, wal.InvalidOffset))
	}
	for i := int64(0); i < 10; i++ {
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}

	stream.AddRequest(createAddRequest(t, 1, 10, map[string]string{"a": "1"}, wal.InvalidOffset))
	assert.EqualValues(t, 10, stream.GetResponse().Offset)

	stream.Cancel()
	assert.NoError(t, wg.Wait(context.Background()))

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// syncerOnlySendStream fails the test if an ack is sent from any goroutine
// other than the syncer: gRPC streams do not support concurrent Send() calls,
// so the syncer must be the only goroutine sending on the stream.
type syncerOnlySendStream struct {
	*rpc.MockServerReplicateStream
	t *testing.T
}

func (s *syncerOnlySendStream) Send(ack *proto.Ack) error {
	buf := make([]byte, 16*1024)
	stack := string(buf[:runtime.Stack(buf, false)])
	if !strings.Contains(stack, "bgSyncer") {
		s.t.Errorf("ack for offset %d was not sent from the syncer goroutine:\n%s", ack.Offset, stack)
	}
	return s.MockServerReplicateStream.Send(ack)
}

func TestFollower_DuplicateEntryAckConcurrentAppends(t *testing.T) {
	const numEntries = int64(100)

	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)

	stream := rpc.NewMockServerReplicateStream()
	wg := concurrent.NewWaitGroup(1)
	go func() {
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		wg.Done()
	}()

	for i := int64(0); i < numEntries; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"a": "0"}, wal.InvalidOffset))
	}
	for i := int64(0); i < numEntries; i++ {
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}

	// Simulate a leader reconnection
	stream.Cancel()
	assert.NoError(t, wg.Wait(context.Background()))

	stream2 := &syncerOnlySendStream{MockServerReplicateStream: rpc.NewMockServerReplicateStream(), t: t}
	wg = concurrent.NewWaitGroup(1)
	go func() {
		assert.ErrorIs(t, fc.AppendEntries(stream2, 1), context.Canceled)
		wg.Done()
	}()

	// Resend all the entries (duplicates) immediately followed by new ones,
	// while concurrently consuming the acks
	go func() {
		for i := int64(0); i < 2*numEntries; i++ {
			stream2.AddRequest(createAddRequest(t, 1, i, map[string]string{"a": "0"}, wal.InvalidOffset))
		}
	}()

	// Every entry is acked exactly once and in order: first the duplicates,
	// then the newly appended entries
	for i := int64(0); i < 2*numEntries; i++ {
		assert.EqualValues(t, i, stream2.GetResponse().Offset)
	}

	stream2.Cancel()
	assert.NoError(t, wg.Wait(context.Background()))

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// If a node is restarted, it might get the truncate request
// when it's in the `NotMember` state. That is ok, provided
// the request comes in the same term that the follower
// currently has.
func TestFollower_TruncateAfterRestart(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	// Follower needs to be in "Fenced" state to receive a Truncate request
	tr, err := fc.Truncate(&proto.TruncateRequest{
		Term: 1,
		HeadEntryId: &proto.EntryId{
			Term:   0,
			Offset: 0,
		},
	})

	assert.Equal(t, constant.ErrInvalidStatus, err)
	assert.Nil(t, tr)
	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())

	_, err = fc.NewTerm(&proto.NewTermRequest{
		Shard: shardId,
		Term:  2,
	})
	assert.NoError(t, err)
	fc.Close()

	// Restart
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())

	tr, err = fc.Truncate(&proto.TruncateRequest{
		Term: 2,
		HeadEntryId: &proto.EntryId{
			Term:   -1,
			Offset: -1,
		},
	})

	assert.NoError(t, err)
	assertProtoEqual(t, &proto.EntryId{Term: 2, Offset: -1}, tr.HeadEntryId)
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_PersistentTerm(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{
		BaseWalDir: t.TempDir(),
	})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())
	assert.Equal(t, wal.InvalidTerm, fc.Term())

	fenceRes, err := fc.NewTerm(&proto.NewTermRequest{Term: 4})
	assert.NoError(t, err)
	assert.Equal(t, constant2.InvalidEntryId, fenceRes.HeadEntryId)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 4, fc.Term())

	assert.NoError(t, fc.Close())

	// Reopen and verify term
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 4, fc.Term())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_CommitOffsetLastEntry(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, 0))

	// Wait for acks
	r1 := stream.GetResponse()

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())

	assert.EqualValues(t, 0, r1.Offset)

	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 0
	}, 10*time.Second, 10*time.Millisecond)

	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "a",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("0"), dbRes.Value)

	dbRes, err = fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "b",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("1"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollowerController_RejectEntriesWithDifferentTerm(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)

	db, err := database.NewDB(constant.DefaultNamespace, shardId, kvFactory, proto.KeySortingType_HIERARCHICAL, 1*time.Hour, time2.SystemClock)
	assert.NoError(t, err)
	// Force a new term in the DB before opening
	assert.NoError(t, db.UpdateTerm(5, database.TermOptions{}))
	assert.NoError(t, db.Close())

	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())

	stream := rpc.NewMockServerReplicateStream()
	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "1", "b": "1"}, wal.InvalidOffset))

	// Follower will reject the entry because it's from an earlier term. The streams don't carry their term, so that
	// the follower checks the term of each entry.
	err = fc.AppendEntries(stream, constant.I64NegativeOne)
	assert.Error(t, err)
	assert.Equal(t, constant.ErrInvalidTerm, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())
	stream.Cancel()

	stream = rpc.NewMockServerReplicateStream()
	// If we send an entry of same term, it will be accepted
	stream.AddRequest(createAddRequest(t, 5, 0, map[string]string{"a": "2", "b": "2"}, wal.InvalidOffset))

	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, constant.I64NegativeOne), context.Canceled)
		stream.Cancel()
	}()

	// Wait for acks
	r1 := stream.GetResponse()

	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 0, r1.Offset)
	assert.NoError(t, fc.Close())

	// A higher term will also be rejected
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	stream = rpc.NewMockServerReplicateStream()
	stream.AddRequest(createAddRequest(t, 6, 0, map[string]string{"a": "2", "b": "2"}, wal.InvalidOffset))
	err = fc.AppendEntries(stream, constant.I64NegativeOne)
	stream.Cancel()
	assert.Equal(t, constant.ErrInvalidTerm, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_RejectTruncateInvalidTerm(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())

	fenceRes, err := fc.NewTerm(&proto.NewTermRequest{Term: 5})
	assert.NoError(t, err)
	assert.Equal(t, constant2.InvalidEntryId, fenceRes.HeadEntryId)

	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())

	// Lower term should be rejected
	truncateResp, err := fc.Truncate(&proto.TruncateRequest{
		Term: 4,
		HeadEntryId: &proto.EntryId{
			Term:   1,
			Offset: 0,
		},
	})
	assert.Nil(t, truncateResp)
	assert.Equal(t, constant.ErrInvalidTerm, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())

	// Truncate with higher term should also fail
	truncateResp, err = fc.Truncate(&proto.TruncateRequest{
		Term: 6,
		HeadEntryId: &proto.EntryId{
			Term:   1,
			Offset: 0,
		},
	})
	assert.Nil(t, truncateResp)
	assert.Equal(t, constant.ErrInvalidTerm, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func prepareTestDb(t *testing.T, term int64) kvstore.Snapshot {
	t.Helper()

	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	db, err := database.NewDB(constant.DefaultNamespace, 0, kvFactory, proto.KeySortingType_HIERARCHICAL, 1*time.Hour, time2.SystemClock)
	assert.NoError(t, err)

	for i := 0; i < 100; i++ {
		_, err := db.ProcessWrite(&proto.WriteRequest{
			Puts: []*proto.PutRequest{{
				Key:   fmt.Sprintf("key-%d", i),
				Value: []byte(fmt.Sprintf("value-%d", i)),
			}},
		}, int64(i), 0, database.NoOpCallback)
		assert.NoError(t, err)
	}
	assert.NoError(t, db.UpdateTerm(term, database.TermOptions{}))

	snapshot, err := db.Snapshot()
	assert.NoError(t, err)

	// The snapshot is a checkpoint in its own directory: it outlives the database
	assert.NoError(t, db.Close())
	assert.NoError(t, kvFactory.Close())

	return snapshot
}

func TestFollower_HandleSnapshot(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		assert.NoError(t, fc.AppendEntries(stream, 1))
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, 0))

	// Wait for acks
	r1 := stream.GetResponse()
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 0, r1.Offset)
	close(stream.Requests)

	// Load snapshot into follower
	snapshot := prepareTestDb(t, 1)

	snapshotStream := rpc.NewMockServerSendSnapshotStream()
	wg := sync.WaitGroup{}
	wg.Go(func() {
		err := fc.InstallSnapshot(snapshotStream)
		assert.NoError(t, err)
	})

	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		assert.NoError(t, err)
		content := chunk.Content()
		snapshotStream.AddChunk(&proto.SnapshotChunk{
			Term:       1,
			Name:       chunk.Name(),
			Content:    content,
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}

	close(snapshotStream.Chunks)

	// Wait for follower to fully load the snapshot
	wg.Wait()

	statusRes, err := fc.(*followerController).GetStatus(&proto.GetStatusRequest{
		Shard: shardId,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FOLLOWER, statusRes.Status)
	assert.EqualValues(t, 1, statusRes.Term)
	assert.EqualValues(t, 99, statusRes.HeadOffset)
	assert.EqualValues(t, 99, statusRes.CommitOffset)

	// At this point the content of the follower should only include the
	// data from the snapshot and any existing data should be gone

	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "a",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, dbRes.Status)
	assert.Nil(t, dbRes.Value)

	dbRes, err = fc.(*followerController).db.Get(&proto.GetRequest{
		Key:          "b",
		IncludeValue: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_KEY_NOT_FOUND, dbRes.Status)
	assert.Nil(t, dbRes.Value)

	for i := 0; i < 100; i++ {
		dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
			Key:          fmt.Sprintf("key-%d", i),
			IncludeValue: true,
		})
		assert.NoError(t, err)
		assert.Equal(t, proto.Status_OK, dbRes.Status)
		assert.Equal(t, []byte(fmt.Sprintf("value-%d", i)), dbRes.Value)
	}

	assert.Equal(t, wal.InvalidOffset, fc.(*followerController).wal.LastOffset())

	assert.NoError(t, fc.Close())

	// Re-Open the follower controller
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	statusRes, err = fc.(*followerController).GetStatus(&proto.GetStatusRequest{
		Shard: shardId,
	})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, statusRes.Status)
	assert.EqualValues(t, 1, statusRes.Term)
	assert.EqualValues(t, 99, statusRes.HeadOffset)
	assert.EqualValues(t, 99, statusRes.CommitOffset)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// TestFollower_SnapshotRecoveryFromNotMember verifies that when a follower
// has its data cleaned up (status=NOT_MEMBER, term=-1) and the leader
// sends a snapshot without a preceding NewTerm, the follower transitions
// to FOLLOWER after the snapshot so that subsequent AppendEntries succeed.
func TestFollower_SnapshotRecoveryFromNotMember(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	// Fresh follower: NOT_MEMBER, term=-1
	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())
	assert.EqualValues(t, wal.InvalidTerm, fc.Term())

	// Simulate leader sending a snapshot directly (no NewTerm first).
	// This happens when the leader's FollowerCursor retries after the
	// follower restarted with clean data.
	snapshot := prepareTestDb(t, 5)

	snapshotStream := rpc.NewMockServerSendSnapshotStream()
	wg := sync.WaitGroup{}
	wg.Go(func() {
		err := fc.InstallSnapshot(snapshotStream)
		assert.NoError(t, err)
	})

	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		assert.NoError(t, err)
		content := chunk.Content()
		snapshotStream.AddChunk(&proto.SnapshotChunk{
			Term:       5,
			Name:       chunk.Name(),
			Content:    content,
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	close(snapshotStream.Chunks)
	wg.Wait()

	// After snapshot install, status must be FOLLOWER (not NOT_MEMBER).
	// The snapshot provides a clean state — no truncation needed — so
	// the node is ready for replication immediately.
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 5, fc.Term())
	assert.EqualValues(t, 99, fc.CommitOffset())

	// Verify the snapshot data is present
	for i := 0; i < 100; i++ {
		dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
			Key:          fmt.Sprintf("key-%d", i),
			IncludeValue: true,
		})
		assert.NoError(t, err)
		assert.Equal(t, proto.Status_OK, dbRes.Status)
	}

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// sendSnapshot adds all the chunks of the snapshot to the stream, in the given
// term, and ends the stream.
func sendSnapshot(t *testing.T, stream *rpc.MockServerSendSnapshotStream, snapshot kvstore.Snapshot, term int64) {
	t.Helper()
	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		require.NoError(t, err)
		stream.AddChunk(&proto.SnapshotChunk{
			Term:       term,
			Name:       chunk.Name(),
			Content:    chunk.Content(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	close(stream.Chunks)
}

// A follower seeded from a snapshot has an empty wal, while its database holds
// the entries up to the snapshot's commit offset. Fenced with a new term, it
// must report them, so that an election doesn't take it for a follower without
// any data.
func TestFollower_NewTermAfterSnapshot(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory,
		kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	stream := rpc.NewMockServerSendSnapshotStream()
	sendSnapshot(t, stream, prepareTestDb(t, 1), 1)
	require.NoError(t, fc.InstallSnapshot(stream))

	res, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	assertProtoEqual(t, &proto.EntryId{Term: wal.InvalidTerm, Offset: 99}, res.HeadEntryId)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// abortedSnapshotStream delivers the first chunk of a snapshot, then fails once
// aborted, like a stream that the leader closes when it gets fenced.
type abortedSnapshotStream struct {
	*rpc.MockServerSendSnapshotStream
	firstChunk *proto.SnapshotChunk
	abort      chan struct{}
}

func (s *abortedSnapshotStream) Recv() (*proto.SnapshotChunk, error) {
	if chunk := s.firstChunk; chunk != nil {
		s.firstChunk = nil
		return chunk, nil
	}
	<-s.abort
	return nil, context.Canceled
}

// The installation of a snapshot clears the wal of the follower and closes its
// database: the follower must stop reporting the entries that it had while it
// installs the snapshot. When the installation fails, it has lost the ones of
// the wal, and still has the ones of the database.
func TestFollower_FailedSnapshotInstall(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory,
		kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	stream := rpc.NewMockServerSendSnapshotStream()
	sendSnapshot(t, stream, prepareTestDb(t, 1), 1)
	require.NoError(t, fc.InstallSnapshot(stream))
	replicateStream, closeStream := openStream(t, fc)
	replicateStream.AddRequest(createAddRequest(t, 1, 100, map[string]string{"a": "0"}, 99))
	replicateStream.AddRequest(createAddRequest(t, 1, 101, map[string]string{"a": "1"}, 100))
	assert.Eventually(t, func() bool {
		status, err := fc.GetStatus(&proto.GetStatusRequest{Shard: shardId})
		return err == nil && status.HeadOffset == 101 && status.CommitOffset == 100
	}, 10*time.Second, 10*time.Millisecond, "the follower appends both entries, and applies the first one")
	closeStream()

	snapshot := prepareTestDb(t, 1)
	chunk, err := snapshot.Chunk()
	require.NoError(t, err)
	abortedStream := &abortedSnapshotStream{
		MockServerSendSnapshotStream: rpc.NewMockServerSendSnapshotStream(),
		firstChunk: &proto.SnapshotChunk{
			Term:       1,
			Name:       chunk.Name(),
			Content:    chunk.Content(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		},
		abort: make(chan struct{}),
	}
	installErr := make(chan error, 1)
	go func() { installErr <- fc.InstallSnapshot(abortedStream) }()
	assert.Eventually(t, func() bool {
		status, err := fc.GetStatus(&proto.GetStatusRequest{Shard: shardId})
		return err == nil && status.HeadOffset == wal.InvalidOffset && status.CommitOffset == wal.InvalidOffset
	}, 10*time.Second, 10*time.Millisecond, "the follower reports the entries that it is replacing")
	close(abortedStream.abort)
	assert.Error(t, <-installErr)

	status, err := fc.GetStatus(&proto.GetStatusRequest{Shard: shardId})
	require.NoError(t, err)
	assert.EqualValues(t, 100, status.HeadOffset)
	assert.EqualValues(t, 100, status.CommitOffset)
	assert.Equal(t, "value-99", readValue(t, fc, "key-99"))
	assert.Equal(t, "0", readValue(t, fc, "a"))

	res, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	assertProtoEqual(t, &proto.EntryId{Term: wal.InvalidTerm, Offset: 100}, res.HeadEntryId)

	assert.NoError(t, snapshot.Close())
	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_DisconnectLeader(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stream := rpc.NewMockServerReplicateStream()

	go func() {
		// cancelled due to NewTerm(2) below which closes the logSynchronizer
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	assert.Eventually(t, closeChanIsNotNil(fc), 10*time.Second, 10*time.Millisecond)

	// When we fence again, the leader should have been cutoff
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 2})
	assert.NoError(t, err)

	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 2), context.Canceled)
		stream.Cancel()
	}()

	assert.Eventually(t, closeChanIsNotNil(fc), 10*time.Second, 10*time.Millisecond)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_DupEntries(t *testing.T) {
	var shardId int64
	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))

	// Wait for the entry to be synced and acked, so that the duplicate below
	// is at or below the synced offset and gets re-acknowledged immediately.
	// (A duplicate that is not yet synced is only acked after its sync round:
	// see TestLogSynchronizer_DuplicateAckOnlySynced.)
	r1 := stream.GetResponse()
	assert.EqualValues(t, 0, r1.Offset)

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))
	r2 := stream.GetResponse()
	assert.EqualValues(t, 0, r2.Offset)

	// Write next entry
	stream.AddRequest(createAddRequest(t, 1, 1, map[string]string{"a": "4", "b": "5"}, wal.InvalidOffset))
	r3 := stream.GetResponse()
	assert.EqualValues(t, 1, r3.Offset)

	// Go back with older offset
	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "4", "b": "5"}, wal.InvalidOffset))
	r4 := stream.GetResponse()
	assert.EqualValues(t, 0, r4.Offset)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// A partition can drop the packets that close the stream of the leader, so the follower keeps a dead stream. The
// leader that reconnects within its term must replace it, instead of waiting for the follower to notice that it died.
func TestFollowerControllerAppendEntriesReplacesStaleStream(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stale := rpc.NewMockServerReplicateStream()
	staleDone := make(chan error, 1)
	go func() {
		staleDone <- fc.AppendEntries(stale, 1)
		stale.Cancel() // returning from the handler cancels the stream, as gRPC does
	}()
	assert.Eventually(t, closeChanIsNotNil(fc), 10*time.Second, 10*time.Millisecond)

	reconnected := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(reconnected, 1), context.Canceled)
		reconnected.Cancel()
	}()

	// The stale stream is cut off, and the new one serves the leader
	assert.ErrorIs(t, <-staleDone, context.Canceled)
	reconnected.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0"}, wal.InvalidOffset))
	assert.EqualValues(t, 0, reconnected.GetResponse().Offset)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// A deposed leader that still reaches the follower keeps reconnecting in its old term, and a leader that doesn't
// send its term can't be told from it: neither cuts off the stream of the leader of the current term.
func TestFollowerControllerAppendEntriesKeepsStreamOfCurrentTerm(t *testing.T) {
	for _, test := range []struct {
		name       string
		streamTerm int64
		err        error
	}{
		{"old-term", 1, constant.ErrInvalidTerm},
		{"no-term", constant.I64NegativeOne, constant.ErrResourceConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			var shardId int64
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			walFactory := newTestWalFactory(t)

			fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory,
				kvFactory, nil)
			require.NoError(t, err)
			_, err = fc.NewTerm(&proto.NewTermRequest{Term: 2})
			require.NoError(t, err)

			current := rpc.NewMockServerReplicateStream()
			currentDone := make(chan error, 1)
			go func() {
				currentDone <- fc.AppendEntries(current, 2)
				current.Cancel()
			}()
			require.Eventually(t, closeChanIsNotNil(fc), 10*time.Second, 10*time.Millisecond)

			stale := rpc.NewMockServerReplicateStream()
			stale.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "stale"}, wal.InvalidOffset))
			assert.ErrorIs(t, fc.AppendEntries(stale, test.streamTerm), test.err)
			stale.Cancel()

			current.AddRequest(createAddRequest(t, 2, 0, map[string]string{"a": "0"}, wal.InvalidOffset))
			select {
			case ack := <-current.Responses:
				assert.EqualValues(t, 0, ack.Offset)
			case err := <-currentDone:
				require.FailNow(t, "the stream of the current leader was cut off", "error: %v", err)
			}

			assert.NoError(t, fc.Close())
			assert.ErrorIs(t, <-currentDone, context.Canceled)
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

// A fresh follower (empty wal and db) whose first entries were lost in
// transit receives its first append at a non-zero offset: the append must be
// rejected and the stream must fail, so that the leader reconnects and
// resends from the beginning. Accepting the gap would let the follower ack
// entries it does not have, and the leader would count those acks towards the
// commit quorum.
func TestFollower_RejectGapOnEmptyWal(t *testing.T) {
	var shardId int64
	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stream1 := rpc.NewMockServerReplicateStream()
	errCh := make(chan error, 1)
	go func() {
		errCh <- fc.AppendEntries(stream1, 1)
		stream1.Cancel()
	}()

	// First-ever entry arrives at offset 5: entries 0..4 were lost
	stream1.AddRequest(createAddRequest(t, 1, 5, map[string]string{"a": "0"}, wal.InvalidOffset))
	assert.ErrorIs(t, <-errCh, errs.ErrInvalidArgument)

	// The leader reconnects and resends from the beginning: the follower
	// accepts and acks the contiguous entries
	stream2 := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream2, 1), context.Canceled)
		stream2.Cancel()
	}()

	stream2.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0"}, wal.InvalidOffset))
	r1 := stream2.GetResponse()
	assert.EqualValues(t, 0, r1.Offset)

	stream2.AddRequest(createAddRequest(t, 1, 1, map[string]string{"a": "1"}, wal.InvalidOffset))
	r2 := stream2.GetResponse()
	assert.EqualValues(t, 1, r2.Offset)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollowerController_DeleteShard(t *testing.T) {
	var shardId int64
	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 1})

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))

	// Wait for responses
	r1 := stream.GetResponse()
	assert.EqualValues(t, 0, r1.Offset)

	_, err := fc.Delete(&proto.DeleteShardRequest{
		Namespace: constant.DefaultNamespace,
		Shard:     shardId,
		Term:      1,
	})

	assert.NoError(t, err)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollowerController_DeleteShard_WrongTerm(t *testing.T) {
	var shardId int64
	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 2})

	_, err := fc.Delete(&proto.DeleteShardRequest{
		Namespace: constant.DefaultNamespace,
		Shard:     shardId,
		Term:      1,
	})

	assert.ErrorIs(t, err, constant.ErrInvalidTerm)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollowerController_Closed(t *testing.T) {
	var shard int64 = 1

	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shard, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	assert.EqualValues(t, wal.InvalidTerm, fc.Term())
	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())

	assert.NoError(t, fc.Close())

	res, err := fc.NewTerm(&proto.NewTermRequest{
		Shard: shard,
		Term:  2,
	})

	assert.Nil(t, res)
	assert.Equal(t, constant.ErrResourceConflict, err)

	res2, err := fc.Truncate(&proto.TruncateRequest{
		Shard: shard,
		Term:  2,
		HeadEntryId: &proto.EntryId{
			Term:   2,
			Offset: 1,
		},
	})

	assert.Nil(t, res2)
	assert.Equal(t, constant.ErrResourceConflict, err)

	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_GetStatus(t *testing.T) {
	var shardId int64
	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	fc, _ := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	_, _ = fc.NewTerm(&proto.NewTermRequest{Term: 2})

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 2), context.Canceled)
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 2, 0, map[string]string{"a": "0", "b": "1"}, wal.InvalidOffset))
	stream.AddRequest(createAddRequest(t, 2, 1, map[string]string{"a": "0", "b": "1"}, 0))
	stream.AddRequest(createAddRequest(t, 2, 2, map[string]string{"a": "0", "b": "1"}, 1))

	// Wait for responses
	r1 := stream.GetResponse()
	assert.EqualValues(t, 0, r1.Offset)

	r2 := stream.GetResponse()
	assert.EqualValues(t, 1, r2.Offset)

	r3 := stream.GetResponse()
	assert.EqualValues(t, 2, r3.Offset)

	assert.Eventually(t, func() bool {
		res, _ := fc.GetStatus(&proto.GetStatusRequest{Shard: shardId})
		return res.CommitOffset == 1
	}, 10*time.Second, 100*time.Millisecond)

	res, err := fc.GetStatus(&proto.GetStatusRequest{Shard: shardId})
	assert.NoError(t, err)
	assert.Equal(t, &proto.GetStatusResponse{
		Term:         2,
		Status:       proto.ServingStatus_FOLLOWER,
		HeadOffset:   2,
		CommitOffset: 1,
	}, res)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_HandleSnapshotWithWrongTerm(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		assert.NoError(t, fc.AppendEntries(stream, 1))
		stream.Cancel()
	}()

	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0", "b": "1"}, 0))

	// Wait for acks
	r1 := stream.GetResponse()
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 0, r1.Offset)
	close(stream.Requests)

	// Load snapshot into follower
	snapshot := prepareTestDb(t, 2)

	snapshotStream := rpc.NewMockServerSendSnapshotStream()

	wg := concurrent.NewWaitGroup(1)

	go func() {
		err := fc.InstallSnapshot(snapshotStream)
		if err != nil {
			wg.Fail(err)
		} else {
			wg.Done()
		}
	}()

	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		assert.NoError(t, err)
		content := chunk.Content()
		snapshotStream.AddChunk(&proto.SnapshotChunk{
			Term:       2,
			Name:       chunk.Name(),
			Content:    content,
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}

	close(snapshotStream.Chunks)

	// The snapshot sending should fail because the term is invalid
	assert.ErrorIs(t, constant.ErrInvalidTerm, wg.Wait(context.Background()))

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 5, Options: &proto.NewTermOptions{
		EnableNotifications: true,
		KeySorting:          proto.KeySortingType_UNKNOWN,
	}})
	assert.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 5, fc.Term())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// closeFailingKVFactory makes the next database Close fail once failNextClose
// is set. Like Pebble when it finds leaked iterators, it closes the database
// all the same.
type closeFailingKVFactory struct {
	kvstore.Factory
	failNextClose atomic.Bool
}

func (f *closeFailingKVFactory) NewKV(
	namespace string,
	shardId int64,
	keySorting proto.KeySortingType,
) (kvstore.KV, error) {
	kv, err := f.Factory.NewKV(namespace, shardId, keySorting)
	if err != nil {
		return nil, err
	}
	return &closeFailingKV{KV: kv, factory: f}, nil
}

type closeFailingKV struct {
	kvstore.KV
	factory *closeFailingKVFactory
}

func (kv *closeFailingKV) Close() error {
	err := kv.KV.Close()
	if kv.factory.failNextClose.CompareAndSwap(true, false) {
		return errors.New("leaked iterators")
	}
	return err
}

// A snapshot install that fails to close the old database must still leave the
// follower with a database: the leader retries the snapshot, and NewTerm, Close
// and the state applier use the database too.
func TestFollower_HandleSnapshotWithFailingDatabaseClose(t *testing.T) {
	var shardId int64
	pebbleFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	kvFactory := &closeFailingKVFactory{Factory: pebbleFactory}
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	snapshot := prepareTestDb(t, 1)
	var chunks []*proto.SnapshotChunk
	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		require.NoError(t, err)
		chunks = append(chunks, &proto.SnapshotChunk{
			Term:       1,
			Name:       chunk.Name(),
			Content:    chunk.Content(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	installSnapshot := func() error {
		snapshotStream := rpc.NewMockServerSendSnapshotStream()
		for _, chunk := range chunks {
			snapshotStream.AddChunk(chunk)
		}
		close(snapshotStream.Chunks)
		return fc.InstallSnapshot(snapshotStream)
	}

	kvFactory.failNextClose.Store(true)
	assert.ErrorContains(t, installSnapshot(), "failed to close Database")
	assert.NotNil(t, fc.(*followerController).db, "the follower was left without a database")

	// The leader retries the snapshot
	require.NotPanics(t, func() { err = installSnapshot() })
	require.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
	assert.EqualValues(t, 1, fc.Term())
	assert.EqualValues(t, 99, fc.CommitOffset())
	for i := 0; i < 100; i++ {
		dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{
			Key:          fmt.Sprintf("key-%d", i),
			IncludeValue: true,
		})
		require.NoError(t, err)
		assert.Equal(t, proto.Status_OK, dbRes.Status)
	}

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// TestFollower_SplitHashRangeFiltering verifies that when a follower has a
// split hash range set, only keys whose hash falls within the range are
// applied to the database. Keys outside the range are filtered out both
// during snapshot installation (FilterDBForSplit) and WAL catch-up
// (ApplyLogEntryWithSplitFilter).
//
// Hash values (xxh3):
//
//	"a" → 0x1e964e1f (in lower half)
//	"b" → 0x44d8843f (in lower half)
//	"c" → 0x46b9f81b (in lower half)
//	"d" → 0xc9c7a7ca (in upper half)
//	"e" → 0x3bec4a78 (in lower half)
//	"f" → 0x9ff3ba9a (in upper half)
func TestFollower_SplitHashRangeFiltering(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)

	// Set the split hash range to the lower half of the hash space.
	// Keys a, b, c, e are in range; d, f are out of range.
	fc.SetSplitHashRange(&proto.HashRange{
		Min: 0,
		Max: 0x7FFFFFFF, // 2147483647
	}, nil, 1)

	// --- Phase 1: Snapshot installation with filtering ---
	// Prepare a snapshot DB containing keys a..f
	snapshotKvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	snapshotDb, err := database.NewDB(constant.DefaultNamespace, 0, snapshotKvFactory, proto.KeySortingType_HIERARCHICAL, 1*time.Hour, time2.SystemClock)
	assert.NoError(t, err)

	snapshotKeys := []string{"a", "b", "c", "d", "e", "f"}
	for i, key := range snapshotKeys {
		_, err := snapshotDb.ProcessWrite(&proto.WriteRequest{
			Puts: []*proto.PutRequest{{
				Key:   key,
				Value: []byte(fmt.Sprintf("snapshot-%s", key)),
			}},
		}, int64(i), 0, database.NoOpCallback)
		assert.NoError(t, err)
	}
	assert.NoError(t, snapshotDb.UpdateTerm(1, database.TermOptions{}))

	snapshot, err := snapshotDb.Snapshot()
	assert.NoError(t, err)
	assert.NoError(t, snapshotDb.Close())
	assert.NoError(t, snapshotKvFactory.Close())

	// Install snapshot
	snapshotStream := rpc.NewMockServerSendSnapshotStream()
	wg := sync.WaitGroup{}
	wg.Go(func() {
		err := fc.InstallSnapshot(snapshotStream)
		assert.NoError(t, err)
	})

	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		assert.NoError(t, err)
		content := chunk.Content()
		snapshotStream.AddChunk(&proto.SnapshotChunk{
			Term:       1,
			Name:       chunk.Name(),
			Content:    content,
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	close(snapshotStream.Chunks)
	wg.Wait()

	// After snapshot + FilterDBForSplit, only keys in the lower hash half should remain
	fci := fc.(*followerController)
	for _, key := range []string{"a", "b", "c", "e"} {
		dbRes, err := fci.db.Get(&proto.GetRequest{Key: key, IncludeValue: true})
		assert.NoError(t, err)
		assert.Equalf(t, proto.Status_OK, dbRes.Status, "key %q should be present after snapshot filtering", key)
		assert.Equalf(t, []byte(fmt.Sprintf("snapshot-%s", key)), dbRes.Value, "key %q has wrong value", key)
	}

	for _, key := range []string{"d", "f"} {
		dbRes, err := fci.db.Get(&proto.GetRequest{Key: key, IncludeValue: true})
		assert.NoError(t, err)
		assert.Equalf(t, proto.Status_KEY_NOT_FOUND, dbRes.Status, "key %q should have been filtered out", key)
	}

	// --- Phase 2: WAL catch-up with filtering ---
	// Replicate entries that write both in-range and out-of-range keys.
	// The follower should apply only the in-range operations.
	stream := rpc.NewMockServerReplicateStream()
	go func() {
		_ = fc.AppendEntries(stream, 1)
		stream.Cancel()
	}()

	// Entry at offset 6: put "a" (in range) and "d" (out of range)
	stream.AddRequest(createAddRequest(t, 1, 6, map[string]string{
		"a": "wal-a",
		"d": "wal-d",
	}, wal.InvalidOffset))

	// After snapshot install the WAL is empty (lastOffset=-1). When the syncer
	// acks it sends offsets from oldHead+1 to newHead, so we may receive
	// multiple acks (0..6). Drain until we see offset 6.
	for {
		r := stream.GetResponse()
		if r.Offset == 6 {
			break
		}
	}

	// Entry at offset 7: put "f" (out of range) and "c" (in range)
	stream.AddRequest(createAddRequest(t, 1, 7, map[string]string{
		"f": "wal-f",
		"c": "wal-c",
	}, 7)) // commit up to offset 7

	r := stream.GetResponse()
	assert.EqualValues(t, 7, r.Offset)

	// Wait for commit offset to advance
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 7
	}, 10*time.Second, 10*time.Millisecond)

	// Verify: in-range keys were updated via WAL catch-up
	dbRes, err := fci.db.Get(&proto.GetRequest{Key: "a", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("wal-a"), dbRes.Value)

	dbRes, err = fci.db.Get(&proto.GetRequest{Key: "c", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("wal-c"), dbRes.Value)

	// Verify: out-of-range keys were NOT applied from WAL
	dbRes, err = fci.db.Get(&proto.GetRequest{Key: "d", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equalf(t, proto.Status_KEY_NOT_FOUND, dbRes.Status, "key 'd' should still be absent (out of hash range)")

	dbRes, err = fci.db.Get(&proto.GetRequest{Key: "f", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equalf(t, proto.Status_KEY_NOT_FOUND, dbRes.Status, "key 'f' should still be absent (out of hash range)")

	// In-range keys that were only in snapshot (not in WAL) should still be present
	dbRes, err = fci.db.Get(&proto.GetRequest{Key: "b", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("snapshot-b"), dbRes.Value)

	dbRes, err = fci.db.Get(&proto.GetRequest{Key: "e", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, proto.Status_OK, dbRes.Status)
	assert.Equal(t, []byte("snapshot-e"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// A split child acks the parent's snapshot once it has filtered it, and the
// parent then only tails its log to the child: it doesn't send the snapshot
// again. So the filtered snapshot must survive a crash of the child, although
// the database runs without the Pebble WAL.
func TestFollower_SplitSnapshotFilterSurvivesCrash(t *testing.T) {
	var shardId int64
	kvOptions := kvstore.NewFactoryOptionsForTest(t)
	kvFactory, err := kvstore.NewPebbleKVFactory(kvOptions)
	require.NoError(t, err)
	walDir := t.TempDir()
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: walDir})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	fc.SetSplitHashRange(splitTestHashRange, nil, 1)
	installSplitTestSnapshot(t, fc, 1)

	crashedKvFactory, crashedWalFactory := crashImage(t, kvOptions.DataDir, wal.FactoryOptions{BaseWalDir: walDir})
	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())

	// The child restarts from what was on disk when it crashed, as the parent
	// reconnects to it
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, crashedWalFactory, crashedKvFactory, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 5, fc.CommitOffset())
	assertSplitTestKeys(t, fc.(*followerController).db, map[string]string{
		"a": "snapshot-a", "b": "snapshot-b", "c": "snapshot-c", "e": "snapshot-e",
	})

	assert.NoError(t, fc.Close())
	assert.NoError(t, crashedKvFactory.Close())
	assert.NoError(t, crashedWalFactory.Close())
}

// The parent's entries that a split child applies stay in its database
// memtable until the next flush. After a crash, the child applies them again
// from its log, and not always as the follower of the parent that filters
// them: e.g. the split re-elects the child at its end. They must still be
// filtered.
func TestFollower_SplitReplayAfterCrashKeepsFilter(t *testing.T) {
	var shardId int64
	kvOptions := kvstore.NewFactoryOptionsForTest(t)
	kvFactory, err := kvstore.NewPebbleKVFactory(kvOptions)
	require.NoError(t, err)
	walDir := t.TempDir()
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: walDir})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	fc.SetSplitHashRange(splitTestHashRange, nil, 1)
	installSplitTestSnapshot(t, fc, 1)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		_ = fc.AppendEntries(stream, 1)
		stream.Cancel()
	}()
	stream.AddRequest(createAddRequest(t, 1, 6, map[string]string{"a": "wal-a", "d": "wal-d"}, wal.InvalidOffset))
	stream.AddRequest(createAddRequest(t, 1, 7, map[string]string{"f": "wal-f", "c": "wal-c"}, 7))
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 7
	}, 10*time.Second, 10*time.Millisecond)
	expected := map[string]string{"a": "wal-a", "b": "snapshot-b", "c": "wal-c", "e": "snapshot-e"}
	assertSplitTestKeys(t, fc.(*followerController).db, expected)

	crashedKvFactory, crashedWalFactory := crashImage(t, kvOptions.DataDir, wal.FactoryOptions{BaseWalDir: walDir})
	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())

	// The child restarts, and is elected leader in a new term, as at the end
	// of the split
	lc, err := lead.NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, nil,
		crashedWalFactory, crashedKvFactory, nil)
	require.NoError(t, err)
	_, err = lc.NewTerm(&proto.NewTermRequest{Shard: shardId, Term: 2})
	require.NoError(t, err)
	_, err = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shardId,
		Term:              2,
		ReplicationFactor: 1,
	})
	require.NoError(t, err)
	require.NoError(t, lc.Close())

	db, err := database.NewDB(constant.DefaultNamespace, shardId, crashedKvFactory, proto.KeySortingType_UNKNOWN,
		1*time.Hour, time2.SystemClock)
	require.NoError(t, err)
	assertSplitTestKeys(t, db, expected)

	assert.NoError(t, db.Close())
	assert.NoError(t, crashedKvFactory.Close())
	assert.NoError(t, crashedWalFactory.Close())
}

// A node that observed the parent for a split child can stay a follower of the
// child in a later term, e.g. when the split elects the child on another node.
// From then on, it gets the child's own entries and snapshots, which must not
// be filtered: e.g. the child's session records hash anywhere in the hash
// space. The split range only holds in the parent's term.
func TestFollower_SplitHashRangeEndsAtNewTerm(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	fc.SetSplitHashRange(splitTestHashRange, nil, 1)
	installSplitTestSnapshot(t, fc, 1)

	// A late stream of the parent, in the parent's term, doesn't set the range
	// again either
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	fc.SetSplitHashRange(splitTestHashRange, nil, 1)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		_ = fc.AppendEntries(stream, 2)
		stream.Cancel()
	}()
	stream.AddRequest(createAddRequest(t, 2, 6, map[string]string{"a": "child-a", "d": "child-d"}, 6))
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 6
	}, 10*time.Second, 10*time.Millisecond)
	fci := fc.(*followerController)
	assertSplitTestKeys(t, fci.db, map[string]string{
		"a": "child-a", "b": "snapshot-b", "c": "snapshot-c", "d": "child-d", "e": "snapshot-e",
	})

	close(stream.Requests)
	assert.Eventually(t, func() bool {
		return !closeChanIsNotNil(fc)()
	}, 10*time.Second, 10*time.Millisecond)
	installSplitTestSnapshot(t, fc, 2)
	assertSplitTestKeys(t, fci.db, map[string]string{
		"a": "snapshot-a", "b": "snapshot-b", "c": "snapshot-c", "d": "snapshot-d", "e": "snapshot-e", "f": "snapshot-f",
	})
	assert.Nil(t, fci.db.SplitFilter())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// splitTestHashRange is the lower half of the hash space: of the keys a..f, it
// keeps a, b, c and e (see TestFollower_SplitHashRangeFiltering).
var splitTestHashRange = &proto.HashRange{Min: 0, Max: 0x7FFFFFFF}

// A split child seeded by a parent whose term pins
// FEATURE_SPLIT_DEFERRED_FILTER keeps all the records of the parent, and applies
// the parent's entries as the parent did, with the records of the other child:
// a conditional write on one of them takes a version id, as on the parent. Its
// reads skip these records, and it records the filter it applies once the
// split completes, which survives a crash.
func TestFollower_SplitDeferredFilter(t *testing.T) {
	var shardId int64
	kvOptions := kvstore.NewFactoryOptionsForTest(t)
	kvFactory, err := kvstore.NewPebbleKVFactory(kvOptions)
	require.NoError(t, err)
	walDir := t.TempDir()
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: walDir})

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	fc.SetSplitHashRange(splitTestHashRange, nil, 1)
	installSplitTestSnapshotWith(t, fc, 1, database.TermOptions{
		Features: []proto.Feature{proto.Feature_FEATURE_SPLIT_DEFERRED_FILTER},
	})

	fci := fc.(*followerController)
	expectedFilter := &database.DeferredSplitFilter{
		MinHash: splitTestHashRange.Min, MaxHash: splitTestHashRange.Max, ParentTerm: 1,
	}
	assert.Equal(t, expectedFilter, fci.db.DeferredSplitFilter())
	assert.Nil(t, fci.db.SplitFilter())
	assertSplitTestKeys(t, fci.db, map[string]string{
		"a": "snapshot-a", "b": "snapshot-b", "c": "snapshot-c", "e": "snapshot-e",
	})
	// The records of the other child are still there
	for _, key := range []string{"d", "f"} {
		_, _, closer, err := fci.db.RawKV().Get(key, kvstore.ComparisonEqual, kvstore.NoInternalKeys)
		require.NoError(t, err, key)
		assert.NoError(t, closer.Close())
	}

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		_ = fc.AppendEntries(stream, 1)
		stream.Cancel()
	}()
	// "d" was written at offset 3, with version 3
	stream.AddRequest(createWriteAppend(t, 1, 6, &proto.WriteRequest{Puts: []*proto.PutRequest{
		{Key: "d", Value: []byte("wal-d"), ExpectedVersionId: pb.Int64(3)},
	}}, wal.InvalidOffset))
	stream.AddRequest(createAddRequest(t, 1, 7, map[string]string{"a": "wal-a"}, 7))
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 7
	}, 10*time.Second, 10*time.Millisecond)
	res, err := fci.db.Get(&proto.GetRequest{Key: "a"})
	require.NoError(t, err)
	assert.EqualValues(t, 7, res.GetVersion().GetVersionId())
	assertSplitTestKeys(t, fci.db, map[string]string{
		"a": "wal-a", "b": "snapshot-b", "c": "snapshot-c", "e": "snapshot-e",
	})

	crashedKvFactory, crashedWalFactory := crashImage(t, kvOptions.DataDir, wal.FactoryOptions{BaseWalDir: walDir})
	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())

	db, err := database.NewDB(constant.DefaultNamespace, shardId, crashedKvFactory, proto.KeySortingType_UNKNOWN,
		1*time.Hour, time2.SystemClock)
	require.NoError(t, err)
	assert.Equal(t, expectedFilter, db.DeferredSplitFilter())
	assertSplitTestKeys(t, db, map[string]string{
		"a": "snapshot-a", "b": "snapshot-b", "c": "snapshot-c", "e": "snapshot-e",
	})
	assert.NoError(t, db.Close())
	assert.NoError(t, crashedKvFactory.Close())
	assert.NoError(t, crashedWalFactory.Close())
}

// A split child that keeps all the records of its parent until the split
// completes inherits the notifications of the parent, as its sibling does: it
// delivers those whose key hash is on its side of the split, which the range
// of the parent tells for a child that reaches neither bound of the hash space.
// Here the high half of the low half of the hash space delivers, of the keys
// a..f, those whose hash is above its low bound.
func TestFollower_SplitDeferredFilterNotifications(t *testing.T) {
	for _, test := range []struct {
		name        string
		parentRange *proto.HashRange
		keys        []string
	}{
		{"parent range", &proto.HashRange{Min: 0, Max: 0x7FFFFFFF}, []string{"b", "c", "d", "f"}},
		// Without it, the child delivers them all, as its sibling does
		{"no parent range", nil, []string{"a", "b", "c", "d", "e", "f"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			defer func() { assert.NoError(t, kvFactory.Close()) }()
			walFactory := newTestWalFactory(t)
			defer func() { assert.NoError(t, walFactory.Close()) }()

			fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
			require.NoError(t, err)
			defer func() { assert.NoError(t, fc.Close()) }()
			_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
			require.NoError(t, err)
			fc.SetSplitHashRange(&proto.HashRange{Min: 0x40000000, Max: 0x7FFFFFFF}, test.parentRange, 1)
			installSplitTestSnapshotWith(t, fc, 1, database.TermOptions{
				NotificationsEnabled: true,
				Features:             []proto.Feature{proto.Feature_FEATURE_SPLIT_DEFERRED_FILTER},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			batches, err := fc.(*followerController).db.ReadNextNotifications(ctx, 0)
			require.NoError(t, err)
			var keys []string
			for _, batch := range batches {
				nb := &proto.NotificationBatch{}
				require.NoError(t, nb.UnmarshalVT(batch.Data))
				for _, entry := range nb.Notifications {
					keys = append(keys, entry.GetKey())
				}
			}
			assert.Equal(t, test.keys, keys)
		})
	}
}

// installSplitTestSnapshot installs, at the given term, the snapshot of a shard
// holding the keys a..f, written at the offsets 0..5.
func installSplitTestSnapshot(t *testing.T, fc FollowerController, term int64) {
	t.Helper()
	installSplitTestSnapshotWith(t, fc, term, database.TermOptions{})
}

// installSplitTestSnapshotWith is installSplitTestSnapshot, with the options of
// the term of the shard that sends the snapshot.
func installSplitTestSnapshotWith(t *testing.T, fc FollowerController, term int64, termOptions database.TermOptions) {
	t.Helper()

	parentKvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	parentDb, err := database.NewDB(constant.DefaultNamespace, 0, parentKvFactory, proto.KeySortingType_HIERARCHICAL,
		1*time.Hour, time2.SystemClock)
	require.NoError(t, err)
	for i, key := range []string{"a", "b", "c", "d", "e", "f"} {
		_, err := parentDb.ProcessWrite(&proto.WriteRequest{
			Puts: []*proto.PutRequest{{Key: key, Value: []byte("snapshot-" + key)}},
		}, int64(i), 0, database.NoOpCallback)
		require.NoError(t, err)
	}
	require.NoError(t, parentDb.UpdateTerm(term, termOptions))
	snapshot, err := parentDb.Snapshot()
	require.NoError(t, err)

	stream := rpc.NewMockServerSendSnapshotStream()
	wg := sync.WaitGroup{}
	wg.Go(func() {
		assert.NoError(t, fc.InstallSnapshot(stream))
	})
	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		require.NoError(t, err)
		stream.AddChunk(&proto.SnapshotChunk{
			Term:       term,
			Name:       chunk.Name(),
			Content:    chunk.Content(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	close(stream.Chunks)
	wg.Wait()

	assert.NoError(t, snapshot.Close())
	assert.NoError(t, parentDb.Close())
	assert.NoError(t, parentKvFactory.Close())
}

// The follower applies the entries to its database, which runs without the
// Pebble WAL: they are durable only once the database gets flushed. Past the
// retention, the trimming deletes the WAL segments of the applied entries: after
// a crash, the database must still hold them, as the follower can't apply them
// again.
func TestFollower_CrashAfterWalTrim(t *testing.T) {
	var shardId int64
	kvOptions := kvstore.NewFactoryOptionsForTest(t)
	kvFactory, err := kvstore.NewPebbleKVFactory(kvOptions)
	require.NoError(t, err)
	clock := &time2.MockedClock{}
	walOptions := wal.FactoryOptions{
		BaseWalDir:           t.TempDir(),
		SegmentSize:          4 * 1024,
		Clock:                clock,
		TrimmerCheckInterval: 10 * time.Millisecond,
	}
	walFactory := wal.NewWalFactory(&walOptions)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId,
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		_ = fc.AppendEntries(stream, 1)
		stream.Cancel()
	}()
	// The entries fill a few WAL segments, and a small part of a database
	// memtable
	value := strings.Repeat("v", 500)
	for offset := int64(0); offset <= 20; offset++ {
		stream.AddRequest(createAddRequest(t, 1, offset, map[string]string{fmt.Sprintf("key-%02d", offset): value}, offset-1))
	}
	require.Eventually(t, func() bool {
		return fc.CommitOffset() == 19
	}, 10*time.Second, 10*time.Millisecond)

	// Hours later, the trimming deletes the segments of the first entries
	clock.Set((2 * time.Hour).Milliseconds())
	followerWal := fc.(*followerController).wal
	require.Eventually(t, func() bool {
		return followerWal.FirstOffset() == 19
	}, 10*time.Second, 10*time.Millisecond)

	// The follower crashes, and restarts from what was on disk
	crashedKvFactory, crashedWalFactory := crashImage(t, kvOptions.DataDir, walOptions)
	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())

	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId,
		crashedWalFactory, crashedKvFactory, nil)
	require.NoError(t, err)
	assert.Positive(t, fc.(*followerController).wal.FirstOffset())
	assert.EqualValues(t, 19, fc.CommitOffset())

	// It applies the entries of the next term
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	stream = rpc.NewMockServerReplicateStream()
	go func() {
		_ = fc.AppendEntries(stream, 2)
		stream.Cancel()
	}()
	stream.AddRequest(createAddRequest(t, 2, 21, map[string]string{"key-21": value}, 21))
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 21
	}, 10*time.Second, 10*time.Millisecond)
	for offset := 0; offset <= 21; offset++ {
		res, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: fmt.Sprintf("key-%02d", offset)})
		require.NoError(t, err)
		assert.Equalf(t, proto.Status_OK, res.Status, "key-%02d", offset)
	}

	assert.NoError(t, fc.Close())
	assert.NoError(t, crashedKvFactory.Close())
	assert.NoError(t, crashedWalFactory.Close())
}

// crashImage copies the data directories of a running shard, and returns the
// factories to open the copies with, using walOptions apart from the directory:
// the copies hold what a crash of the node would leave on disk. The database
// runs without the Pebble WAL, so they miss the database writes that are still
// in the memtable.
func crashImage(t *testing.T, kvDataDir string, walOptions wal.FactoryOptions) (kvstore.Factory, wal.Factory) {
	t.Helper()

	kvOptions := kvstore.NewFactoryOptionsForTest(t)
	copyRunningDir(t, kvDataDir, kvOptions.DataDir)
	kvFactory, err := kvstore.NewPebbleKVFactory(kvOptions)
	require.NoError(t, err)

	crashedWalDir := t.TempDir()
	copyRunningDir(t, walOptions.BaseWalDir, crashedWalDir)
	walOptions.BaseWalDir = crashedWalDir
	return kvFactory, wal.NewWalFactory(&walOptions)
}

// copyRunningDir copies the files in src to dst. Pebble deletes its obsolete
// files in the background: a file that is gone by the time it is copied is
// skipped, as a crash right after its deletion would leave it.
func copyRunningDir(t *testing.T, src string, dst string) {
	t.Helper()

	require.NoError(t, filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relPath, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.MkdirAll(filepath.Join(dst, relPath), 0755)
		}
		content, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, relPath), content, 0644)
	}))
}

// assertSplitTestKeys checks the keys a..f in the database of the child that
// keeps splitTestHashRange: it has the expected values of the keys in range,
// and none of the others.
func assertSplitTestKeys(t *testing.T, db database.DB, expected map[string]string) {
	t.Helper()

	for _, key := range []string{"a", "b", "c", "d", "e", "f"} {
		res, err := db.Get(&proto.GetRequest{Key: key, IncludeValue: true})
		require.NoError(t, err)
		if value, ok := expected[key]; ok {
			assert.Equalf(t, proto.Status_OK, res.Status, "key %q", key)
			assert.Equalf(t, value, string(res.Value), "key %q", key)
		} else {
			assert.Equalf(t, proto.Status_KEY_NOT_FOUND, res.Status,
				"key %q is out of the hash range of the child, found %q", key, res.Value)
		}
	}
}

// A write request that can't be applied has no effect, like on the leader,
// which answered the client with the error: the follower must apply its entry
// and move on, instead of retrying it forever.
func TestFollower_RejectedWrite(t *testing.T) {
	for _, test := range []struct {
		name     string
		rejected *proto.WriteRequest
	}{{
		// Fewer deltas than the parts of the sequence
		name: "missing-sequence-deltas",
		rejected: &proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:              "s",
			Value:            []byte("1"),
			PartitionKey:     pb.String("s"),
			SequenceKeyDelta: []uint64{1},
		}}},
	}, {
		// Without an end, the range reaches the notification records
		name: "delete-range-without-end",
		rejected: &proto.WriteRequest{DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "a",
		}}},
	}} {
		t.Run(test.name, func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			walFactory := newTestWalFactory(t)

			// The database keeps the key sorting it was created with
			db, err := database.NewDB(constant.DefaultNamespace, 0, kvFactory, proto.KeySortingType_NATURAL, time.Hour, time2.SystemClock)
			require.NoError(t, err)
			require.NoError(t, db.Close())

			fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
			require.NoError(t, err)
			_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
			require.NoError(t, err)
			_, err = fc.Truncate(&proto.TruncateRequest{
				Term:        1,
				HeadEntryId: &proto.EntryId{Term: 1, Offset: wal.InvalidOffset},
			})
			require.NoError(t, err)

			stream := rpc.NewMockServerReplicateStream()
			go func() {
				_ = fc.AppendEntries(stream, 1)
				stream.Cancel()
			}()

			stream.AddRequest(createWriteAppend(t, 1, 0, &proto.WriteRequest{Puts: []*proto.PutRequest{{
				Key:   "a",
				Value: []byte("a"),
			}, {
				Key:              "s",
				Value:            []byte("0"),
				PartitionKey:     pb.String("s"),
				SequenceKeyDelta: []uint64{1, 1},
			}}}, wal.InvalidOffset))
			stream.AddRequest(createWriteAppend(t, 1, 1, test.rejected, 0))
			stream.AddRequest(createWriteAppend(t, 1, 2, &proto.WriteRequest{Puts: []*proto.PutRequest{{
				Key:   "b",
				Value: []byte("b"),
			}}}, 2))
			for range 3 {
				stream.GetResponse()
			}

			assert.Eventually(t, func() bool {
				return fc.CommitOffset() == 2
			}, 10*time.Second, 10*time.Millisecond)

			it, err := fc.(*followerController).db.List(&proto.ListRequest{})
			require.NoError(t, err)
			var keys []string
			for ; it.Valid(); it.Next() {
				keys = append(keys, it.Key())
			}
			assert.NoError(t, it.Close())
			assert.Equal(t, []string{"a", "b", "s-00000000000000000001-00000000000000000001"}, keys)

			// The entry was applied: after a restart, the follower doesn't go
			// through it again
			assert.NoError(t, fc.Close())
			fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
			require.NoError(t, err)
			assert.EqualValues(t, 2, fc.CommitOffset())

			assert.NoError(t, fc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

func closeChanIsNotNil(fc FollowerController) func() bool {
	return func() bool {
		fci := fc.(*followerController)
		fci.rwMutex.RLock()
		defer fci.rwMutex.RUnlock()
		return fci.logSynchronizer.IsValid()
	}
}

func createAddRequest(t *testing.T, term int64, offset int64,
	kvs map[string]string,
	commitOffset int64) *proto.Append {
	t.Helper()

	br := &proto.WriteRequest{}

	for k, v := range kvs {
		br.Puts = append(br.Puts, &proto.PutRequest{
			Key:   k,
			Value: []byte(v),
		})
	}

	return createWriteAppend(t, term, offset, br, commitOffset)
}

func createWriteAppend(t *testing.T, term int64, offset int64,
	br *proto.WriteRequest,
	commitOffset int64) *proto.Append {
	t.Helper()

	entry, err := pb.Marshal(wrapInLogEntryValue(br))
	assert.NoError(t, err)

	le := &proto.LogEntry{
		Term:   term,
		Offset: offset,
		Value:  entry,
	}

	return &proto.Append{
		Term:         term,
		Entry:        le,
		CommitOffset: commitOffset,
	}
}

func assertProtoEqual(t *testing.T, expected, actual pb.Message) {
	t.Helper()

	if !pb.Equal(expected, actual) {
		protoMarshal := protojson.MarshalOptions{
			EmitUnpopulated: true,
		}
		expectedJSON, _ := protoMarshal.Marshal(expected)
		actualJSON, _ := protoMarshal.Marshal(actual)
		assert.Equal(t, string(expectedJSON), string(actualJSON))
	}
}

func wrapInLogEntryValue(wr *proto.WriteRequest) *proto.LogEntryValue {
	return &proto.LogEntryValue{
		Value: &proto.LogEntryValue_Requests{
			Requests: &proto.WriteRequests{
				Writes: []*proto.WriteRequest{
					wr,
				},
			},
		},
	}
}

// When the leader advertises cumulative-ack support, the follower coalesces
// the acks of a sync round into a single message: ack offsets are strictly
// increasing and the last one confirms the final entry.
func TestFollower_CumulativeAcks(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	assert.NoError(t, err)
	_, err = fc.Truncate(&proto.TruncateRequest{
		Term:        1,
		HeadEntryId: &proto.EntryId{Term: 1, Offset: 0},
	})
	assert.NoError(t, err)

	stream := rpc.NewMockServerReplicateStream()
	wg := concurrent.NewWaitGroup(1)
	go func() {
		_ = fc.AppendEntries(stream, 1)
		stream.Cancel()
		wg.Done()
	}()

	const entries = 10
	for i := 0; i < entries; i++ {
		req := createAddRequest(t, 1, int64(i), map[string]string{"k": fmt.Sprintf("%d", i)}, wal.InvalidOffset)
		req.CumulativeAcksSupported = true
		stream.AddRequest(req)
	}

	last := int64(-1)
	acks := 0
	for last < entries-1 {
		response := stream.GetResponse()
		assert.Greater(t, response.Offset, last)
		last = response.Offset
		acks++
	}
	assert.EqualValues(t, entries-1, last)
	assert.LessOrEqual(t, acks, entries)

	assert.NoError(t, fc.Close())
}

func TestFollower_NewTermRejectsUnsupportedFeature(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	assert.NoError(t, err)

	// A term pinning a feature this binary does not implement must be refused
	_, err = fc.NewTerm(&proto.NewTermRequest{
		Term: 1,
		Options: &proto.NewTermOptions{
			EnableNotifications: true,
			Features:            []proto.Feature{proto.Feature(999)},
		},
	})
	assert.ErrorIs(t, err, constant.ErrUnsupportedFeatures)
	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())

	// The follower is still usable for a term with supported features
	res, err := fc.NewTerm(&proto.NewTermRequest{
		Term: 1,
		Options: &proto.NewTermOptions{
			EnableNotifications: true,
			Features:            []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM},
		},
	})
	assert.NoError(t, err)
	assert.Empty(t, res.FeaturesEnabled)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 1, fc.Term())

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollower_InvalidNamespaceDoesNotEscapeDataDir(t *testing.T) {
	kvOptions := kvstore.NewFactoryOptionsForTest(t)
	kvFactory, err := kvstore.NewPebbleKVFactory(kvOptions)
	assert.NoError(t, err)
	walFactory := newTestWalFactory(t)

	fc, err := NewFollowerController(&option.StorageOptions{}, "../escaped-ns", 7, walFactory, kvFactory, nil)
	assert.ErrorContains(t, err, "invalid path traversal sequence")
	assert.Nil(t, fc)

	// The data dir is a t.TempDir(), so its parent is the per-test temp root
	_, err = os.Stat(filepath.Join(filepath.Dir(kvOptions.DataDir), "escaped-ns"))
	assert.ErrorIs(t, err, os.ErrNotExist)

	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

type failingWalFactory struct{}

func (failingWalFactory) NewWal(string, int64, wal.CommitOffsetProvider) (wal.Wal, error) {
	return nil, errors.New("wal creation failed")
}

func (failingWalFactory) Close() error {
	return nil
}

func TestFollower_ClosesDatabaseOnWalFailure(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	assert.NoError(t, err)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, failingWalFactory{}, kvFactory, nil)
	assert.ErrorContains(t, err, "wal creation failed")
	assert.Nil(t, fc)

	// A leaked database would still hold the Pebble lock and fail the re-open
	walFactory := newTestWalFactory(t)
	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// pausingWalFactory wraps the follower WAL so that a test can pause the state
// applier right after it reads the entry at pauseOffset, before it applies it.
type pausingWalFactory struct {
	wal.Factory
	pauseOffset int64
	once        sync.Once
	paused      chan struct{} // closed when the applier has read the entry
	resume      chan struct{} // closed by the test to let the applier go on
	done        chan struct{} // closed when the applier has closed the reader
}

func (f *pausingWalFactory) NewWal(namespace string, shard int64, provider wal.CommitOffsetProvider) (wal.Wal, error) {
	w, err := f.Factory.NewWal(namespace, shard, provider)
	if err != nil {
		return nil, err
	}
	return &pausingWal{Wal: w, factory: f}, nil
}

type pausingWal struct {
	wal.Wal
	factory *pausingWalFactory
}

// NewReader is only used by the follower state applier.
func (w *pausingWal) NewReader(after int64) (wal.Reader, error) {
	r, err := w.Wal.NewReader(after)
	if err != nil {
		return nil, err
	}
	return &pausingReader{Reader: r, factory: w.factory}, nil
}

type pausingReader struct {
	wal.Reader
	factory *pausingWalFactory
	paused  bool
}

func (r *pausingReader) ReadNext() (entry *proto.LogEntry, previousCrc uint32, entryCrc uint32, err error) {
	entry, previousCrc, entryCrc, err = r.Reader.ReadNext()
	if err == nil && entry.Offset == r.factory.pauseOffset {
		r.factory.once.Do(func() {
			r.paused = true
			close(r.factory.paused)
			<-r.factory.resume
		})
	}
	return entry, previousCrc, entryCrc, err
}

func (r *pausingReader) Close() error {
	if r.paused {
		defer close(r.factory.done)
	}
	return r.Reader.Close()
}

// The state applier reads a committed entry from the WAL before taking the
// lock to apply it. A snapshot installed in between replaces the WAL and the
// database: the entry read from the previous WAL must neither be applied on
// top of the snapshot nor move the commit offset back.
func TestFollower_InstallSnapshotWhileApplyingEntries(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := &pausingWalFactory{
		Factory:     newTestWalFactory(t),
		pauseOffset: 2,
		paused:      make(chan struct{}),
		resume:      make(chan struct{}),
		done:        make(chan struct{}),
	}

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	fci := fc.(*followerController)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	// The follower has a backlog of entries, each overwriting the same key,
	// which a previous stream appended. The leader commits them on a new
	// stream, so the applier reads them from the WAL: it applies the first
	// two, then stops right after reading the third one.
	stream := rpc.NewMockServerReplicateStream()
	appendDone := make(chan error, 1)
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	for i := int64(0); i < 5; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"k": fmt.Sprintf("v%d", i)}, wal.InvalidOffset))
	}
	for i := int64(0); i < 5; i++ {
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	stream = rpc.NewMockServerReplicateStream()
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 4})
	<-walFactory.paused

	// The leader drops the replication stream. It has moved on, overwriting
	// the key further, and sends a snapshot instead.
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	leaderKvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	leaderDb, err := database.NewDB(constant.DefaultNamespace, shardId, leaderKvFactory,
		proto.KeySortingType_HIERARCHICAL, 1*time.Hour, time2.SystemClock)
	require.NoError(t, err)
	for i := int64(0); i < 10; i++ {
		_, err = leaderDb.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
			Key:   "k",
			Value: []byte(fmt.Sprintf("v%d", i)),
		}}}, i, 0, database.NoOpCallback)
		require.NoError(t, err)
	}
	require.NoError(t, leaderDb.UpdateTerm(1, database.TermOptions{}))
	snapshot, err := leaderDb.Snapshot()
	require.NoError(t, err)

	snapshotStream := rpc.NewMockServerSendSnapshotStream()
	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		require.NoError(t, err)
		snapshotStream.AddChunk(&proto.SnapshotChunk{
			Term:       1,
			Name:       chunk.Name(),
			Content:    chunk.Content(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	close(snapshotStream.Chunks)
	require.NoError(t, fc.InstallSnapshot(snapshotStream))
	assert.NoError(t, snapshot.Close())
	assert.NoError(t, leaderDb.Close())
	assert.NoError(t, leaderKvFactory.Close())
	assert.EqualValues(t, 9, fc.CommitOffset())

	// Let the applier go on with the entry it read before the install
	close(walFactory.resume)
	<-walFactory.done

	assert.EqualValues(t, 9, fc.CommitOffset())
	dbCommitOffset, err := fci.db.ReadCommitOffset()
	assert.NoError(t, err)
	assert.EqualValues(t, 9, dbCommitOffset)
	dbRes, err := fci.db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v9"), dbRes.Value)

	// The follower keeps applying the entries replicated after the snapshot
	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()
	stream.AddRequest(createAddRequest(t, 1, 10, map[string]string{"k": "v10"}, 10))
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 10
	}, 10*time.Second, 10*time.Millisecond)
	dbRes, err = fci.db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v10"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// A snapshot can also leave the commit offset below the bound of the pass of
// the state applier it interrupts. The pass must not take the entries of the
// stream opened after the snapshot, which are not committed up to that bound,
// and must end, so that the follower goes on applying the next committed
// entries.
func TestFollower_InstallSnapshotBelowAppliedEntries(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := &pausingWalFactory{
		Factory:     newTestWalFactory(t),
		pauseOffset: 2,
		paused:      make(chan struct{}),
		resume:      make(chan struct{}),
		done:        make(chan struct{}),
	}

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId,
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	// The leader commits up to offset 4 the entries that a previous stream
	// appended: the applier reads them from the WAL, and stops right after
	// reading the third one
	stream := rpc.NewMockServerReplicateStream()
	appendDone := make(chan error, 1)
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	for i := int64(0); i < 5; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"k": fmt.Sprintf("v%d", i)}, wal.InvalidOffset))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	stream = rpc.NewMockServerReplicateStream()
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 4})
	<-walFactory.paused
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	// The leader sends a snapshot at offset 0 instead
	leaderKvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	leaderDb, err := database.NewDB(constant.DefaultNamespace, shardId, leaderKvFactory,
		proto.KeySortingType_HIERARCHICAL, 1*time.Hour, time2.SystemClock)
	require.NoError(t, err)
	_, err = leaderDb.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key:   "k",
		Value: []byte("s0"),
	}}}, 0, 0, database.NoOpCallback)
	require.NoError(t, err)
	require.NoError(t, leaderDb.UpdateTerm(1, database.TermOptions{}))
	snapshot, err := leaderDb.Snapshot()
	require.NoError(t, err)
	snapshotStream := rpc.NewMockServerSendSnapshotStream()
	sendSnapshot(t, snapshotStream, snapshot, 1)
	require.NoError(t, fc.InstallSnapshot(snapshotStream))
	assert.NoError(t, snapshot.Close())
	assert.NoError(t, leaderDb.Close())
	assert.NoError(t, leaderKvFactory.Close())
	assert.EqualValues(t, 0, fc.CommitOffset())

	// A new stream appends the next entry, without committing it yet
	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()
	req := createAddRequest(t, 1, 1, map[string]string{"k": "v1"}, 0)
	req.CumulativeAcksSupported = true
	stream.AddRequest(req)
	assert.EqualValues(t, 1, stream.GetResponse().Offset)

	close(walFactory.resume)
	<-walFactory.done
	assert.Never(t, func() bool {
		return fc.CommitOffset() != 0
	}, 500*time.Millisecond, 10*time.Millisecond)

	// A stuck applier would make fc.Close() hang
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
	require.Eventually(t, func() bool {
		return fc.CommitOffset() == 1
	}, 10*time.Second, 10*time.Millisecond)
	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v1"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// countingWalFactory wraps the follower WAL to count how many times the state
// applier reads each entry.
type countingWalFactory struct {
	wal.Factory
	sync.Mutex
	reads map[int64]int
	// failedReaders is the number of the next readers that fail to open
	failedReaders atomic.Int32
}

func (f *countingWalFactory) NewWal(namespace string, shard int64, provider wal.CommitOffsetProvider) (wal.Wal, error) {
	w, err := f.Factory.NewWal(namespace, shard, provider)
	if err != nil {
		return nil, err
	}
	return &countingWal{Wal: w, factory: f}, nil
}

func (f *countingWalFactory) readsOf(offset int64) int {
	f.Lock()
	defer f.Unlock()
	return f.reads[offset]
}

type countingWal struct {
	wal.Wal
	factory *countingWalFactory
}

// NewReader is only used by the follower state applier.
func (w *countingWal) NewReader(after int64) (wal.Reader, error) {
	if w.factory.failedReaders.Add(-1) >= 0 {
		return nil, errors.New("failed to open the reader")
	}
	r, err := w.Wal.NewReader(after)
	if err != nil {
		return nil, err
	}
	return &countingReader{Reader: r, factory: w.factory}, nil
}

type countingReader struct {
	wal.Reader
	factory *countingWalFactory
}

func (r *countingReader) ReadNext() (entry *proto.LogEntry, previousCrc uint32, entryCrc uint32, err error) {
	entry, previousCrc, entryCrc, err = r.Reader.ReadNext()
	if err == nil {
		r.factory.Lock()
		r.factory.reads[entry.Offset]++
		r.factory.Unlock()
	}
	return entry, previousCrc, entryCrc, err
}

func newCountingFollower(t *testing.T) (FollowerController, kvstore.Factory, *countingWalFactory) {
	t.Helper()
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := &countingWalFactory{
		Factory: newTestWalFactory(t),
		reads:   map[int64]int{},
	}

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	_, err = fc.Truncate(&proto.TruncateRequest{
		Term:        1,
		HeadEntryId: &proto.EntryId{Term: 1, Offset: wal.InvalidOffset},
	})
	require.NoError(t, err)
	return fc, kvFactory, walFactory
}

// The follower applies the entries it receives from the leader as they are,
// without reading them back from the WAL.
func TestFollower_AppliesReceivedEntriesWithoutReadingWal(t *testing.T) {
	fc, kvFactory, walFactory := newCountingFollower(t)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	// One write at a time: each entry carries the commit offset of the entry
	// before it, which the follower applies before the next entry comes
	const entries = 10
	for i := int64(0); i < entries; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"k": fmt.Sprintf("v%d", i)}, i-1))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
		assert.Eventually(t, func() bool {
			return fc.CommitOffset() == i-1
		}, 10*time.Second, 10*time.Millisecond)
	}
	// Then commit the last entry, with no new entry to carry the commit offset
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: entries - 1})
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == entries-1
	}, 10*time.Second, 10*time.Millisecond)

	for i := int64(0); i < entries; i++ {
		assert.Zerof(t, walFactory.readsOf(i), "reads of the entry at offset %d", i)
	}
	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte(fmt.Sprintf("v%d", entries-1)), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// The state applier reads from the WAL the entries that the stream doesn't
// keep, e.g. those appended by a previous stream. The WAL head is then past
// the commit offset: the state applier must stop at the commit offset, as
// reading on would only read the next entry to discard it, and the next pass
// would read it again.
func TestFollower_ReadsEachCommittedEntryOnce(t *testing.T) {
	fc, kvFactory, walFactory := newCountingFollower(t)

	const entries = 10
	stream := rpc.NewMockServerReplicateStream()
	appendDone := make(chan error, 1)
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	for i := int64(0); i < entries; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"k": fmt.Sprintf("v%d", i)}, wal.InvalidOffset))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	// A new stream commits the entries one at a time
	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()
	for i := int64(0); i < entries; i++ {
		stream.AddRequest(&proto.Append{Term: 1, CommitOffset: i})
		assert.Eventually(t, func() bool {
			return fc.CommitOffset() == i
		}, 10*time.Second, 10*time.Millisecond)
	}

	for i := int64(0); i < entries; i++ {
		assert.Equalf(t, 1, walFactory.readsOf(i), "reads of the entry at offset %d", i)
	}
	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte(fmt.Sprintf("v%d", entries-1)), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// The state applier retries an apply that failed, without waiting for the
// leader to advertise a new commit offset.
func TestFollowerStateApplierRetriesFailedApply(t *testing.T) {
	fc, kvFactory, walFactory := newCountingFollower(t)

	// An entry appended by a previous stream, which the state applier reads
	// from the WAL
	stream := rpc.NewMockServerReplicateStream()
	appendDone := make(chan error, 1)
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"k": "v"}, wal.InvalidOffset))
	assert.EqualValues(t, 0, stream.GetResponse().Offset)
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	// The leader commits it once, and the first read of the WAL fails
	walFactory.failedReaders.Store(1)
	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 0})
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 0
	}, 10*time.Second, 10*time.Millisecond)
	// The failure was injected
	assert.Less(t, walFactory.failedReaders.Load(), int32(0))

	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// The stream keeps a bounded number of entries: the state applier reads the
// entries past the bound from the WAL, once.
func TestFollower_ReadsEntriesPastAppendedBoundFromWal(t *testing.T) {
	fc, kvFactory, walFactory := newCountingFollower(t)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()

	// The leader commits the entries only once it has sent them all
	const entries = maxAppendedEntries + 10
	for i := int64(0); i < entries; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{"k": fmt.Sprintf("v%d", i)}, wal.InvalidOffset))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: entries - 1})
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == entries-1
	}, 10*time.Second, 10*time.Millisecond)

	for i := int64(0); i < entries; i++ {
		expectedReads := 0
		if i >= maxAppendedEntries {
			expectedReads = 1
		}
		assert.Equalf(t, expectedReads, walFactory.readsOf(i), "reads of the entry at offset %d", i)
	}
	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte(fmt.Sprintf("v%d", entries-1)), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// laggingSyncWalFactory wraps the follower WAL so that a test can hold back
// the offset it reports as synced, like a slow disk.
type laggingSyncWalFactory struct {
	wal.Factory
	maxSyncedOffset atomic.Int64
}

func (f *laggingSyncWalFactory) NewWal(namespace string, shard int64,
	provider wal.CommitOffsetProvider) (wal.Wal, error) {
	w, err := f.Factory.NewWal(namespace, shard, provider)
	if err != nil {
		return nil, err
	}
	return &laggingSyncWal{Wal: w, factory: f}, nil
}

type laggingSyncWal struct {
	wal.Wal
	factory *laggingSyncWalFactory
}

func (w *laggingSyncWal) LastOffset() int64 {
	return min(w.Wal.LastOffset(), w.factory.maxSyncedOffset.Load())
}

// The leader can commit an entry with the other followers before this follower
// syncs it: the follower applies the entry only once synced, as if it read it
// from the WAL.
func TestFollower_AppliesEntriesOnceSynced(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := &laggingSyncWalFactory{Factory: newTestWalFactory(t)}
	walFactory.maxSyncedOffset.Store(0)

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId,
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()
	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"k": "v0"}, wal.InvalidOffset))
	stream.AddRequest(createAddRequest(t, 1, 1, map[string]string{"k": "v1"}, 1))
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 0
	}, 10*time.Second, 10*time.Millisecond)
	assert.Never(t, func() bool {
		return fc.CommitOffset() == 1
	}, 500*time.Millisecond, 10*time.Millisecond)

	walFactory.maxSyncedOffset.Store(math.MaxInt64)
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 1
	}, 10*time.Second, 10*time.Millisecond)
	dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: "k", IncludeValue: true})
	assert.NoError(t, err)
	assert.Equal(t, []byte("v1"), dbRes.Value)

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// A new leader can truncate the entries that a stream appended, and replace
// them with its own: the state applier must apply the entries of the new
// leader, not the ones the closed stream kept. It reads from the WAL the
// entries it kept from the previous leader, and only those.
func TestFollower_AppliesEntriesReplacedAfterTruncate(t *testing.T) {
	fc, kvFactory, walFactory := newCountingFollower(t)

	stream := rpc.NewMockServerReplicateStream()
	appendDone := make(chan error, 1)
	go func() {
		appendDone <- fc.AppendEntries(stream, 1)
	}()
	for i := int64(0); i < 5; i++ {
		stream.AddRequest(createAddRequest(t, 1, i, map[string]string{fmt.Sprintf("k%d", i): "term-1"}, wal.InvalidOffset))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}
	close(stream.Requests)
	assert.NoError(t, <-appendDone)

	// The new leader only has the first two entries
	_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	_, err = fc.Truncate(&proto.TruncateRequest{
		Term:        2,
		HeadEntryId: &proto.EntryId{Term: 1, Offset: 1},
	})
	require.NoError(t, err)

	stream = rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled due to fc.Close() below
		assert.ErrorIs(t, fc.AppendEntries(stream, 2), context.Canceled)
		stream.Cancel()
	}()
	for i := int64(2); i < 5; i++ {
		stream.AddRequest(createAddRequest(t, 2, i, map[string]string{fmt.Sprintf("k%d", i): "term-2"}, 4))
		assert.EqualValues(t, i, stream.GetResponse().Offset)
	}
	assert.Eventually(t, func() bool {
		return fc.CommitOffset() == 4
	}, 10*time.Second, 10*time.Millisecond)

	for i := 0; i < 5; i++ {
		expected, expectedReads := "term-1", 1
		if i >= 2 {
			expected, expectedReads = "term-2", 0
		}
		dbRes, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: fmt.Sprintf("k%d", i), IncludeValue: true})
		assert.NoError(t, err)
		assert.Equalf(t, []byte(expected), dbRes.Value, "value of k%d", i)
		assert.Equalf(t, expectedReads, walFactory.readsOf(int64(i)), "reads of the entry at offset %d", i)
	}

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// heldSyncWalFactory creates wals whose syncs wait while the syncs are held,
// like on a slow disk: the entries appended meanwhile are not synced yet.
type heldSyncWalFactory struct {
	wal.Factory
	held atomic.Pointer[chan struct{}]
}

func (f *heldSyncWalFactory) NewWal(namespace string, shard int64,
	provider wal.CommitOffsetProvider) (wal.Wal, error) {
	w, err := f.Factory.NewWal(namespace, shard, provider)
	if err != nil {
		return nil, err
	}
	return &heldSyncWal{Wal: w, factory: f}, nil
}

// holdSyncs holds back the syncs, until release is called.
func (f *heldSyncWalFactory) holdSyncs() (release func()) {
	held := make(chan struct{})
	f.held.Store(&held)
	return func() {
		f.held.Store(nil)
		close(held)
	}
}

type heldSyncWal struct {
	wal.Wal
	factory *heldSyncWalFactory
}

func (w *heldSyncWal) Sync(ctx context.Context) error {
	if held := w.factory.held.Load(); held != nil {
		select {
		case <-*held:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return w.Wal.Sync(ctx)
}

// The head entry that a new term reports is what the coordinator elects the
// next leader by, and what that leader truncates the followers to. The stream
// of the old leader can leave entries appended to the wal and not synced yet:
// the head must cover them. Otherwise a new leader that doesn't have them
// doesn't truncate them either, and the follower takes the entries that the
// new leader sends at those offsets for duplicates, and acks them.
func TestFollower_NewTermWaitsForPendingSyncs(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := &heldSyncWalFactory{Factory: wal.NewWalFactory(&wal.FactoryOptions{
		BaseWalDir:  t.TempDir(),
		SegmentSize: 128 * 1024,
		SyncData:    true,
	})}

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId,
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)

	stream := rpc.NewMockServerReplicateStream()
	go func() {
		// cancelled by the new term below
		assert.ErrorIs(t, fc.AppendEntries(stream, 1), context.Canceled)
		stream.Cancel()
	}()
	stream.AddRequest(createAddRequest(t, 1, 0, map[string]string{"a": "0"}, wal.InvalidOffset))
	assert.EqualValues(t, 0, stream.GetResponse().Offset)

	// The entry 1 is appended, and not synced when the new term comes
	release := walFactory.holdSyncs()
	stream.AddRequest(createAddRequest(t, 1, 1, map[string]string{"a": "1"}, wal.InvalidOffset))
	require.Eventually(t, func() bool {
		st, err := fc.GetStatus(&proto.GetStatusRequest{})
		return err == nil && st.HeadOffset == 1
	}, 10*time.Second, 10*time.Millisecond)

	newTerm := make(chan *proto.NewTermResponse, 1)
	go func() {
		res, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
		assert.NoError(t, err)
		newTerm <- res
	}()
	assert.Never(t, func() bool { return len(newTerm) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
		"the new term did not wait for the sync of the entry")

	release()
	select {
	case res := <-newTerm:
		assertProtoEqual(t, &proto.EntryId{Term: 1, Offset: 1}, res.GetHeadEntryId())
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the new term did not return")
	}

	assert.NoError(t, fc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestFollowerControllerCheckpointReadsTheDatabase(t *testing.T) {
	var shardId int64
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := wal.NewWalFactory(&wal.FactoryOptions{BaseWalDir: t.TempDir()})
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, shardId, walFactory, kvFactory, nil)
	require.NoError(t, err)

	checkpoint, err := fc.Checkpoint()
	require.NoError(t, err)
	commitOffset, term, err := database.ReadCheckpoint(checkpoint.BasePath())
	require.NoError(t, err)
	assert.EqualValues(t, wal.InvalidOffset, commitOffset)
	assert.EqualValues(t, wal.InvalidTerm, term)
	require.NoError(t, checkpoint.Close())

	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 4})
	require.NoError(t, err)
	checkpoint, err = fc.Checkpoint()
	require.NoError(t, err)
	_, term, err = database.ReadCheckpoint(checkpoint.BasePath())
	require.NoError(t, err)
	assert.EqualValues(t, 4, term, "the term is recorded in the database")
	require.NoError(t, checkpoint.Close())

	// The database is still the one of the checkpoint
	require.NoError(t, fc.WithDatabase(checkpoint.Generation, func(dir string) error {
		assert.Equal(t, kvFactory.DatabaseDir(constant.DefaultNamespace, shardId), dir)
		return nil
	}))
	assert.ErrorIs(t, fc.WithDatabase(checkpoint.Generation+1, func(string) error { return nil }),
		errs.ErrUnavailable, "a checkpoint of a database since replaced")

	require.NoError(t, fc.Close())
	_, err = fc.Checkpoint()
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorIs(t, fc.WithDatabase(checkpoint.Generation, func(string) error { return nil }),
		constant.ErrResourceUnavailable)
}

func TestFollowerControllerCheckpointReturnsSnapshotError(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)
	snapshotErr := errors.New("snapshot failed")
	kvFactory.setHooks(func(h *kvHooks) { h.snapshot = func() error { return snapshotErr } })

	checkpoint, err := fc.Checkpoint()
	assert.ErrorIs(t, err, snapshotErr)
	assert.Nil(t, checkpoint)

	kvFactory.setHooks(func(h *kvHooks) { h.snapshot = nil })
	assert.NoError(t, fc.Close())
}

// A follower created with the options of a new term applies them to the
// database it opens, before it gets the new term itself.
func TestFollowerControllerNewFollowerControllerAppliesNewTermOptions(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)
	require.NoError(t, fc.Close())

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory,
		&proto.NewTermOptions{EnableNotifications: false})
	require.NoError(t, err)
	assert.EqualValues(t, 1, fc.Term())
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	_, err = fc.(*followerController).db.ReadNextNotifications(context.Background(), 0)
	assert.ErrorIs(t, err, errs.ErrUnavailable)

	assert.NoError(t, fc.Close())
}

// A follower created with the options of a new term opens its database with
// the key sorting of the term.
func TestFollowerControllerNewFollowerControllerOpensDatabaseWithTermKeySorting(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory,
		&proto.NewTermOptions{KeySorting: proto.KeySortingType_NATURAL})
	require.NoError(t, err)
	assert.True(t, sortsNaturally(fc))

	assert.NoError(t, fc.Close())
}

func TestFollowerControllerNewFollowerControllerFailsWhenDatabaseOpenFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	kvFactory.setHooks(func(h *kvHooks) { h.newKV = func() error { return errors.New("open failed") } })

	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	assert.ErrorContains(t, err, "open failed")
	assert.Nil(t, fc)
}

// A follower that can't read the state of its database fails, and closes the
// database: a leaked database would hold the Pebble lock.
func TestFollowerControllerNewFollowerControllerFailsOnCorruptState(t *testing.T) {
	for _, key := range []string{"term", "commit-offset"} {
		t.Run(key, func(t *testing.T) {
			walFactory, kvFactory := newHookFactories(t)
			kv, err := kvFactory.NewKV(constant.DefaultNamespace, 0, proto.KeySortingType_HIERARCHICAL)
			require.NoError(t, err)
			batch := kv.NewWriteBatch()
			require.NoError(t, batch.Put(constant.InternalKeyPrefix+key, []byte{0xff, 0xff}))
			require.NoError(t, batch.Commit())
			require.NoError(t, batch.Close())
			require.NoError(t, kv.Close())

			fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory,
				kvFactory, nil)
			assert.Error(t, err)
			assert.Nil(t, fc)

			kv, err = kvFactory.NewKV(constant.DefaultNamespace, 0, proto.KeySortingType_HIERARCHICAL)
			require.NoError(t, err, "the database was left open")
			assert.NoError(t, kv.Close())
		})
	}
}

func TestFollowerControllerCloseReportsWalCloseError(t *testing.T) {
	logs := &logCapture{}
	defaultLogger := slog.Default()
	slog.SetDefault(slog.New(logs))
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)
	slog.SetDefault(defaultLogger)

	walFactory.setHooks(func(h *walHooks) { h.close = func() error { return errors.New("close failed") } })
	assert.ErrorContains(t, fc.Close(), "close failed")
	assert.True(t, logs.has("Follower controller closed with error"))
	assert.False(t, logs.has("Follower controller closed"))
	// Closing again is a no-op
	assert.NoError(t, fc.Close())
}

// The WAL trimming doesn't wait for a writer holding the lock of the follower:
// it retries later.
func TestFollowerControllerFlushDatabaseFailsWhileBusy(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)
	fci := fc.(*followerController)

	fci.rwMutex.Lock()
	err := fci.FlushDatabase()
	fci.rwMutex.Unlock()
	assert.ErrorIs(t, err, constant.ErrResourceConflict)
	assert.NoError(t, fci.FlushDatabase())

	assert.NoError(t, fc.Close())
}

func TestFollowerControllerAppendEntriesRejectsNotMember(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	require.NoError(t, err)

	assert.ErrorIs(t, fc.AppendEntries(rpc.NewMockServerReplicateStream(), 1), constant.ErrNodeIsNotMember)
	assert.NoError(t, fc.Close())
}

func TestFollowerControllerRejectsRequestsOnceClosed(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)
	require.NoError(t, fc.Close())

	assert.ErrorIs(t, fc.AppendEntries(rpc.NewMockServerReplicateStream(), 1), constant.ErrResourceConflict)
	assert.ErrorIs(t, fc.InstallSnapshot(rpc.NewMockServerSendSnapshotStream()), constant.ErrResourceConflict)
	_, err := fc.GetStatus(&proto.GetStatusRequest{})
	assert.ErrorIs(t, err, constant.ErrResourceConflict)
	_, err = fc.Delete(&proto.DeleteShardRequest{Term: 1})
	assert.ErrorIs(t, err, constant.ErrResourceConflict)
}

// A request waiting for the lock of the follower while it closes is rejected
// once it gets the lock.
func TestFollowerControllerRejectsRequestsClosedWhileWaitingForTheLock(t *testing.T) {
	for _, test := range []struct {
		name string
		call func(fc FollowerController) error
	}{
		{"append-entries", func(fc FollowerController) error {
			return fc.AppendEntries(rpc.NewMockServerReplicateStream(), 1)
		}},
		{"new-term", func(fc FollowerController) error {
			_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
			return err
		}},
		{"truncate", func(fc FollowerController) error {
			_, err := fc.Truncate(&proto.TruncateRequest{Term: 1, HeadEntryId: &proto.EntryId{Term: 1, Offset: 0}})
			return err
		}},
		{"install-snapshot", func(fc FollowerController) error {
			return fc.InstallSnapshot(newSnapshotStream(nil))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFactory, kvFactory := newHookFactories(t)
			fc := newFencedFollower(t, walFactory, kvFactory)
			fci := fc.(*followerController)

			fci.rwMutex.RLock()
			callErr := make(chan error, 1)
			go func() { callErr <- test.call(fc) }()
			require.Eventually(t, writerIsWaiting(fci), 10*time.Second, time.Millisecond)
			closeErr := make(chan error, 1)
			go func() { closeErr <- fc.Close() }()
			require.Eventually(t, fci.closed.Load, 10*time.Second, time.Millisecond)
			fci.rwMutex.RUnlock()

			assert.ErrorIs(t, <-callErr, constant.ErrResourceConflict)
			assert.NoError(t, <-closeErr)
		})
	}
}

func TestFollowerControllerNewTermFailsWhenTermUpdateFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	kvFactory.setHooks(func(h *kvHooks) { h.flush = func() error { return errors.New("flush failed") } })
	_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "flush failed")
	assert.EqualValues(t, 1, fc.Term())

	kvFactory.setHooks(func(h *kvHooks) { h.flush = nil })
	assert.NoError(t, fc.Close())
}

func TestFollowerControllerNewTermFailsWhenWalSyncFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	walFactory.setHooks(func(h *walHooks) { h.sync = func() error { return errors.New("sync failed") } })
	_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "sync failed")

	walFactory.setHooks(func(h *walHooks) { h.sync = nil })
	assert.NoError(t, fc.Close())
}

func TestFollowerControllerNewTermFailsWhenHeadEntryReadFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	walFactory.setHooks(func(h *walHooks) { h.newReverseReader = func() error { return errors.New("read failed") } })
	_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "read failed")

	walFactory.setHooks(func(h *walHooks) { h.newReverseReader = nil })
	assert.NoError(t, fc.Close())
}

// A new term that waits for the lock of the follower while it gets fenced in
// a higher term is rejected once it gets the lock.
func TestFollowerControllerNewTermRejectsTermFencedWhileWaitingForTheLock(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)
	fci := fc.(*followerController)

	fci.rwMutex.RLock()
	newTermErr := make(chan error, 1)
	go func() {
		_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
		newTermErr <- err
	}()
	require.Eventually(t, writerIsWaiting(fci), 10*time.Second, time.Millisecond)
	fci.term.Store(3)
	fci.rwMutex.RUnlock()

	assert.ErrorIs(t, <-newTermErr, constant.ErrInvalidTerm)
	assert.EqualValues(t, 3, fc.Term())
	assert.NoError(t, fc.Close())
}

// A follower created without options, e.g. for a stream of the leader that
// reaches the node before the new term of the coordinator, opens an empty
// database with the default key sorting. The new term converts the database to
// its own key sorting, which the database keeps when it opens again.
func TestFollowerControllerNewTermConvertsDatabaseToTermKeySorting(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	require.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())
	assert.False(t, sortsNaturally(fc))

	natural := &proto.NewTermOptions{KeySorting: proto.KeySortingType_NATURAL}
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1, Options: natural})
	require.NoError(t, err)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.True(t, sortsNaturally(fc))

	// A new term without a key sorting, or with the same one, leaves the
	// database open
	kvFactory.setHooks(func(h *kvHooks) { h.newKV = func() error { return errors.New("reopened") } })
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 3, Options: natural})
	require.NoError(t, err)
	kvFactory.setHooks(func(h *kvHooks) { h.newKV = nil })
	assert.NoError(t, fc.Close())

	fc, err = NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 3, fc.Term())
	assert.True(t, sortsNaturally(fc))
	assert.NoError(t, fc.Close())
}

// A follower converts a database that holds records too, and applies the next
// entries of the leader to the converted database.
func TestFollowerControllerNewTermConvertsDatabaseWithRecords(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)
	appendUncommittedEntries(t, fc, 2)
	stream, closeStream := openStream(t, fc)
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
	require.Eventually(t, func() bool { return fc.CommitOffset() == 1 }, 10*time.Second, 10*time.Millisecond)
	closeStream()

	_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2,
		Options: &proto.NewTermOptions{KeySorting: proto.KeySortingType_NATURAL}})
	require.NoError(t, err)
	assert.True(t, sortsNaturally(fc))
	assert.EqualValues(t, 1, fc.CommitOffset())
	assert.Equal(t, "1", readValue(t, fc, "a"))

	_, err = fc.Truncate(&proto.TruncateRequest{Term: 2, HeadEntryId: &proto.EntryId{Term: 1, Offset: 1}})
	require.NoError(t, err)
	stream = rpc.NewMockServerReplicateStream()
	appendErr := make(chan error, 1)
	go func() { appendErr <- fc.AppendEntries(stream, 2) }()
	stream.AddRequest(createAddRequest(t, 2, 2, map[string]string{"a": "2"}, 2))
	require.Eventually(t, func() bool { return fc.CommitOffset() == 2 }, 10*time.Second, 10*time.Millisecond)
	stream.Cancel()
	assert.ErrorIs(t, <-appendErr, context.Canceled)
	assert.Equal(t, "2", readValue(t, fc, "a"))

	assert.NoError(t, fc.Close())
}

// A follower that fails to convert its database to the key sorting of a new
// term keeps the database as it is, and converts it at the next new term.
func TestFollowerControllerNewTermRecoversFromFailedConversion(t *testing.T) {
	natural := &proto.NewTermOptions{KeySorting: proto.KeySortingType_NATURAL}
	for _, test := range []struct {
		name string
		fail func(hooks *hookKVFactory, kvFactory *closeFailingKVFactory)
		err  string
	}{
		{"flush", func(hooks *hookKVFactory, _ *closeFailingKVFactory) {
			hooks.setHooks(func(h *kvHooks) { h.flush = func() error { return errors.New("flush failed") } })
		}, "flush failed"},
		{"close", func(_ *hookKVFactory, kvFactory *closeFailingKVFactory) {
			kvFactory.failNextClose.Store(true)
		}, "leaked iterators"},
		{"open", func(hooks *hookKVFactory, _ *closeFailingKVFactory) {
			// The open that converts the database fails, not the one that
			// recovers it
			var opens atomic.Int64
			hooks.setHooks(func(h *kvHooks) {
				h.newKV = func() error {
					if opens.Add(1) == 1 {
						return errors.New("open failed")
					}
					return nil
				}
			})
		}, "open failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFactory, hooks := newHookFactories(t)
			kvFactory := &closeFailingKVFactory{Factory: hooks}
			fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory,
				nil)
			require.NoError(t, err)

			test.fail(hooks, kvFactory)
			_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1, Options: natural})
			assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
			assert.ErrorContains(t, err, test.err)
			assert.Equal(t, proto.ServingStatus_NOT_MEMBER, fc.Status())
			assert.False(t, sortsNaturally(fc))

			hooks.setHooks(func(h *kvHooks) { *h = kvHooks{} })
			_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1, Options: natural})
			require.NoError(t, err)
			assert.True(t, sortsNaturally(fc))
			assert.NoError(t, fc.Close())
		})
	}
}

// A follower that fails to convert its database, and then to open it again, is
// left without a database.
func TestFollowerControllerNewTermFailsToRecoverDatabase(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	require.NoError(t, err)

	kvFactory.setHooks(func(h *kvHooks) { h.newKV = func() error { return errors.New("open failed") } })
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1,
		Options: &proto.NewTermOptions{KeySorting: proto.KeySortingType_NATURAL}})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "open failed")
	fci := fc.(*followerController)
	assert.Nil(t, fci.db)

	// Close needs the database: release the rest
	fci.cancel()
	fci.waitGroup.Wait()
	assert.NoError(t, fci.wal.Close())
}

// A follower that replicates from a leader is no longer fenced: it can't get
// truncated, nor install a snapshot.
func TestFollowerControllerRejectsTruncateAndSnapshotWhileReplicating(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	stream := rpc.NewMockServerReplicateStream()
	appendErr := make(chan error, 1)
	go func() { appendErr <- fc.AppendEntries(stream, 1) }()
	require.Eventually(t, closeChanIsNotNil(fc), 10*time.Second, 10*time.Millisecond)

	_, err := fc.Truncate(&proto.TruncateRequest{Term: 1, HeadEntryId: &proto.EntryId{Term: 1, Offset: 0}})
	assert.ErrorIs(t, err, constant.ErrResourceConflict)
	assert.ErrorIs(t, fc.InstallSnapshot(rpc.NewMockServerSendSnapshotStream()), constant.ErrResourceConflict)

	stream.Cancel()
	assert.ErrorIs(t, <-appendErr, context.Canceled)
	assert.NoError(t, fc.Close())
}

func TestFollowerControllerTruncateFailsWhenWalTruncateFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	walFactory.setHooks(func(h *walHooks) { h.truncateLog = func() error { return errors.New("truncate failed") } })
	_, err := fc.Truncate(&proto.TruncateRequest{Term: 1, HeadEntryId: &proto.EntryId{Term: 1, Offset: 0}})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "truncate failed")

	assert.NoError(t, fc.Close())
}

// A truncation below the commit offset would remove entries applied in the
// database, which the follower wouldn't apply again once replaced: it refuses
// it, and keeps its wal.
func TestFollowerControllerTruncateRefusesBelowTheCommitOffset(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)
	appendUncommittedEntries(t, fc, 3)
	stream, closeStream := openStream(t, fc)
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
	require.Eventually(t, func() bool { return fc.CommitOffset() == 1 }, 10*time.Second, 10*time.Millisecond)
	closeStream()

	_, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	_, err = fc.Truncate(&proto.TruncateRequest{Term: 2, HeadEntryId: &proto.EntryId{Term: 1, Offset: 0}})
	assert.ErrorIs(t, err, constant.ErrResourceConflict)
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
	assert.EqualValues(t, 2, fc.(*followerController).wal.LastOffset())

	// Up to the commit offset, it truncates
	resp, err := fc.Truncate(&proto.TruncateRequest{Term: 2, HeadEntryId: &proto.EntryId{Term: 1, Offset: 1}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, resp.HeadEntryId.Offset)
	assert.EqualValues(t, 1, fc.(*followerController).wal.LastOffset())

	assert.NoError(t, fc.Close())
}

// A follower fenced with a new term reports the commit offset that the leader
// advertised, rather than the one it applied: its state applier keeps applying
// the entries up to it, and doesn't pass it, so the new leader can truncate the
// follower down to it.
func TestFollowerControllerNewTermReportsTheAdvertisedCommitOffset(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)
	appendUncommittedEntries(t, fc, 3)

	// The state applier can't read the entries to apply yet
	failReads := &atomic.Bool{}
	failReads.Store(true)
	walFactory.setHooks(func(h *walHooks) {
		h.readNext = func() error {
			if failReads.Load() {
				return errors.New("read failed")
			}
			return nil
		}
	})
	stream, closeStream := openStream(t, fc)
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
	require.Eventually(t, func() bool { return fc.(*followerController).advertisedCommitOffset.Load() == 1 },
		10*time.Second, 10*time.Millisecond)
	closeStream()

	res, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
	require.NoError(t, err)
	require.NotNil(t, res.CommitOffset)
	assert.EqualValues(t, 1, res.GetCommitOffset())
	assert.EqualValues(t, wal.InvalidOffset, fc.CommitOffset())

	// Fenced, it applies the entries up to the reported commit offset
	failReads.Store(false)
	require.Eventually(t, func() bool { return fc.CommitOffset() == 1 }, 10*time.Second, 10*time.Millisecond)

	// The new leader truncates it to the reported commit offset
	resp, err := fc.Truncate(&proto.TruncateRequest{Term: 2, HeadEntryId: &proto.EntryId{Offset: 1}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, resp.HeadEntryId.Offset)
	assert.EqualValues(t, 1, fc.CommitOffset())

	assert.NoError(t, fc.Close())
}

// The syncer of a stream wakes up the state applier once it syncs the entries,
// and a stream that closes can skip its last sync. The follower that a new term
// fences then reports the commit offset that the leader advertised last, with an
// entry or without: it applies the entries up to it.
func TestFollowerControllerNewTermWakesTheStateApplier(t *testing.T) {
	for _, test := range []struct {
		name string
		// The last append of the leader, which advertises the commit offset 1
		advertisement *proto.Append
	}{
		{"entry", createAddRequest(t, 1, 2, map[string]string{"a": "2"}, 1)},
		{"entry-less", &proto.Append{Term: 1, CommitOffset: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			walFactory := &heldSyncWalFactory{Factory: newTestWalFactory(t)}
			fc := newReplicatingFollower(t, walFactory, kvFactory)

			// The stream closes before it syncs any entry: no sync round wakes up
			// the state applier
			release := walFactory.holdSyncs()
			stream, closeStream := openStream(t, fc)
			for offset := int64(0); offset < 2; offset++ {
				stream.AddRequest(createAddRequest(t, 1, offset, map[string]string{"a": fmt.Sprint(offset)},
					wal.InvalidOffset))
			}
			stream.AddRequest(test.advertisement)
			require.Eventually(t, func() bool { return fc.(*followerController).advertisedCommitOffset.Load() == 1 },
				10*time.Second, 10*time.Millisecond)
			closeStream()
			release()

			res, err := fc.NewTerm(&proto.NewTermRequest{Term: 2})
			require.NoError(t, err)
			assert.EqualValues(t, 1, res.GetCommitOffset())
			require.Eventually(t, func() bool { return fc.CommitOffset() == 1 }, 10*time.Second, 10*time.Millisecond)
			assert.Equal(t, "1", readValue(t, fc, "a"))

			assert.NoError(t, fc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

// The state applier retries the committed entries that it fails to read from
// the WAL, once the leader sends its next request.
func TestFollowerControllerStateApplierRetriesWalReadFailures(t *testing.T) {
	for _, test := range []struct {
		name     string
		err      error
		setFault func(h *walHooks, fault func() error)
	}{
		{"open", errors.New("open failed"), func(h *walHooks, fault func() error) { h.newReader = fault }},
		{"read", errors.New("read failed"), func(h *walHooks, fault func() error) { h.readNext = fault }},
		{"reader-closed", errs.ErrAlreadyClosed, func(h *walHooks, fault func() error) { h.readNext = fault }},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFactory, kvFactory := newHookFactories(t)
			fc := newReplicatingFollower(t, walFactory, kvFactory)
			appendUncommittedEntries(t, fc, 2)

			var calls atomic.Int64
			walFactory.setHooks(func(h *walHooks) {
				test.setFault(h, func() error {
					if calls.Add(1) == 1 {
						return test.err
					}
					return nil
				})
			})

			stream, closeStream := openStream(t, fc)
			stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
			require.Eventually(t, func() bool { return calls.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
			assert.EqualValues(t, wal.InvalidOffset, fc.CommitOffset())

			// It retries with the next request of the leader
			stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
			assert.Eventually(t, func() bool { return fc.CommitOffset() == 1 }, 10*time.Second, 10*time.Millisecond)

			closeStream()
			assert.NoError(t, fc.Close())
		})
	}
}

// A failure to close a WAL reader doesn't fail the entries applied.
func TestFollowerControllerStateApplierIgnoresReaderCloseError(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)
	appendUncommittedEntries(t, fc, 2)

	var closes atomic.Int64
	walFactory.setHooks(func(h *walHooks) {
		h.closeReader = func() error {
			closes.Add(1)
			return errors.New("close failed")
		}
	})

	stream, closeStream := openStream(t, fc)
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 1})
	assert.Eventually(t, func() bool { return fc.CommitOffset() == 1 }, 10*time.Second, 10*time.Millisecond)
	assert.Eventually(t, func() bool { return closes.Load() == 1 }, 10*time.Second, 10*time.Millisecond)

	closeStream()
	assert.NoError(t, fc.Close())
}

// An entry that the state applier fails to apply, from the stream or from the
// WAL, doesn't move the commit offset, and gets read again from the WAL.
func TestFollowerControllerStateApplierRetriesEntriesFailingToApply(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)

	var reads atomic.Int64
	walFactory.setHooks(func(h *walHooks) {
		h.readNext = func() error {
			reads.Add(1)
			return nil
		}
	})

	stream, closeStream := openStream(t, fc)
	stream.AddRequest(&proto.Append{
		Term:         1,
		Entry:        &proto.LogEntry{Term: 1, Offset: 0, Value: []byte{0xff, 0xff}},
		CommitOffset: 0,
	})
	assert.EqualValues(t, 0, stream.GetResponse().Offset)

	// The state applier retries with each request of the leader
	assert.Eventually(t, func() bool {
		stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 0})
		return reads.Load() >= 2
	}, 10*time.Second, 50*time.Millisecond)
	assert.EqualValues(t, wal.InvalidOffset, fc.CommitOffset())

	closeStream()
	assert.NoError(t, fc.Close())
}

func TestFollowerControllerProcessCommittedEntriesLoopStopsAfterMaxInclusive(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)
	appendUncommittedEntries(t, fc, 2)
	fci := fc.(*followerController)

	fci.rwMutex.RLock()
	snapshotGeneration := fci.snapshotGeneration
	reader, err := fci.wal.NewReader(0)
	fci.rwMutex.RUnlock()
	require.NoError(t, err)
	assert.NoError(t, fci.processCommittedEntriesLoop(reader, snapshotGeneration, 0))
	assert.NoError(t, reader.Close())
	assert.EqualValues(t, wal.InvalidOffset, fc.CommitOffset())

	assert.NoError(t, fc.Close())
}

func TestFollowerControllerProcessCommittedEntriesLoopStopsAtWalEnd(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newReplicatingFollower(t, walFactory, kvFactory)
	appendUncommittedEntries(t, fc, 2)
	fci := fc.(*followerController)

	fci.rwMutex.RLock()
	snapshotGeneration := fci.snapshotGeneration
	reader, err := fci.wal.NewReader(1)
	fci.rwMutex.RUnlock()
	require.NoError(t, err)
	assert.NoError(t, fci.processCommittedEntriesLoop(reader, snapshotGeneration, 1))
	assert.NoError(t, reader.Close())
	assert.EqualValues(t, wal.InvalidOffset, fc.CommitOffset())

	assert.NoError(t, fc.Close())
}

func TestFollowerControllerInstallSnapshotEndsOnEmptyStream(t *testing.T) {
	for name, stream := range map[string]proto.OxiaLogReplication_SendSnapshotServer{
		"eof": &hookSnapshotStream{
			MockServerSendSnapshotStream: rpc.NewMockServerSendSnapshotStream(),
			recvErr:                      io.EOF,
		},
		"nil-chunk": newSnapshotStream(nil),
	} {
		t.Run(name, func(t *testing.T) {
			walFactory, kvFactory := newHookFactories(t)
			fc := newFencedFollower(t, walFactory, kvFactory)

			assert.NoError(t, fc.InstallSnapshot(stream))
			// The follower is left as it was
			assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())
			assert.EqualValues(t, 1, fc.Term())

			assert.NoError(t, fc.Close())
		})
	}
}

func TestFollowerControllerInstallSnapshotFailsWhenFirstChunkFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	err := fc.InstallSnapshot(&hookSnapshotStream{
		MockServerSendSnapshotStream: rpc.NewMockServerSendSnapshotStream(),
		recvErr:                      context.Canceled,
	})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "failed to read first snapshot chunk")
	assert.Equal(t, proto.ServingStatus_FENCED, fc.Status())

	assert.NoError(t, fc.Close())
}

// A snapshot install that fails leaves the follower with a database, from
// which the leader can install the snapshot again.
func TestFollowerControllerInstallSnapshotRecoversFromFailures(t *testing.T) {
	chunks := snapshotChunks(t, 1)
	require.Greater(t, len(chunks), 1)
	failing := func() error { return errors.New("injected") }
	failingOnce := func(call int64) func() error {
		var calls atomic.Int64
		return func() error {
			if calls.Add(1) == call {
				return errors.New("injected")
			}
			return nil
		}
	}
	for _, test := range []struct {
		name     string
		walHooks walHooks
		kvHooks  kvHooks
		err      string
	}{
		{"clear-wal", walHooks{clear: failing}, kvHooks{}, "failed to clear WAL"},
		{"new-loader", walHooks{}, kvHooks{newSnapshotLoader: failing}, "failed to create snapshot loader"},
		{"first-chunk", walHooks{}, kvHooks{addChunk: failing}, "failed to add snapshot chunk"},
		{"next-chunk", walHooks{}, kvHooks{addChunk: failingOnce(2)}, "failed to add snapshot chunk"},
		{"complete", walHooks{}, kvHooks{complete: failing}, "failed to complete snapshot"},
		{"open", walHooks{}, kvHooks{newKV: failingOnce(1)}, "failed to initialize database"},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFactory, kvFactory := newHookFactories(t)
			fc := newFencedFollower(t, walFactory, kvFactory)

			walFactory.setHooks(func(h *walHooks) { *h = test.walHooks })
			kvFactory.setHooks(func(h *kvHooks) { *h = test.kvHooks })
			err := fc.InstallSnapshot(newSnapshotStream(chunks))
			assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
			assert.ErrorContains(t, err, test.err)

			walFactory.setHooks(func(h *walHooks) { *h = walHooks{} })
			kvFactory.setHooks(func(h *kvHooks) { *h = kvHooks{} })
			require.NoError(t, fc.InstallSnapshot(newSnapshotStream(chunks)))
			assert.Equal(t, proto.ServingStatus_FOLLOWER, fc.Status())
			assert.EqualValues(t, 99, fc.CommitOffset())

			assert.NoError(t, fc.Close())
		})
	}
}

// A follower that fails to install a snapshot, and then to re-open its
// database, is left without a database.
func TestFollowerControllerInstallSnapshotFailsToRecoverDatabase(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	kvFactory.setHooks(func(h *kvHooks) { h.newKV = func() error { return errors.New("open failed") } })
	err := fc.InstallSnapshot(newSnapshotStream(snapshotChunks(t, 1)))
	assert.ErrorContains(t, err, "failed to initialize database")
	fci := fc.(*followerController)
	assert.Nil(t, fci.db)

	// Close needs the database: release the rest
	fci.cancel()
	fci.waitGroup.Wait()
	assert.NoError(t, fci.wal.Close())
}

func TestFollowerControllerInstallSnapshotFailsWhenSplitFilterFails(t *testing.T) {
	// The term is read when the database opens, then again by the filter
	var termReads atomic.Int64
	secondTermReadFails := func(key string) error {
		if key == constant.InternalKeyPrefix+"term" && termReads.Add(1) == 2 {
			return errors.New("read failed")
		}
		return nil
	}
	for _, test := range []struct {
		name  string
		hooks kvHooks
	}{
		{"filter", kvHooks{rangeScan: func() error { return errors.New("scan failed") }}},
		{"record", kvHooks{flush: func() error { return errors.New("flush failed") }}},
		{"read-term", kvHooks{get: secondTermReadFails}},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFactory, kvFactory := newHookFactories(t)
			fc := newFencedFollower(t, walFactory, kvFactory)
			fc.SetSplitHashRange(splitTestHashRange, nil, 1)

			kvFactory.setHooks(func(h *kvHooks) { *h = test.hooks })
			err := fc.InstallSnapshot(newSnapshotStream(snapshotChunks(t, 1)))
			assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
			assert.ErrorContains(t, err, "failed to filter snapshot for split")
			assert.NotEqual(t, proto.ServingStatus_FOLLOWER, fc.Status())

			kvFactory.setHooks(func(h *kvHooks) { *h = kvHooks{} })
			assert.NoError(t, fc.Close())
		})
	}
}

func TestFollowerControllerInstallSnapshotFailsWhenResponseFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	stream := &hookSnapshotStream{
		MockServerSendSnapshotStream: newSnapshotStream(snapshotChunks(t, 1)),
		sendErr:                      errors.New("send failed"),
	}
	err := fc.InstallSnapshot(stream)
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "failed to send snapshot response")
	assert.NotEqual(t, proto.ServingStatus_FOLLOWER, fc.Status())

	assert.NoError(t, fc.Close())
}

func TestFollowerControllerDeleteFailsWhenCloseFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	walFactory.setHooks(func(h *walHooks) { h.close = func() error { return errors.New("close failed") } })
	_, err := fc.Delete(&proto.DeleteShardRequest{Term: 1})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "close failed")
}

func TestFollowerControllerDeleteFailsWhenWalDeleteFails(t *testing.T) {
	walFactory, kvFactory := newHookFactories(t)
	fc := newFencedFollower(t, walFactory, kvFactory)

	walFactory.setHooks(func(h *walHooks) { h.delete = func() error { return errors.New("delete failed") } })
	_, err := fc.Delete(&proto.DeleteShardRequest{Term: 1})
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.ErrorContains(t, err, "delete failed")
}

// The state applier logs the entries it applies at the debug level.
func TestFollowerControllerStateApplierLogsAtDebugLevel(t *testing.T) {
	logs := &logCapture{}
	defaultLogger := slog.Default()
	slog.SetDefault(slog.New(logs))
	walFactory, kvFactory := newHookFactories(t)
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	slog.SetDefault(defaultLogger)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	_, err = fc.Truncate(&proto.TruncateRequest{
		Term:        1,
		HeadEntryId: &proto.EntryId{Term: 1, Offset: wal.InvalidOffset},
	})
	require.NoError(t, err)
	appendUncommittedEntries(t, fc, 1)

	stream, closeStream := openStream(t, fc)
	stream.AddRequest(&proto.Append{Term: 1, CommitOffset: 0})
	assert.Eventually(t, func() bool { return fc.CommitOffset() == 0 }, 10*time.Second, 10*time.Millisecond)
	assert.True(t, logs.has("Apply committed entries"))
	assert.True(t, logs.has("Reading entry"))

	closeStream()
	assert.NoError(t, fc.Close())
}

// newHookFactories returns a WAL factory and a database factory, which close
// at the end of the test, and let it inject failures.
func newHookFactories(t *testing.T) (*hookWalFactory, *hookKVFactory) {
	t.Helper()
	pebbleFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := &hookWalFactory{Factory: newTestWalFactory(t)}
	kvFactory := &hookKVFactory{Factory: pebbleFactory}
	t.Cleanup(func() {
		assert.NoError(t, kvFactory.Close())
		assert.NoError(t, walFactory.Close())
	})
	return walFactory, kvFactory
}

// newFencedFollower returns a follower of the shard 0, fenced in the term 1.
func newFencedFollower(t *testing.T, walFactory wal.Factory, kvFactory kvstore.Factory) FollowerController {
	t.Helper()
	fc, err := NewFollowerController(&option.StorageOptions{}, constant.DefaultNamespace, 0, walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = fc.NewTerm(&proto.NewTermRequest{Term: 1})
	require.NoError(t, err)
	return fc
}

// newReplicatingFollower returns a follower of the shard 0, which follows a
// leader of the term 1 from an empty WAL.
func newReplicatingFollower(t *testing.T, walFactory wal.Factory, kvFactory kvstore.Factory) FollowerController {
	t.Helper()
	fc := newFencedFollower(t, walFactory, kvFactory)
	_, err := fc.Truncate(&proto.TruncateRequest{
		Term:        1,
		HeadEntryId: &proto.EntryId{Term: 1, Offset: wal.InvalidOffset},
	})
	require.NoError(t, err)
	return fc
}

// appendUncommittedEntries replicates count entries, from the offset 0, in a
// stream that it closes: the follower reads them back from the WAL once
// committed.
func appendUncommittedEntries(t *testing.T, fc FollowerController, count int64) {
	t.Helper()
	stream := rpc.NewMockServerReplicateStream()
	appendErr := make(chan error, 1)
	go func() { appendErr <- fc.AppendEntries(stream, 1) }()
	for offset := int64(0); offset < count; offset++ {
		stream.AddRequest(createAddRequest(t, 1, offset, map[string]string{"a": fmt.Sprint(offset)}, wal.InvalidOffset))
	}
	for offset := int64(0); offset < count; offset++ {
		assert.Equal(t, offset, stream.GetResponse().Offset)
	}
	stream.Cancel()
	assert.ErrorIs(t, <-appendErr, context.Canceled)
}

// openStream opens a stream of the leader to the follower, and returns the
// function that closes it.
func openStream(t *testing.T, fc FollowerController) (*rpc.MockServerReplicateStream, func()) {
	t.Helper()
	stream := rpc.NewMockServerReplicateStream()
	appendErr := make(chan error, 1)
	go func() { appendErr <- fc.AppendEntries(stream, 1) }()
	return stream, func() {
		stream.Cancel()
		assert.ErrorIs(t, <-appendErr, context.Canceled)
	}
}

// sortsNaturally reports whether the database of the follower sorts the keys
// naturally: the hierarchical sorting puts /key/b before /key/a/1.
func sortsNaturally(fc FollowerController) bool {
	return fc.(*followerController).db.CompareKeys("/key/a/1", "/key/b") < 0
}

// readValue returns the value of a key in the database of the follower.
func readValue(t *testing.T, fc FollowerController, key string) string {
	t.Helper()
	res, err := fc.(*followerController).db.Get(&proto.GetRequest{Key: key, IncludeValue: true})
	require.NoError(t, err)
	require.Equal(t, proto.Status_OK, res.Status)
	return string(res.Value)
}

// snapshotChunks returns the chunks of a snapshot of the term, with the
// entries up to the offset 99.
func snapshotChunks(t *testing.T, term int64) []*proto.SnapshotChunk {
	t.Helper()
	snapshot := prepareTestDb(t, term)
	var chunks []*proto.SnapshotChunk
	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		require.NoError(t, err)
		chunks = append(chunks, &proto.SnapshotChunk{
			Term:       term,
			Name:       chunk.Name(),
			Content:    chunk.Content(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
		})
	}
	require.NoError(t, snapshot.Close())
	return chunks
}

// writerIsWaiting reports whether a writer waits for the lock of the follower,
// which a reader holds: the lock then rejects new readers.
func writerIsWaiting(fc *followerController) func() bool {
	return func() bool {
		if fc.rwMutex.TryRLock() {
			fc.rwMutex.RUnlock()
			return false
		}
		return true
	}
}

func newSnapshotStream(chunks []*proto.SnapshotChunk) *rpc.MockServerSendSnapshotStream {
	stream := rpc.NewMockServerSendSnapshotStream()
	for _, chunk := range chunks {
		stream.AddChunk(chunk)
	}
	close(stream.Chunks)
	return stream
}

// hookSnapshotStream fails the reception of the chunks with recvErr, and the
// response with sendErr, when set.
type hookSnapshotStream struct {
	*rpc.MockServerSendSnapshotStream
	recvErr error
	sendErr error
}

func (s *hookSnapshotStream) Recv() (*proto.SnapshotChunk, error) {
	if s.recvErr != nil {
		return nil, s.recvErr
	}
	return s.MockServerSendSnapshotStream.Recv()
}

func (s *hookSnapshotStream) SendAndClose(response *proto.SnapshotResponse) error {
	if s.sendErr != nil {
		return s.sendErr
	}
	return s.MockServerSendSnapshotStream.SendAndClose(response)
}

// walHooks inject failures in the WALs, and in their readers: a hook that
// returns an error fails the call. The hooks of the calls that release
// resources run after them.
type walHooks struct {
	sync             func() error
	truncateLog      func() error
	newReader        func() error
	newReverseReader func() error
	clear            func() error
	close            func() error
	delete           func() error
	readNext         func() error
	closeReader      func() error
}

type hookWalFactory struct {
	wal.Factory
	mu    sync.Mutex
	hooks walHooks
}

func (f *hookWalFactory) setHooks(set func(h *walHooks)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	set(&f.hooks)
}

func (f *hookWalFactory) getHooks() walHooks {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hooks
}

func (f *hookWalFactory) NewWal(namespace string, shard int64, provider wal.CommitOffsetProvider) (wal.Wal, error) {
	w, err := f.Factory.NewWal(namespace, shard, provider)
	if err != nil {
		return nil, err
	}
	return &hookWal{Wal: w, factory: f}, nil
}

func runHook(hook func() error) error {
	if hook == nil {
		return nil
	}
	return hook()
}

type hookWal struct {
	wal.Wal
	factory *hookWalFactory
}

func (w *hookWal) Sync(ctx context.Context) error {
	if err := runHook(w.factory.getHooks().sync); err != nil {
		return err
	}
	return w.Wal.Sync(ctx)
}

func (w *hookWal) TruncateLog(lastSafeEntry int64) (int64, error) {
	if err := runHook(w.factory.getHooks().truncateLog); err != nil {
		return wal.InvalidOffset, err
	}
	return w.Wal.TruncateLog(lastSafeEntry)
}

func (w *hookWal) NewReader(after int64) (wal.Reader, error) {
	if err := runHook(w.factory.getHooks().newReader); err != nil {
		return nil, err
	}
	r, err := w.Wal.NewReader(after)
	if err != nil {
		return nil, err
	}
	return &hookReader{Reader: r, factory: w.factory}, nil
}

func (w *hookWal) NewReverseReader() (wal.Reader, error) {
	if err := runHook(w.factory.getHooks().newReverseReader); err != nil {
		return nil, err
	}
	return w.Wal.NewReverseReader()
}

func (w *hookWal) Clear() error {
	if err := runHook(w.factory.getHooks().clear); err != nil {
		return err
	}
	return w.Wal.Clear()
}

func (w *hookWal) Close() error {
	return multierr.Append(w.Wal.Close(), runHook(w.factory.getHooks().close))
}

func (w *hookWal) Delete() error {
	return multierr.Append(w.Wal.Delete(), runHook(w.factory.getHooks().delete))
}

type hookReader struct {
	wal.Reader
	factory *hookWalFactory
}

func (r *hookReader) ReadNext() (entry *proto.LogEntry, previousCrc uint32, entryCrc uint32, err error) {
	if err = runHook(r.factory.getHooks().readNext); err != nil {
		return nil, 0, 0, err
	}
	return r.Reader.ReadNext()
}

func (r *hookReader) Close() error {
	return multierr.Append(r.Reader.Close(), runHook(r.factory.getHooks().closeReader))
}

// kvHooks inject failures in the databases, and in their snapshot loaders: a
// hook that returns an error fails the call.
type kvHooks struct {
	newKV             func() error
	newSnapshotLoader func() error
	flush             func() error
	snapshot          func() error
	rangeScan         func() error
	get               func(key string) error
	addChunk          func() error
	complete          func() error
}

type hookKVFactory struct {
	kvstore.Factory
	mu    sync.Mutex
	hooks kvHooks
}

func (f *hookKVFactory) setHooks(set func(h *kvHooks)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	set(&f.hooks)
}

func (f *hookKVFactory) getHooks() kvHooks {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hooks
}

func (f *hookKVFactory) NewKV(namespace string, shardId int64, keySorting proto.KeySortingType) (kvstore.KV, error) {
	if err := runHook(f.getHooks().newKV); err != nil {
		return nil, err
	}
	kv, err := f.Factory.NewKV(namespace, shardId, keySorting)
	if err != nil {
		return nil, err
	}
	return &hookKV{KV: kv, factory: f}, nil
}

func (f *hookKVFactory) NewSnapshotLoader(namespace string, shardId int64) (kvstore.SnapshotLoader, error) {
	if err := runHook(f.getHooks().newSnapshotLoader); err != nil {
		return nil, err
	}
	loader, err := f.Factory.NewSnapshotLoader(namespace, shardId)
	if err != nil {
		return nil, err
	}
	return &hookSnapshotLoader{SnapshotLoader: loader, factory: f}, nil
}

type hookKV struct {
	kvstore.KV
	factory *hookKVFactory
}

func (kv *hookKV) Flush() error {
	if err := runHook(kv.factory.getHooks().flush); err != nil {
		return err
	}
	return kv.KV.Flush()
}

func (kv *hookKV) Snapshot() (kvstore.Snapshot, error) {
	if err := runHook(kv.factory.getHooks().snapshot); err != nil {
		return nil, err
	}
	return kv.KV.Snapshot()
}

func (kv *hookKV) Get(key string, comparisonType kvstore.ComparisonType,
	opts kvstore.IteratorOpts) (string, []byte, io.Closer, error) {
	if hook := kv.factory.getHooks().get; hook != nil {
		if err := hook(key); err != nil {
			return "", nil, nil, err
		}
	}
	return kv.KV.Get(key, comparisonType, opts)
}

func (kv *hookKV) RangeScan(lowerBound, upperBound string,
	opts kvstore.IteratorOpts) (kvstore.KeyValueIterator, error) {
	if err := runHook(kv.factory.getHooks().rangeScan); err != nil {
		return nil, err
	}
	return kv.KV.RangeScan(lowerBound, upperBound, opts)
}

type hookSnapshotLoader struct {
	kvstore.SnapshotLoader
	factory *hookKVFactory
}

func (l *hookSnapshotLoader) AddChunk(fileName string, chunkIndex int32, chunkCount int32, content []byte) error {
	if err := runHook(l.factory.getHooks().addChunk); err != nil {
		return err
	}
	return l.SnapshotLoader.AddChunk(fileName, chunkIndex, chunkCount, content)
}

func (l *hookSnapshotLoader) Complete() error {
	if err := runHook(l.factory.getHooks().complete); err != nil {
		return err
	}
	return l.SnapshotLoader.Complete()
}
