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

package lead

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/dustin/go-humanize"
	"go.uber.org/multierr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/failpoint"
	"github.com/oxia-db/oxia/oxiad/dataserver/database"
	dataserverrpc "github.com/oxia-db/oxia/oxiad/dataserver/rpc"

	"github.com/oxia-db/oxia/oxiad/dataserver/wal"

	"github.com/oxia-db/oxia/common/process"
	time2 "github.com/oxia-db/oxia/common/time"

	"github.com/oxia-db/oxia/common/metric"
	"github.com/oxia-db/oxia/common/proto"
)

// FollowerCursor
// The FollowerCursor represents a cursor on the leader WAL that sends entries to a specific follower and receives a
// stream of acknowledgments from that follower.
type FollowerCursor interface {
	Close()

	ShardId() int64

	// LastPushed
	// The last entry that was sent to this follower
	LastPushed() int64

	// AckOffset The highest entry already acknowledged by this follower
	AckOffset() int64
}

type followerCursor struct {
	sync.Mutex

	term                    int64
	follower                string
	replicateStreamProvider dataserverrpc.ReplicateStreamProvider
	stream                  proto.OxiaLogReplication_ReplicateClient

	ackTracker  QuorumAckTracker
	cursorAcker CursorAcker
	wal         wal.Wal
	db          database.DB
	lastPushed  atomic.Int64
	ackOffset   atomic.Int64
	namespace   string
	shardId     int64
	// needsSnapshot tells that the follower can't tail the wal until it
	// installs a snapshot, even if the wal has every entry: it isn't a member
	// of the shard, or a snapshot has to replace its entries. Once the cursor
	// is started, only the goroutine of run accesses it.
	needsSnapshot bool

	backoff  backoff.BackOff
	closed   atomic.Bool
	ctx      context.Context
	cancel   context.CancelFunc
	latch    sync.WaitGroup
	log      *slog.Logger
	observer bool // true for split observer cursors
	// advertiseCommit makes the cursor advertise the commit offset advances
	// to a regular follower too, like to an observer: the term pins
	// FEATURE_COMMIT_ADVERTISEMENT, so the follower handles an entry-less
	// Append
	advertiseCommit bool
	splitHashRange  *proto.Int32HashRange // non-nil for split observer cursors
	// The range of the parent of a split, for split observer cursors, if the
	// coordinator sent it
	splitParentHashRange *proto.Int32HashRange

	snapshotsTransferTime     metric.LatencyHistogram
	snapshotsStartedCounter   metric.Counter
	snapshotsCompletedCounter metric.Counter
	snapshotsFailedCounter    metric.Counter
	snapshotsBytesSent        metric.Counter
}

func NewFollowerCursor( //nolint:revive
	follower string,
	term int64,
	namespace string,
	shardId int64,
	replicateStreamProvider dataserverrpc.ReplicateStreamProvider,
	ackTracker QuorumAckTracker,
	walObject wal.Wal,
	db database.DB,
	ackOffset int64,
	advertiseCommit bool,
	needsSnapshot bool) (FollowerCursor, error) {
	labels := map[string]any{
		"namespace": namespace,
		"shard":     shardId,
		"follower":  follower,
	}

	fc := &followerCursor{
		term:                    term,
		follower:                follower,
		ackTracker:              ackTracker,
		replicateStreamProvider: replicateStreamProvider,
		wal:                     walObject,
		db:                      db,
		namespace:               namespace,
		shardId:                 shardId,
		advertiseCommit:         advertiseCommit,
		needsSnapshot:           needsSnapshot,

		log: slog.With(
			slog.String("component", "follower-cursor"),
			slog.String("namespace", namespace),
			slog.Int64("shard", shardId),
			slog.Int64("term", term),
			slog.String("follower", follower),
		),

		snapshotsTransferTime: metric.NewLatencyHistogram("oxia_server_snapshots_transfer_time",
			"The time taken to transfer a full snapshot", labels),
		snapshotsStartedCounter: metric.NewCounter("oxia_server_snapshots_started",
			"The number of DB snapshots started", "count", labels),
		snapshotsCompletedCounter: metric.NewCounter("oxia_server_snapshots_completed",
			"The number of DB snapshots completed", "count", labels),
		snapshotsFailedCounter: metric.NewCounter("oxia_server_snapshots_failed",
			"The number of DB snapshots failed", "count", labels),
		snapshotsBytesSent: metric.NewCounter("oxia_server_snapshots_sent",
			"The amount of data sent as snapshot", metric.Bytes, labels),
	}

	fc.ctx, fc.cancel = context.WithCancel(context.Background())
	fc.backoff = time2.NewBackOff(fc.ctx)

	fc.lastPushed.Store(ackOffset)
	fc.ackOffset.Store(ackOffset)

	var err error
	if fc.cursorAcker, err = ackTracker.NewCursorAcker(ackOffset); err != nil {
		return nil, err
	}

	fc.latch.Go(func() {
		process.DoWithLabels(
			context.Background(),
			map[string]string{
				"oxia":      "follower-cursor-send",
				"namespace": namespace,
				"shard":     fmt.Sprintf("%d", fc.shardId),
			},
			func() {
				fc.run()
			},
		)
	})

	return fc, nil
}

// NewObserverFollowerCursor creates a follower cursor for an observer that does
// not participate in the replication quorum. Observer acks do not advance the
// commit offset. Used for shard split children.
func NewObserverFollowerCursor( //nolint:revive
	follower string,
	term int64,
	namespace string,
	shardId int64,
	replicateStreamProvider dataserverrpc.ReplicateStreamProvider,
	ackTracker QuorumAckTracker,
	walObject wal.Wal,
	db database.DB,
	ackOffset int64,
	splitHashRange *proto.Int32HashRange,
	splitParentHashRange *proto.Int32HashRange,
) FollowerCursor {
	labels := map[string]any{
		"namespace": namespace,
		"shard":     shardId,
		"follower":  follower,
	}

	fc := &followerCursor{
		term:                    term,
		follower:                follower,
		ackTracker:              ackTracker,
		replicateStreamProvider: replicateStreamProvider,
		wal:                     walObject,
		db:                      db,
		namespace:               namespace,
		shardId:                 shardId,
		observer:                true,
		splitHashRange:          splitHashRange,
		splitParentHashRange:    splitParentHashRange,

		log: slog.With(
			slog.String("component", "observer-cursor"),
			slog.String("namespace", namespace),
			slog.Int64("shard", shardId),
			slog.Int64("term", term),
			slog.String("follower", follower),
		),

		snapshotsTransferTime: metric.NewLatencyHistogram("oxia_server_observer_snapshots_transfer_time",
			"The time taken to transfer a full snapshot to an observer", labels),
		snapshotsStartedCounter: metric.NewCounter("oxia_server_observer_snapshots_started",
			"The number of DB snapshots started for observers", "count", labels),
		snapshotsCompletedCounter: metric.NewCounter("oxia_server_observer_snapshots_completed",
			"The number of DB snapshots completed for observers", "count", labels),
		snapshotsFailedCounter: metric.NewCounter("oxia_server_observer_snapshots_failed",
			"The number of DB snapshots failed for observers", "count", labels),
		snapshotsBytesSent: metric.NewCounter("oxia_server_observer_snapshots_sent",
			"The amount of data sent as snapshot to observers", metric.Bytes, labels),
	}

	fc.ctx, fc.cancel = context.WithCancel(context.Background())
	fc.backoff = time2.NewBackOff(fc.ctx)

	fc.lastPushed.Store(ackOffset)
	fc.ackOffset.Store(ackOffset)

	// Observer uses a no-op cursor acker — its acks don't affect quorum
	fc.cursorAcker = NewNoOpCursorAcker()

	fc.latch.Go(func() {
		process.DoWithLabels(
			context.Background(),
			map[string]string{
				"oxia":      "observer-cursor-send",
				"namespace": namespace,
				"shard":     fmt.Sprintf("%d", fc.shardId),
			},
			func() {
				fc.run()
			},
		)
	})

	return fc
}

func (fc *followerCursor) shouldSendSnapshot() bool {
	fc.Lock()
	defer fc.Unlock()

	ackOffset := fc.ackOffset.Load()
	walFirstOffset := fc.wal.FirstOffset()

	if fc.needsSnapshot {
		fc.log.Info(
			"Sending snapshot to a follower that can't tail the log",
			slog.Int64("leader-commit-offset", fc.ackTracker.CommitOffset()),
		)
		return true
	}

	if ackOffset == wal.InvalidOffset && fc.ackTracker.CommitOffset() >= 0 {
		if walFirstOffset == 0 && !fc.observer {
			// The WAL still contains the full history: bring the follower up to
			// date by tailing the log instead of sending a snapshot. This keeps
			// the follower's WAL populated, so it remains a viable candidate in
			// future leader elections (a snapshot leaves the WAL empty and the
			// follower would keep fencing with an invalid head entry until the
			// next write). Split observers are excluded: a child shard must be
			// seeded with the hash-range-filtered snapshot.
			return false
		}
		fc.log.Info(
			"Sending snapshot to empty follower",
			slog.Int64("follower-ack-offset", ackOffset),
			slog.Int64("leader-commit-offset", fc.ackTracker.CommitOffset()),
		)
		return true
	} else if walFirstOffset > 0 && ackOffset+1 < walFirstOffset {
		fc.log.Info(
			"The follower is behind the first available entry in the leader WAL",
			slog.Int64("follower-ack-offset", ackOffset),
			slog.Int64("wal-first-offset", fc.wal.FirstOffset()),
			slog.Int64("wal-last-offset", fc.wal.LastOffset()),
		)
		return true
	}

	// No snapshot, just tail the log
	return false
}

func (fc *followerCursor) Close() {
	fc.closed.Store(true)
	fc.cancel()
	fc.latch.Wait()
}

func (fc *followerCursor) ShardId() int64 {
	return fc.shardId
}

func (fc *followerCursor) LastPushed() int64 {
	return fc.lastPushed.Load()
}

func (fc *followerCursor) AckOffset() int64 {
	return fc.ackOffset.Load()
}

func (fc *followerCursor) run() {
	_ = backoff.RetryNotify(fc.runOnce, fc.backoff,
		func(err error, duration time.Duration) {
			// If the follower reported that it's not a member (e.g. after a
			// data clean-up and restart), send it a full snapshot on the next
			// retry: it rejects the entries until it has the term, which the
			// snapshot holds.
			if errors.Is(err, constant.ErrNodeIsNotMember) {
				fc.log.Warn("Follower reported not-member status, resetting ack offset to trigger snapshot")
				fc.needsSnapshot = true
				fc.ackOffset.Store(wal.InvalidOffset)
				fc.lastPushed.Store(wal.InvalidOffset)
			}
			// A failover cancels the cursor, and it retries on its own
			fc.log.Warn(
				"Error while pushing entries to follower",
				slog.Any("error", err),
				slog.Duration("retry-after", duration),
			)
		})
}

func (fc *followerCursor) runOnce() error {
	// A member of a split child must start from a snapshot of the parent that
	// holds an entry: installing it records the split filter in the member's
	// database, and the member's wal starts after that entry. A member that
	// tails the parent's wal from the first entry instead only filters it
	// while it observes the parent, and a member of the child that missed the
	// parent's data then tails the child's wal from that first entry as well
	// (see shouldSendSnapshot), without the filter. Until the parent has
	// committed an entry, its snapshot holds none.
	seeding := fc.observer && fc.ackOffset.Load() == wal.InvalidOffset
	if seeding {
		// The head offset never reaches math.MaxInt64: wait for the commit
		// offset only
		if err := fc.ackTracker.WaitForHeadOffsetOrCommitAdvance(fc.ctx, math.MaxInt64, wal.InvalidOffset); err != nil {
			return err
		}
		if fc.ackTracker.CommitOffset() == wal.InvalidOffset {
			// The tracker was closed: the term ended, and the cursor is closing
			return nil
		}
	}

	if fc.shouldSendSnapshot() {
		timer := fc.snapshotsTransferTime.Timer()

		if err := fc.sendSnapshot(); err != nil {
			fc.snapshotsFailedCounter.Inc()
			return err
		}

		timer.Done()
	}

	if seeding && fc.ackOffset.Load() == wal.InvalidOffset {
		// The database had not applied the committed entry yet when the
		// snapshot was taken
		return errors.New("the snapshot sent to the split child holds no entry of the parent")
	}
	return fc.streamEntries()
}

// withSplitMetadata adds to the metadata of the streams of a split observer
// cursor the hash range of the child, and the one of the parent if known.
func (fc *followerCursor) withSplitMetadata(ctx context.Context) context.Context {
	if fc.splitHashRange == nil {
		return ctx
	}
	ctx = metadata.AppendToOutgoingContext(ctx,
		constant.MetadataSplitHashRangeMin, fmt.Sprintf("%d", fc.splitHashRange.MinHashInclusive),
		constant.MetadataSplitHashRangeMax, fmt.Sprintf("%d", fc.splitHashRange.MaxHashInclusive),
	)
	if fc.splitParentHashRange != nil {
		ctx = metadata.AppendToOutgoingContext(ctx,
			constant.MetadataSplitParentHashRangeMin, fmt.Sprintf("%d", fc.splitParentHashRange.MinHashInclusive),
			constant.MetadataSplitParentHashRangeMax, fmt.Sprintf("%d", fc.splitParentHashRange.MaxHashInclusive),
		)
	}
	return ctx
}

func (fc *followerCursor) sendSnapshot() error {
	fc.Lock()
	defer fc.Unlock()

	fc.snapshotsStartedCounter.Inc()

	ctx, cancel := context.WithCancel(fc.ctx)
	defer cancel()

	// Inject split hash range into gRPC metadata so the child follower
	// can activate split filtering before loading the snapshot.
	ctx = fc.withSplitMetadata(ctx)

	stream, err := fc.replicateStreamProvider.SendSnapshot(ctx, fc.follower, fc.namespace, fc.shardId, fc.term)
	if err != nil {
		return err
	}

	snapshot, err := fc.db.Snapshot()
	if err != nil {
		return err
	}

	defer snapshot.Close()

	var chunksCount, totalSize int64
	startTime := time.Now()

	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		if err != nil {
			return err
		}
		content := chunk.Content()

		fc.log.Debug(
			"Sending snapshot chunk",
			slog.String("chunk-name", chunk.Name()),
			slog.Int("chunk-size", len(content)),
		)

		if err := stream.Send(&proto.SnapshotChunk{
			Term:       fc.term,
			Name:       chunk.Name(),
			ChunkIndex: chunk.Index(),
			ChunkCount: chunk.TotalCount(),
			Content:    content,
		}); err != nil {
			return err
		}

		chunksCount++
		size := len(content)
		totalSize += int64(size)
		fc.snapshotsBytesSent.Add(size)
	}

	fc.log.Debug("Sent the complete snapshot, waiting for response")

	// Sent all the chunks. Wait for the follower ack
	response, err := stream.CloseAndRecv()
	if err != nil {
		return err
	}

	elapsedTime := time.Since(startTime)
	throughput := float64(totalSize) / elapsedTime.Seconds()

	fc.log.Info(
		"Successfully sent snapshot to follower",
		slog.Int64("chunks-count", chunksCount),
		slog.String("total-size", humanize.IBytes(uint64(totalSize))),
		slog.Any("elapsed-time", elapsedTime),
		slog.String("throughput", fmt.Sprintf("%s/s", humanize.IBytes(uint64(throughput)))),
		slog.Int64("follower-ack-offset", response.AckOffset),
	)
	fc.ackOffset.Store(response.AckOffset)
	fc.needsSnapshot = false
	fc.snapshotsCompletedCounter.Inc()
	return nil
}

func (fc *followerCursor) streamEntriesLoop(ctx context.Context, reader wal.Reader, currentOffset int64) error {
	// The commit offset last advertised to the follower on this stream,
	// piggybacked on the entries sent so far
	lastSentCommitOffset := wal.InvalidOffset
	for {
		if fc.closed.Load() {
			return nil
		}

		if !reader.HasNext() {
			// We have reached the head of the wal
			// Wait for more entries to be written
			var err error
			if lastSentCommitOffset, err = fc.waitAtHead(ctx, reader, currentOffset, lastSentCommitOffset); err != nil {
				if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
					return nil
				}
				return err
			}

			continue
		}

		le, previousCrc, _, err := reader.ReadNext()
		if err != nil {
			return err
		}

		if fc.log.Enabled(ctx, slog.LevelDebug) {
			fc.log.Debug(
				"Sending entries to follower",
				slog.Int64("offset", le.Offset),
			)
		}

		commitOffset := fc.ackTracker.CommitOffset()
		if err = fc.stream.Send(&proto.Append{
			Term:             fc.term,
			Entry:            le,
			CommitOffset:     commitOffset,
			PreviousEntryCrc: &previousCrc,
			// This leader accounts acks cumulatively: the follower can
			// coalesce the acks of a whole sync round into one message
			CumulativeAcksSupported: true,
		}); err != nil {
			if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
				return nil
			}
			return err
		}

		fc.lastPushed.Store(le.Offset)
		currentOffset = le.Offset
		lastSentCommitOffset = commitOffset
	}
}

// waitAtHead parks the cursor once it has reached the head of the wal, until
// an entry past currentOffset is written. An observer cursor, or one that
// advertises the commit offset (see advertiseCommit), additionally wakes up
// when the commit offset advances beyond lastSentCommitOffset and
// advertises it to the follower with an entry-less Append: the observer
// (split child) commit offset is capped at what was advertised, and the split
// catch-up depends on it reaching the leader's commit offset even when no
// more writes arrive to piggyback it on; a regular follower applies the last
// committed entry of an idle shard with it, which its backups need. Other
// regular followers don't get the advertisement: they only use the commit
// offset to reduce apply lag, and older-version followers don't handle an
// Append without an entry. An observer is never on an older version: it only
// exists for shard splits, where both ends run split-capable servers.
// It returns the commit offset last advertised to the follower.
func (fc *followerCursor) waitAtHead(ctx context.Context, reader wal.Reader, currentOffset int64,
	lastSentCommitOffset int64) (int64, error) {
	if !fc.observer && !fc.advertiseCommit {
		return lastSentCommitOffset, fc.ackTracker.WaitForHeadOffset(ctx, currentOffset+1)
	}

	if err := fc.ackTracker.WaitForHeadOffsetOrCommitAdvance(ctx, currentOffset+1, lastSentCommitOffset); err != nil {
		return lastSentCommitOffset, err
	}
	if delay, ok := failpoint.Eval[time.Duration]("followerCursor.holdBackCommitAdvertisement"); ok {
		waitCtx, cancel := context.WithTimeout(ctx, delay)
		err := fc.ackTracker.WaitForHeadOffset(waitCtx, currentOffset+1)
		cancel()
		if err != nil && ctx.Err() != nil {
			return lastSentCommitOffset, ctx.Err()
		}
	}

	commitOffset := fc.ackTracker.CommitOffset()
	if commitOffset <= lastSentCommitOffset || reader.HasNext() {
		// Nothing to advertise, or a new entry is available and will carry
		// the commit offset itself
		return lastSentCommitOffset, nil
	}

	if err := fc.stream.Send(&proto.Append{
		Term:                    fc.term,
		CommitOffset:            commitOffset,
		CumulativeAcksSupported: true,
	}); err != nil {
		return lastSentCommitOffset, err
	}
	return commitOffset, nil
}

func (fc *followerCursor) streamEntries() error {
	ctx, cancel := context.WithCancel(fc.ctx)
	defer cancel()

	// Inject split hash range for WAL catch-up filtering on the child
	ctx = fc.withSplitMetadata(ctx)

	fc.Lock()
	var err error
	if fc.stream, err = fc.replicateStreamProvider.GetReplicateStream(ctx, fc.follower, fc.namespace, fc.shardId, fc.term); err != nil {
		fc.Unlock()
		return err
	}
	fc.Unlock()

	currentOffset := fc.ackOffset.Load()

	reader, err := fc.wal.NewReader(currentOffset)
	if err != nil {
		return err
	}
	defer reader.Close()

	var recvErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		process.DoWithLabels(
			ctx,
			map[string]string{
				"oxia":  "follower-cursor-receive",
				"shard": fmt.Sprintf("%d", fc.shardId),
			}, func() {
				recvErr = fc.receiveAcks(cancel, fc.stream)
			},
		)
	})

	fc.log.Info(
		"Successfully attached cursor follower",
		slog.Int64("ack-offset", currentOffset),
	)

	sendErr := fc.streamEntriesLoop(ctx, reader, currentOffset)
	cancel()
	wg.Wait()

	return multierr.Combine(recvErr, sendErr)
}

func (fc *followerCursor) receiveAcks(cancel context.CancelFunc, stream proto.OxiaLogReplication_ReplicateClient) error {
	for {
		res, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			fc.log.Info("Ack stream finished")
			return nil
		}
		if err != nil {
			if status.Code(err) != codes.Canceled && status.Code(err) != codes.Unavailable {
				fc.log.Warn(
					"Error while receiving acks",
					slog.Any("error", err),
				)
			}

			cancel()
			return err
		}

		if res == nil {
			// Stream was closed by dataserver side
			return nil
		}

		if fc.log.Enabled(fc.ctx, slog.LevelDebug) {
			fc.log.Debug(
				"Received ack",
				slog.Int64("offset", res.Offset),
			)
		}
		fc.cursorAcker.Ack(res.Offset)

		fc.ackOffset.Store(res.Offset)

		// Since we've made progress, we can reset the backoff to initial setting
		fc.backoff.Reset()
	}
}
