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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oxia-db/oxia/oxiad/common/errs"

	"github.com/pkg/errors"
	"go.uber.org/multierr"

	"github.com/oxia-db/oxia/oxiad/common/crc"
	featurepkg "github.com/oxia-db/oxia/oxiad/common/feature"

	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"

	"github.com/oxia-db/oxia/oxiad/dataserver/wal"

	"github.com/oxia-db/oxia/common/constant"
	time2 "github.com/oxia-db/oxia/common/time"

	"github.com/oxia-db/oxia/common/metric"
	"github.com/oxia-db/oxia/common/proto"
)

const (
	commitOffsetKey        = constant.InternalKeyPrefix + "commit-offset"
	commitLastVersionIdKey = constant.InternalKeyPrefix + "last-version-id"
	commitChecksumKey      = constant.InternalKeyPrefix + "checksum"
	featureFlagKeyPrefix   = constant.InternalKeyPrefix + "features"
	termKey                = constant.InternalKeyPrefix + "term"
	termOptionsKey         = termKey + "-options"
	splitFilterKey         = constant.InternalKeyPrefix + "split-filter"
	deferredSplitFilterKey = constant.InternalKeyPrefix + "split-deferred-filter"
)

// versionIdNotExists is the expected version id of a put or a delete that
// asserts that the record does not exist. The server never assigns it, but a
// put can store it with override_version_id, so the check has to treat it as
// an assertion and not as a version id to compare.
const versionIdNotExists int64 = -1

type UpdateOperationCallback interface {
	// ValidatePut must not mutate the request or database state.
	ValidatePut(req *proto.PutRequest, features featurepkg.Checker) proto.Status
	OnPut(batch kvstore.WriteBatch, notifications *Notifications, req *proto.PutRequest, se *proto.StorageEntry, features featurepkg.Checker) (proto.Status, error)
	OnDeleteWithEntry(batch kvstore.WriteBatch, notifications *Notifications, key string, value *proto.StorageEntry, features featurepkg.Checker) error
}

type RangeScanIterator interface {
	io.Closer

	Valid() bool
	Value() (*proto.GetResponse, error)
	Next() bool
}

// PrefixIterator is the iterator of DB.KeyPrefixIterator, which also reads the
// records of the shard as they were when it was created: the reads of an index
// find the records of its entries at the same point in time as the entries.
type PrefixIterator interface {
	kvstore.KeyIterator

	// Record returns the record at key, as Get with the EQUAL comparison, at
	// the point in time of the iterator, and counts as a get. It doesn't check
	// the deferred split filter: KeepsIndexEntry checks the entry of the record.
	Record(key string, includeValue bool) (*proto.GetResponse, error)

	// KeepsIndexEntry reports whether a split child with the deferred filter
	// keeps the entry of a secondary index at indexKey, at the point in time of
	// the iterator: the reads of an index skip the entries of the records it
	// doesn't keep.
	KeepsIndexEntry(filter *DeferredSplitFilter, indexKey string) (bool, error)
}

type TermOptions struct {
	NotificationsEnabled bool
	KeySorting           proto.KeySortingType

	// Features is the feature set negotiated for the term, pinned for its
	// whole duration. Kept sorted so the persisted form is deterministic.
	Features []proto.Feature
}

type Meta struct {
	Checksum *crc.Checksum
}

type DB interface {
	io.Closer

	EnableNotifications(enable bool)

	EnableFeature(f proto.Feature)
	IsFeatureEnabled(f proto.Feature) bool
	EnabledFeatures() []proto.Feature
	ReadChecksum() crc.Checksum
	ResetChecksum()

	ProcessWrite(b *proto.WriteRequest, commitOffset int64, timestamp uint64, updateOperationCallback UpdateOperationCallback) (*proto.WriteResponse, error)
	// ProcessSplitParentWrite applies a write request of the parent of a split
	// child as the parent applied it (see DeferredSplitFilter)
	ProcessSplitParentWrite(b *proto.WriteRequest, commitOffset int64, timestamp uint64,
		updateOperationCallback UpdateOperationCallback) (*proto.WriteResponse, error)
	ProcessControlRequest(controlRequest *proto.ControlRequest, commitOffset int64, timestamp uint64, updateOperationCallback UpdateOperationCallback) (*Meta, error)

	Get(request *proto.GetRequest) (*proto.GetResponse, error)
	List(request *proto.ListRequest) (kvstore.KeyIterator, error)
	RangeScan(request *proto.RangeScanRequest) (RangeScanIterator, error)

	// KeyPrefixIterator returns an iterator over the keys that start with
	// prefix and sort before end, or all of them if end is empty, internal
	// keys included, to position with SeekGE or SeekLT
	KeyPrefixIterator(prefix, end string) (PrefixIterator, error)

	// ListPrefix returns the iterator of KeyPrefixIterator, and counts it as a
	// list, like List
	ListPrefix(prefix, end string) (PrefixIterator, error)

	// CompareKeys compares two keys in the order the shard sorts them
	CompareKeys(a, b string) int

	// KeySorting returns the key sorting of the shard: NATURAL or
	// HIERARCHICAL, never UNKNOWN
	KeySorting() proto.KeySortingType

	ReadCommitOffset() (int64, error)

	// Flush makes the writes to the database durable: it runs without a WAL of
	// its own, so it loses the writes since its last flush in a crash.
	Flush() error

	// ReadNextNotifications returns the next notification batches from
	// startOffset on, waiting until there is one, or ErrNotificationsTrimmed if
	// the retention deleted some of them. A split child filters the batches it
	// inherited from its parent (see inheritedNotifications).
	ReadNextNotifications(ctx context.Context, startOffset int64) ([]proto.EncodedNotificationBatch, error)
	// TrimmedNotificationsOffset returns the offset of the last notification
	// batch that the retention deleted, or -1.
	TrimmedNotificationsOffset() int64
	GetSequenceUpdates(prefixKey string) (SequenceWaiter, error)

	// UpdateTerm records newTerm with its options, both stamped with the time
	// of the clock that the database was created with.
	UpdateTerm(newTerm int64, options TermOptions) error
	ReadTerm() (term int64, options TermOptions, err error)

	// SetSplitFilter records the filter of a split child, and flushes the
	// database: the writes that precede it become durable as well.
	SetSplitFilter(filter *SplitFilter) error
	// SplitFilter returns the filter recorded by SetSplitFilter, or nil.
	SplitFilter() *SplitFilter

	// SetDeferredSplitFilter records the deferred filter of a split child, and
	// flushes the database: the writes that precede it become durable as well.
	// The range of the parent, if known, places the notifications that the
	// child inherits (see inheritedNotifications).
	SetDeferredSplitFilter(filter *DeferredSplitFilter, parentHashRange *proto.HashRange) error
	// DeferredSplitFilter returns the deferred filter of a split child that
	// still holds records outside its hash range, or nil.
	DeferredSplitFilter() *DeferredSplitFilter

	Snapshot() (kvstore.Snapshot, error)

	// RawKV returns the underlying key-value store. Used for operations that
	// need direct access to the storage layer, such as split filtering.
	RawKV() kvstore.KV

	// Delete and close the database and all its files
	Delete() error

	// Stats returns cumulative shard statistics for auto-split monitoring.
	Stats() *proto.ShardStats
}

func NewDB(namespace string, shardId int64, factory kvstore.Factory,
	keySorting proto.KeySortingType,
	notificationRetentionTime time.Duration,
	clock time2.Clock,
) (DB, error) {
	kv, err := factory.NewKV(namespace, shardId, keySorting)
	if err != nil {
		return nil, err
	}

	labels := metric.LabelsForShard(namespace, shardId)
	db := &db{
		kv:                    kv,
		shardId:               shardId,
		enabledFeatures:       sync.Map{},
		sequenceWaiterTracker: NewSequencesWaitTracker(),
		marshalJSON:           json.Marshal,
		marshalNotifications:  (*proto.NotificationBatch).MarshalVT,
		clock:                 clock,
		log: slog.With(
			slog.String("component", "db"),
			slog.String("namespace", namespace),
			slog.Int64("shard", shardId),
		),

		batchWriteLatencyHisto: metric.NewLatencyHistogram("oxia_server_db_batch_write_latency",
			"The time it takes to write a batch in the db", labels),
		getLatencyHisto: metric.NewLatencyHistogram("oxia_server_db_get_latency",
			"The time it takes to get from the db", labels),
		listLatencyHisto: metric.NewLatencyHistogram("oxia_server_db_list_latency",
			"The time it takes to read a list from the db", labels),
		putCounter: metric.NewCounter("oxia_server_db_puts",
			"The total number of put operations", "count", labels),
		deleteCounter: metric.NewCounter("oxia_server_db_deletes",
			"The total number of delete operations", "count", labels),
		deleteRangesCounter: metric.NewCounter("oxia_server_db_delete_ranges",
			"The total number of delete ranges operations", "count", labels),
		getCounter: metric.NewCounter("oxia_server_db_gets",
			"The total number of get operations", "count", labels),
		getSequenceUpdatesCounter: metric.NewCounter("oxia_server_db_get_sequence_updates",
			"The total number of get sequence updates operations", "count", labels),
		listCounter: metric.NewCounter("oxia_server_db_lists",
			"The total number of list operations", "count", labels),
		rangeScanCounter: metric.NewCounter("oxia_server_db_range_scans",
			"The total number of range-scan operations", "count", labels),
	}
	db.notificationsEnabled.Store(true)

	// Close the kv on any failure from here on: a leaked store would keep
	// the Pebble lock and fail every later open of the shard
	lastVersionId, err := db.readLastVersionId()
	if err != nil {
		return nil, multierr.Append(err, kv.Close())
	}
	db.committedVersionId.Store(lastVersionId)

	// init the DB checksum
	lastChecksum, err := db.readLastChecksum()
	if err != nil {
		return nil, multierr.Append(err, kv.Close())
	}
	if !lastChecksum.IsZero() {
		db.enabledFeatures.Store(proto.Feature_FEATURE_DB_CHECKSUM, true)
	}
	db.committedChecksum.Store(&lastChecksum)

	if err := db.recoverFeatureFlags(); err != nil {
		return nil, multierr.Append(err, kv.Close())
	}

	if err := db.recoverSplitFilter(); err != nil {
		return nil, multierr.Append(err, kv.Close())
	}

	if err := db.recoverDeferredSplitFilter(); err != nil {
		return nil, multierr.Append(err, kv.Close())
	}

	if err := db.recoverInheritedNotifications(); err != nil {
		return nil, multierr.Append(err, kv.Close())
	}

	lastNotificationOffset, err := db.readLastNotificationOffset()
	if err != nil {
		return nil, multierr.Append(errors.Wrap(err, "failed to read last notification offset"), kv.Close())
	}
	trimmedNotificationsOffset, err := db.readASCIILongOrDefault(trimmedNotificationsKey, constant.I64NegativeOne)
	if err != nil {
		return nil, multierr.Append(errors.Wrap(err, "failed to read trimmed notifications offset"), kv.Close())
	}

	db.notificationsTracker = newNotificationsTracker(namespace, shardId, lastNotificationOffset,
		trimmedNotificationsOffset, func(batch kvstore.WriteBatch, offset int64) error {
			return db.addASCIILong(trimmedNotificationsKey, offset, batch, now())
		}, kv, notificationRetentionTime, clock)
	return db, nil
}

type db struct {
	kv                    kvstore.KV
	shardId               int64
	committedVersionId    atomic.Int64
	committedChecksum     atomic.Pointer[crc.Checksum]
	notificationsTracker  *notificationsTracker
	log                   *slog.Logger
	notificationsEnabled  atomic.Bool
	enabledFeatures       sync.Map
	splitFilter           atomic.Pointer[SplitFilter]
	deferredSplitFilter   atomic.Pointer[DeferredSplitFilter]
	sequenceWaiterTracker SequenceWaiterTracker

	// The notification batches that a split child inherited, or nil
	inheritedNotifications atomic.Pointer[inheritedNotifications]

	// The encoders of the values that the database writes itself, set at
	// construction
	marshalJSON          func(v any) ([]byte, error)
	marshalNotifications func(nb *proto.NotificationBatch) ([]byte, error)

	// The clock that stamps the records of the term, set at construction
	clock time2.Clock

	putCounter                metric.Counter
	deleteCounter             metric.Counter
	deleteRangesCounter       metric.Counter
	getCounter                metric.Counter
	getSequenceUpdatesCounter metric.Counter
	listCounter               metric.Counter
	rangeScanCounter          metric.Counter

	readOpsTotal  atomic.Uint64
	writeOpsTotal atomic.Uint64

	batchWriteLatencyHisto metric.LatencyHistogram
	getLatencyHisto        metric.LatencyHistogram
	listLatencyHisto       metric.LatencyHistogram
}

func (d *db) Snapshot() (kvstore.Snapshot, error) {
	return d.kv.Snapshot()
}

func (d *db) RawKV() kvstore.KV {
	return d.kv
}

func (d *db) EnableNotifications(enabled bool) {
	d.notificationsEnabled.Store(enabled)
}
func (d *db) ReadChecksum() crc.Checksum {
	return *d.committedChecksum.Load()
}

func (d *db) ResetChecksum() {
	var zero crc.Checksum
	d.committedChecksum.Store(&zero)
}

func (d *db) Close() error {
	return multierr.Combine(
		d.sequenceWaiterTracker.Close(),
		d.notificationsTracker.Close(),
		d.kv.Close(),
	)
}

func (d *db) Stats() *proto.ShardStats {
	return &proto.ShardStats{
		DbSizeBytes:        d.kv.DiskSpaceUsage(),
		ReadOpsTotal:       d.readOpsTotal.Load(),
		WriteOpsTotal:      d.writeOpsTotal.Load(),
		SplitFilterPending: d.deferredSplitFilter.Load() != nil,
	}
}

func (d *db) Delete() error {
	return multierr.Combine(
		d.sequenceWaiterTracker.Close(),
		d.notificationsTracker.Close(),
		d.kv.Delete(),
	)
}

func now() uint64 {
	return uint64(time.Now().UnixMilli())
}

// sequenceUpdate is the new last key of a sequence, for the waiters to be
// notified once the batch that creates it is committed.
type sequenceUpdate struct {
	prefixKey string
	key       string
}

// applyWriteRequest applies b to the batch. A split child that still holds
// records outside its hash range passes its deferred filter, splitFilter, for
// the writes of its own terms, which don't see those records.
func (d *db) applyWriteRequest(b *proto.WriteRequest, batch kvstore.WriteBatch,
	baseVersionId *atomic.Int64, commitOffset int64, timestamp uint64,
	updateOperationCallback UpdateOperationCallback,
	splitFilter *DeferredSplitFilter) (*Notifications, *proto.WriteResponse, []sequenceUpdate, error) {
	res := &proto.WriteResponse{}
	// Room for all the responses: unlike make, Grow keeps a list nil when the
	// request has no operation of its kind
	res.Puts = slices.Grow(res.Puts, len(b.Puts))
	res.Deletes = slices.Grow(res.Deletes, len(b.Deletes))
	res.DeleteRanges = slices.Grow(res.DeleteRanges, len(b.DeleteRanges))
	// The responses, and the versions of the puts, come from one slice each
	// rather than from an allocation per operation
	putResponses := make([]proto.PutResponse, len(b.Puts))
	versions := make([]proto.Version, len(b.Puts))
	deleteResponses := make([]proto.DeleteResponse, len(b.Deletes))
	var notifications *Notifications
	if d.notificationsEnabled.Load() {
		// Room for one notification per operation, the common case
		notifications = newNotifications(d.shardId, commitOffset, timestamp,
			len(b.Puts)+len(b.Deletes)+len(b.DeleteRanges))
		notifications.splitFilter = splitFilter
	}
	var sequenceUpdates []sequenceUpdate

	d.putCounter.Add(len(b.Puts))
	d.deleteCounter.Add(len(b.Deletes))
	d.deleteRangesCounter.Add(len(b.DeleteRanges))

	nextWriteOp := nextWriteOpByType
	if d.IsFeatureEnabled(proto.Feature_FEATURE_ORDERED_WRITES) {
		nextWriteOp = nextWriteOpByOpIndex
	}
	var p, dl, dr int
	for p < len(b.Puts) || dl < len(b.Deletes) || dr < len(b.DeleteRanges) {
		switch nextWriteOp(b, p, dl, dr) {
		case writeOpPut:
			// A sequential put replaces the request key with the generated one
			prefixKey := b.Puts[p].Key
			pr := &putResponses[p]
			if err := d.applyPut(batch, baseVersionId, notifications, b.Puts[p], timestamp, updateOperationCallback,
				false, pr, &versions[p], splitFilter); err != nil {
				return nil, nil, nil, err
			}
			if pr.Key != nil {
				sequenceUpdates = append(sequenceUpdates, sequenceUpdate{prefixKey: prefixKey, key: *pr.Key})
			}
			res.Puts = append(res.Puts, pr)
			p++
		case writeOpDelete:
			delRes := &deleteResponses[dl]
			if err := d.applyDelete(batch, notifications, b.Deletes[dl], updateOperationCallback, delRes,
				splitFilter); err != nil {
				return nil, nil, nil, err
			}
			res.Deletes = append(res.Deletes, delRes)
			dl++
		default: // writeOpDeleteRange
			delRangeRes, err := d.applyDeleteRange(batch, notifications, b.DeleteRanges[dr], updateOperationCallback)
			if err != nil {
				return nil, nil, nil, err
			}
			res.DeleteRanges = append(res.DeleteRanges, delRangeRes)
			dr++
		}
	}

	d.writeOpsTotal.Add(uint64(len(b.Puts) + len(b.Deletes) + len(b.DeleteRanges)))

	return notifications, res, sequenceUpdates, nil
}

type writeOp int

const (
	writeOpPut writeOp = iota
	writeOpDelete
	writeOpDeleteRange
)

// nextWriteOpByType returns the batch that holds the next request to apply,
// given the position reached in each batch, in the legacy order: all the
// puts, then the deletes, then the delete ranges.
func nextWriteOpByType(b *proto.WriteRequest, p, d, _ int) writeOp {
	switch {
	case p < len(b.Puts):
		return writeOpPut
	case d < len(b.Deletes):
		return writeOpDelete
	default:
		return writeOpDeleteRange
	}
}

// nextWriteOpByOpIndex returns the batch that holds the next request to
// apply, given the position reached in each batch: the one whose next request
// has the lowest op_index, with ties going to puts, then deletes, then delete
// ranges. Requests without op_index all tie, so they keep the legacy order.
func nextWriteOpByOpIndex(b *proto.WriteRequest, p, d, r int) writeOp {
	next, found, opIndex := writeOpPut, false, uint32(0)
	if p < len(b.Puts) {
		next, found, opIndex = writeOpPut, true, b.Puts[p].OpIndex
	}
	if d < len(b.Deletes) && (!found || b.Deletes[d].OpIndex < opIndex) {
		next, found, opIndex = writeOpDelete, true, b.Deletes[d].OpIndex
	}
	if r < len(b.DeleteRanges) && (!found || b.DeleteRanges[r].OpIndex < opIndex) {
		next = writeOpDeleteRange
	}
	return next
}

func (d *db) IsFeatureEnabled(f proto.Feature) bool {
	_, ok := d.enabledFeatures.Load(f)
	return ok
}

func (d *db) EnableFeature(f proto.Feature) {
	d.enabledFeatures.Store(f, true)
}

func (d *db) EnabledFeatures() []proto.Feature {
	var features []proto.Feature
	d.enabledFeatures.Range(func(key, _ any) bool {
		features = append(features, key.(proto.Feature))
		return true
	})
	slices.Sort(features)
	return features
}

func featureFlagKey(f proto.Feature) string {
	return fmt.Sprintf("%s/%010d", featureFlagKeyPrefix, f)
}

func (d *db) ProcessControlRequest(cmd *proto.ControlRequest, commitOffset int64, timestamp uint64,
	updateOperationCallback UpdateOperationCallback) (*Meta, error) {
	meta := &Meta{
		Checksum: new(d.ReadChecksum()),
	}

	var featuresToEnable []proto.Feature
	var splitFilterStep *proto.SplitFilterRequest
	controlValue := cmd.GetValue()
	switch v := controlValue.(type) {
	case *proto.ControlRequest_FeatureEnable:
		featuresToEnable = v.FeatureEnable.GetFeatures()
		if unsupported := featurepkg.Unsupported(featuresToEnable); len(unsupported) > 0 {
			// Applying entries after this one with the feature off would
			// silently diverge from the replicas that do support it.
			return nil, errors.Wrapf(constant.ErrUnsupportedFeatures,
				"refusing to enable features %v not supported by this binary", unsupported)
		}
	case *proto.ControlRequest_RecordChecksum:
		// Recognized no-op. Checksum is already in meta.
	case *proto.ControlRequest_SplitFilter:
		splitFilterStep = v.SplitFilter
	default:
		return nil, errors.Errorf("unknown control request type %T", controlValue)
	}

	batch := d.kv.NewWriteBatch()
	defer batch.Close()

	if err := d.addASCIILong(commitOffsetKey, commitOffset, batch, timestamp); err != nil {
		return nil, err
	}
	for _, f := range featuresToEnable {
		if err := d.addASCIILong(featureFlagKey(f), int64(f), batch, timestamp); err != nil {
			return nil, err
		}
	}
	var splitFilter *DeferredSplitFilter
	var inherited inheritedNotifications
	if splitFilterStep != nil {
		var err error
		if splitFilter, err = d.applySplitFilter(batch, splitFilterStep, updateOperationCallback); err != nil {
			return nil, err
		}
		if splitFilter == nil {
			// The step ended the filter
			if inherited, err = d.closeInheritedNotificationsWithFilter(batch, commitOffset); err != nil {
				return nil, err
			}
		}
	}
	if err := batch.Commit(); err != nil {
		return nil, err
	}

	for _, f := range featuresToEnable {
		d.enabledFeatures.Store(f, true)
	}
	if splitFilterStep != nil {
		// Only once committed: the reads that find no filter must find none of
		// the records it deleted
		d.deferredSplitFilter.Store(splitFilter)
	}
	if inherited != nil {
		d.inheritedNotifications.Store(&inherited)
	}

	return meta, nil
}

func (d *db) ProcessWrite(b *proto.WriteRequest, commitOffset int64, timestamp uint64, updateOperationCallback UpdateOperationCallback) (*proto.WriteResponse, error) {
	splitFilter := d.deferredSplitFilter.Load()
	if splitFilter != nil {
		// A write of the child's own terms: the notification batches before
		// it are its parent's
		if err := d.closeInheritedNotifications(commitOffset); err != nil {
			return nil, err
		}
	}
	return d.processWrite(b, commitOffset, timestamp, updateOperationCallback, splitFilter)
}

func (d *db) processWrite(b *proto.WriteRequest, commitOffset int64, timestamp uint64,
	updateOperationCallback UpdateOperationCallback, splitFilter *DeferredSplitFilter) (*proto.WriteResponse, error) {
	timer := d.batchWriteLatencyHisto.Timer()
	defer timer.Done()

	baseVersionId := &atomic.Int64{}
	baseVersionId.Store(d.committedVersionId.Load())

	batch := d.kv.NewWriteBatch()
	defer batch.Close()

	notifications, res, sequenceUpdates, err := d.applyWriteRequest(b, batch, baseVersionId, commitOffset, timestamp,
		updateOperationCallback, splitFilter)
	if isRejectedWrite(err) {
		return nil, d.rejectWrite(err, commitOffset, timestamp)
	}
	if err != nil {
		return nil, err
	}

	if err := d.addASCIILong(commitOffsetKey, commitOffset, batch, timestamp); err != nil {
		return nil, err
	}

	uncommitedVersionId := baseVersionId.Load()
	if err := d.addASCIILong(commitLastVersionIdKey, uncommitedVersionId, batch, timestamp); err != nil {
		return nil, err
	}

	if notifications != nil {
		// Add the notifications to the batch as well
		if err := d.addNotifications(batch, notifications); err != nil {
			return nil, err
		}
	}

	previousChecksum := *d.committedChecksum.Load()
	committedChecksum := previousChecksum
	if !previousChecksum.IsZero() || d.IsFeatureEnabled(proto.Feature_FEATURE_DB_CHECKSUM) {
		committedChecksum = batch.Checksum(previousChecksum)
		if err := d.addASCIILong(commitChecksumKey, int64(committedChecksum), batch, timestamp); err != nil {
			return nil, err
		}
	}

	if err := batch.Commit(); err != nil {
		return nil, err
	}
	// update the db local cache of version_id after commit success
	d.committedVersionId.Store(uncommitedVersionId)
	// update the db local cache of committed_checksum after commit success
	d.committedChecksum.Store(&committedChecksum)

	if notifications != nil {
		d.notificationsTracker.Committed(notifications)
	}

	// Only once committed: the waiters must never see a key that doesn't
	// exist, e.g. because the request failed after the sequential put
	for _, update := range sequenceUpdates {
		d.sequenceWaiterTracker.SequenceUpdated(update.prefixKey, update.key)
	}

	return res, nil
}

// isRejectedWrite reports whether err rejects a write request for its content,
// or for the database state it applies to, rather than for a storage failure:
// retrying the request can't succeed, and every replica applying it to the
// same state rejects it the same way.
func isRejectedWrite(err error) bool {
	return errors.Is(err, errs.ErrDBInvalidSequentialKey) ||
		// E.g. a DeleteRange without an end, with the natural key sorting.
		// Each replica trims the notification records on its own: the
		// request is only rejected where some are left.
		errors.Is(err, errs.ErrDBInvalidSystemRecord)
}

// deserializeFailure returns the failure to deserialize the value of key,
// err, along with closeErr, the failure to release the read. It rejects the
// request when key is a notification record, which is not a storage entry,
// and the read was released: any other value that fails to deserialize is
// damaged, and a read that fails to be released is a storage failure.
func deserializeFailure(key string, err error, closeErr error) error {
	switch {
	case closeErr != nil:
		return multierr.Append(err, closeErr)
	case strings.HasPrefix(key, notificationsPrefix+"/"):
		return fmt.Errorf("%w: notification record %q: %w", errs.ErrDBInvalidSystemRecord, key, err)
	default:
		return err
	}
}

// rejectWrite records the write request at commitOffset as applied, with no
// effect. The leader answers the client with the error and moves on: failing
// the log entry instead would leave the followers retrying it forever, and no
// other replica could become leader.
//
// Only the commit offset is written, and the checksum is left as it is: the
// data, the notifications and the checksum stay the same as on a replica that
// dropped the request without recording it, like the leaders of the previous
// versions.
func (d *db) rejectWrite(cause error, commitOffset int64, timestamp uint64) error {
	batch := d.kv.NewWriteBatch()
	defer batch.Close()

	if err := d.addASCIILong(commitOffsetKey, commitOffset, batch, timestamp); err != nil {
		return err
	}
	if err := batch.Commit(); err != nil {
		return err
	}

	d.log.Warn(
		"Rejected write request, it has no effect",
		slog.Int64("offset", commitOffset),
		slog.Any("error", cause),
	)
	return fmt.Errorf("%w: %w", errs.ErrDBWriteRejected, cause)
}

func (d *db) addNotifications(batch kvstore.WriteBatch, notifications *Notifications) error {
	// seal() sorts the entries by key, which makes the generated marshal
	// deterministic — required because the value feeds the replicated batch
	// checksum.
	nb := notifications.seal()
	if !d.notificationsTracker.Caching() {
		// The bytes land directly in the batch arena
		return batch.PutMarshalable(notificationKey(nb.Offset), nb)
	}
	// The notifications cache keeps the bytes, which the batch copies
	var err error
	if notifications.encoded, err = d.marshalNotifications(nb); err != nil {
		return err
	}
	return batch.Put(notificationKey(nb.Offset), notifications.encoded)
}

func (d *db) addASCIILong(key string, value int64, batch kvstore.WriteBatch, timestamp uint64) error {
	asciiValue := []byte(fmt.Sprintf("%d", value))
	return d.applyPut(batch, nil, nil, &proto.PutRequest{
		Key:               key,
		Value:             asciiValue,
		ExpectedVersionId: nil,
	}, timestamp, NoOpCallback, true, nil, nil, nil)
}

func (d *db) Get(request *proto.GetRequest) (*proto.GetResponse, error) {
	timer := d.getLatencyHisto.Timer()
	defer timer.Done()

	d.getCounter.Add(1)
	d.readOpsTotal.Add(1)
	if splitFilter := d.deferredSplitFilter.Load(); splitFilter != nil {
		return d.getKept(request, splitFilter)
	}
	return applyGet(d.kv, request)
}

func (d *db) GetSequenceUpdates(prefixKey string) (SequenceWaiter, error) {
	d.getSequenceUpdatesCounter.Add(1)

	sw, err := d.sequenceWaiterTracker.AddSequenceWaiter(prefixKey, func() (string, bool, error) {
		it, err := d.kv.KeyRangeScanReverse(
			fmt.Sprintf("%s-%020d", prefixKey, 0),
			fmt.Sprintf("%s-%020d", prefixKey, maxSequence),
			kvstore.NoInternalKeys)
		if err != nil {
			return "", false, err
		}
		lastKey, found := "", it.Valid()
		if found {
			lastKey = it.Key()
		}

		// The iterator is also invalid when the read failed: Close returns the error
		if err := it.Close(); err != nil {
			return "", false, errors.Wrap(err, "failed to read the last key of the sequence")
		}
		return lastKey, found, nil
	})
	if err != nil {
		return nil, err
	}
	return sw, nil
}

type listIterator struct {
	kvstore.KeyIterator
	timer metric.Timer
}

func (it *listIterator) Close() error {
	it.timer.Done()
	return it.KeyIterator.Close()
}

func (d *db) List(request *proto.ListRequest) (kvstore.KeyIterator, error) {
	d.listCounter.Add(1)
	d.readOpsTotal.Add(1)

	opts := kvstore.IteratorOpts{
		IncludeInternalKeys: request.IncludeInternalKeys,
		IncludeUpperBound:   request.EndInclusive,
	}
	if splitFilter := d.deferredSplitFilter.Load(); splitFilter != nil {
		it, err := d.kv.RangeScan(request.StartInclusive, request.EndExclusive, opts)
		if err != nil {
			return nil, err
		}
		return &listIterator{
			KeyIterator: newKeptRecordsIterator(it, splitFilter),
			timer:       d.listLatencyHisto.Timer(),
		}, nil
	}

	it, err := d.kv.KeyRangeScan(request.StartInclusive, request.EndExclusive, opts)
	if err != nil {
		return nil, err
	}

	return &listIterator{
		KeyIterator: it,
		timer:       d.listLatencyHisto.Timer(),
	}, nil
}

type rangeScanIterator struct {
	kvstore.KeyValueIterator
	timer         metric.Timer
	includeValues bool
}

func (it *rangeScanIterator) Value() (*proto.GetResponse, error) {
	value, err := it.KeyValueIterator.Value()
	if err != nil {
		return nil, err
	}

	se := &proto.StorageEntry{}

	// Key() decodes the key on every call: do it once per entry
	key := it.Key()

	// Notifications are not using the stats headers so they would
	// fail to deserialize. We just provide the content without the
	// version object
	if strings.HasPrefix(key, notificationsPrefix) {
		se.Value = bytes.Clone(value)
	} else if err = Deserialize(value, se); err != nil {
		return nil, err
	}

	res := &proto.GetResponse{
		Key:    &key,
		Status: proto.Status_OK,
		Version: &proto.Version{
			VersionId:          se.VersionId,
			ModificationsCount: se.ModificationsCount,
			CreatedTimestamp:   se.CreationTimestamp,
			ModifiedTimestamp:  se.ModificationTimestamp,
			SessionId:          se.SessionId,
			ClientIdentity:     se.ClientIdentity,
		},
	}
	if it.includeValues {
		res.Value = se.Value
	}

	return res, nil
}

func (it *rangeScanIterator) Close() error {
	it.timer.Done()
	return it.KeyValueIterator.Close()
}

func (d *db) RangeScan(request *proto.RangeScanRequest) (RangeScanIterator, error) {
	d.rangeScanCounter.Add(1)
	d.readOpsTotal.Add(1)

	// Loaded before the iterator, which holds the records of the time it's
	// created: the filter goes once its last step deleted the records
	splitFilter := d.deferredSplitFilter.Load()
	it, err := d.kv.RangeScan(request.StartInclusive, request.EndExclusive, kvstore.IteratorOpts{
		IncludeInternalKeys: request.IncludeInternalKeys,
		IncludeUpperBound:   request.EndInclusive,
	})
	if err != nil {
		return nil, err
	}
	if splitFilter != nil {
		it = newKeptRecordsIterator(it, splitFilter)
	}

	return &rangeScanIterator{
		KeyValueIterator: it,
		timer:            d.listLatencyHisto.Timer(),
		includeValues:    request.IncludeValues == nil || *request.IncludeValues,
	}, nil
}

func (d *db) KeyPrefixIterator(prefix, end string) (PrefixIterator, error) {
	it, err := d.kv.KeyPrefixIterator(prefix, end)
	if err != nil {
		return nil, err
	}
	return &prefixIterator{PrefixIterator: it, d: d}, nil
}

type prefixIterator struct {
	kvstore.PrefixIterator
	d *db
}

func (it *prefixIterator) Record(key string, includeValue bool) (*proto.GetResponse, error) {
	// A record counts as a get, and as a read of the shard for the auto split,
	// but isn't timed: a scan reads one per entry, and is timed as a list
	it.d.getCounter.Add(1)
	it.d.readOpsTotal.Add(1)

	value, err := it.Lookup(key)
	if errors.Is(err, errs.ErrDBKeyNotFound) {
		return &proto.GetResponse{Status: proto.Status_KEY_NOT_FOUND}, nil
	} else if err != nil {
		return nil, errors.Wrap(err, "oxia db: failed to read the record")
	}
	return newGetResponse(&proto.GetRequest{Key: key, IncludeValue: includeValue}, key, value)
}

func (d *db) ListPrefix(prefix, end string) (PrefixIterator, error) {
	d.listCounter.Add(1)
	d.readOpsTotal.Add(1)

	it, err := d.KeyPrefixIterator(prefix, end)
	if err != nil {
		return nil, err
	}

	return &listPrefixIterator{
		PrefixIterator: it,
		timer:          d.listLatencyHisto.Timer(),
	}, nil
}

type listPrefixIterator struct {
	PrefixIterator
	timer metric.Timer
}

func (it *listPrefixIterator) Close() error {
	it.timer.Done()
	return it.PrefixIterator.Close()
}

func (d *db) CompareKeys(a, b string) int {
	return d.kv.CompareKeys(a, b)
}

func (d *db) KeySorting() proto.KeySortingType {
	return d.kv.KeySorting()
}

func (d *db) ReadCommitOffset() (int64, error) {
	return d.readASCIILongOrDefault(commitOffsetKey, constant.I64NegativeOne)
}

func (d *db) Flush() error {
	return d.kv.Flush()
}

func (d *db) readLastVersionId() (int64, error) {
	return d.readASCIILongOrDefault(commitLastVersionIdKey, constant.I64NegativeOne)
}
func (d *db) readLastChecksum() (crc.Checksum, error) {
	cs, err := d.readASCIILongOrDefault(commitChecksumKey, constant.I64Zero)
	if err != nil {
		return 0, err
	}
	return crc.Checksum(uint32(cs)), nil
}

func (d *db) recoverFeatureFlags() error {
	// Use a prefix break instead of an upper bound because key ordering can be
	// natural or hierarchical, and the safe upper bound differs between them.
	it, err := d.kv.KeyRangeScan(featureFlagKeyPrefix+"/", "", kvstore.ShowInternalKeys)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.Valid() {
		key := it.Key()
		if !strings.HasPrefix(key, featureFlagKeyPrefix+"/") {
			break
		}

		featureValue, err := strconv.ParseInt(strings.TrimPrefix(key, featureFlagKeyPrefix+"/"), 10, 32)
		if err != nil {
			return errors.Wrapf(err, "invalid feature flag key %q", key)
		}
		if featureValue < 0 {
			return errors.Errorf("invalid feature flag key %q", key)
		}

		f := proto.Feature(featureValue)
		if key != featureFlagKey(f) {
			return errors.Errorf("invalid feature flag key %q", key)
		}
		if !featurepkg.IsSupported(f) {
			// This covers both a rolled-back binary reopening a database with
			// newer features enabled and a snapshot carrying such flags:
			// serving the shard would apply entries with the feature off and
			// silently diverge from the rest of the ensemble.
			return errors.Wrapf(constant.ErrUnsupportedFeatures,
				"feature %s is enabled in the database but not supported by this binary; refusing to serve the shard", f)
		}
		d.enabledFeatures.Store(f, true)

		it.Next()
	}

	// The iteration also stops when a read fails
	if err := it.Error(); err != nil {
		return errors.Wrap(err, "failed to read the feature flags")
	}
	return nil
}

func (d *db) readLastNotificationOffset() (int64, error) {
	key, _, closer, err := d.kv.Get(lastNotificationKey, kvstore.ComparisonFloor, kvstore.ShowInternalKeys)
	if errors.Is(err, errs.ErrDBKeyNotFound) {
		d.log.Debug("No notification offset found")
		return constant.I64NegativeOne, nil
	}
	if err != nil {
		return constant.I64NegativeOne, err
	}
	defer closer.Close()

	if !strings.HasPrefix(key, notificationsPrefix+"/") {
		d.log.Debug("No notification offset found", slog.String("floor-key", key))
		return constant.I64NegativeOne, nil
	}

	return parseNotificationKey(key)
}

func (d *db) readASCIILongOrDefault(key string, defaultValue int64) (int64, error) {
	return readASCIILongOrDefault(d.kv, key, defaultValue)
}

// readASCIILongOrDefault reads the integer written in ASCII under key, or
// returns defaultValue when the key is absent.
func readASCIILongOrDefault(kv pointReader, key string, defaultValue int64) (int64, error) {
	getReq := &proto.GetRequest{
		Key:          key,
		IncludeValue: true,
	}
	gr, err := applyGet(kv, getReq)
	if err != nil {
		return 0, err
	}
	if gr.Status == proto.Status_KEY_NOT_FOUND {
		return defaultValue, nil
	}

	var res int64
	if _, err = fmt.Sscanf(string(gr.Value), "%d", &res); err != nil {
		return 0, err
	}
	return res, nil
}

func (d *db) UpdateTerm(newTerm int64, options TermOptions) error {
	batch := d.kv.NewWriteBatch()
	defer batch.Close()

	timestamp := uint64(d.clock.Now().UnixMilli())
	if err := d.applyPut(batch, nil, nil, &proto.PutRequest{
		Key:   termKey,
		Value: []byte(fmt.Sprintf("%d", newTerm)),
	}, timestamp, NoOpCallback, true, nil, nil, nil); err != nil {
		return err
	}

	serOptions, err := d.marshalJSON(options)
	if err != nil {
		return err
	}
	if err := d.applyPut(batch, nil, nil, &proto.PutRequest{
		Key:   termOptionsKey,
		Value: serOptions,
	}, timestamp, NoOpCallback, true, nil, nil, nil); err != nil {
		return err
	}

	if err := batch.Commit(); err != nil {
		return err
	}

	// Since the term change is not stored in the WAL, we must force
	// the database to flush, in order to ensure the term change is durable
	return d.kv.Flush()
}

func (d *db) ReadTerm() (term int64, options TermOptions, err error) {
	getReq := &proto.GetRequest{
		Key:          termKey,
		IncludeValue: true,
	}
	gr, err := applyGet(d.kv, getReq)
	if err != nil {
		return wal.InvalidTerm, TermOptions{}, err
	}
	if gr.Status == proto.Status_KEY_NOT_FOUND {
		return wal.InvalidTerm, TermOptions{}, nil
	}

	if _, err = fmt.Sscanf(string(gr.Value), "%d", &term); err != nil {
		return wal.InvalidTerm, TermOptions{}, err
	}

	if gr, err = applyGet(d.kv, &proto.GetRequest{Key: termOptionsKey, IncludeValue: true}); err != nil {
		return wal.InvalidTerm, TermOptions{}, err
	}

	if gr.Status == proto.Status_KEY_NOT_FOUND {
		options = TermOptions{}
	} else {
		if err := json.Unmarshal(gr.Value, &options); err != nil {
			return wal.InvalidTerm, TermOptions{}, err
		}
	}

	return term, options, nil
}

// applyPut applies putReq to the batch and writes its response to pr. A put
// that succeeds gets version in its response, filled with the new version of
// the record. An internal put has no response: pr and version are nil. A split
// child that still holds records outside its hash range passes its deferred
// filter, splitFilter (see checkExpectedVersionId).
//
//nolint:revive
func (d *db) applyPut(batch kvstore.WriteBatch, baseVersionId *atomic.Int64, notifications *Notifications,
	putReq *proto.PutRequest, timestamp uint64,
	updateOperationCallback UpdateOperationCallback, internal bool,
	pr *proto.PutResponse, version *proto.Version, splitFilter *DeferredSplitFilter) error {
	if status := updateOperationCallback.ValidatePut(putReq, d); status != proto.Status_OK {
		pr.Status = status
		return nil
	}

	var se *proto.StorageEntry
	var err error
	var newKey string
	if len(putReq.GetSequenceKeyDelta()) > 0 {
		if newKey, err = generateUniqueKeyFromSequences(batch, putReq, d); err == nil {
			putReq.Key = newKey
		}
	} else if !internal {
		se, err = d.checkExpectedVersionId(batch, putReq.Key, putReq.ExpectedVersionId, splitFilter,
			updateOperationCallback)
	}

	switch {
	case errors.Is(err, errs.ErrDBBadVersion):
		pr.Status = proto.Status_UNEXPECTED_VERSION_ID
		return nil
	case errors.Is(err, errs.ErrDBInvalidSequentialKey) && d.IsFeatureEnabled(proto.Feature_FEATURE_SEQUENCE_KEY_VALIDATION):
		// Only this put fails, instead of the whole write request with its
		// other operations
		pr.Status = proto.Status_INVALID_ARGUMENT
		return nil
	case err != nil:
		return errors.Wrap(err, "oxia db: failed to apply batch")
	}

	// No version conflict.
	// The closure returns whichever entry is current on exit: se is nil for a
	// new key and replaced with a pooled entry below, and the callback paths
	// can return early before that happens.
	defer func() { se.ReturnToVTPool() }()

	versionId := wal.InvalidOffset
	if !internal {
		status, err := updateOperationCallback.OnPut(batch, notifications, putReq, se, d)
		if err != nil {
			return err
		}
		if status != proto.Status_OK {
			pr.Status = status
			return nil
		}
		if putReq.OverrideVersionId != nil {
			versionId = *putReq.OverrideVersionId
		} else {
			versionId = baseVersionId.Add(1)
		}
	}

	if se == nil {
		se = proto.StorageEntryFromVTPool()
		se.VersionId = versionId
		se.ModificationsCount = 0
		se.Value = putReq.Value
		se.CreationTimestamp = timestamp
		se.ModificationTimestamp = timestamp
		se.SessionId = putReq.SessionId
		se.ClientIdentity = putReq.ClientIdentity
		se.PartitionKey = putReq.PartitionKey
	} else {
		se.VersionId = versionId
		se.ModificationsCount++
		se.Value = putReq.Value
		se.ModificationTimestamp = timestamp
		se.SessionId = putReq.SessionId
		se.ClientIdentity = putReq.ClientIdentity
		se.PartitionKey = putReq.PartitionKey
	}

	if putReq.OverrideModificationsCount != nil {
		se.ModificationsCount = *putReq.OverrideModificationsCount
	}

	se.SecondaryIndexes = putReq.SecondaryIndexes

	// Marshal the entry directly into the batch arena: marshal-then-Put would
	// allocate an intermediate buffer and copy the entry twice
	err = batch.PutMarshalable(putReq.Key, se)
	// The entry borrowed the request's buffers (Value, SecondaryIndexes), and
	// the marshal above was their last reader. Detach them before the pool
	// return: ResetVT keeps the Value capacity and the SecondaryIndexes slice
	// for reuse, and a later Deserialize into this pooled entry appends into
	// that capacity — the apply path decodes requests with UnmarshalVTUnsafe,
	// so the borrowed buffer is the WAL entry payload, still aliased by every
	// other operation of the same entry.
	se.Value = nil
	se.SecondaryIndexes = nil
	if err != nil {
		return err
	}

	if notifications != nil {
		notifications.Modified(putReq.Key, se.VersionId, se.ModificationsCount)
	}

	if internal {
		return nil
	}

	*version = proto.Version{
		VersionId:          se.VersionId,
		ModificationsCount: se.ModificationsCount,
		CreatedTimestamp:   se.CreationTimestamp,
		ModifiedTimestamp:  se.ModificationTimestamp,
		SessionId:          se.SessionId,
		ClientIdentity:     se.ClientIdentity,
	}

	if d.log.Enabled(context.Background(), slog.LevelDebug) {
		d.log.Debug(
			"Applied put operation",
			slog.String("key", putReq.Key),
			slog.Any("version", version),
		)
	}

	pr.Version = version
	if newKey != "" {
		// Return the address of a copy: the address of newKey would move it
		// to the heap on every put, while only the sequential ones return it
		key := newKey
		pr.Key = &key
	}
	return nil
}

func (d *db) applyDelete(batch kvstore.WriteBatch, notifications *Notifications, delReq *proto.DeleteRequest,
	updateOperationCallback UpdateOperationCallback, res *proto.DeleteResponse, splitFilter *DeferredSplitFilter) error {
	se, err := d.checkExpectedVersionId(batch, delReq.Key, delReq.ExpectedVersionId, splitFilter,
		updateOperationCallback)
	if se != nil {
		defer se.ReturnToVTPool()
	}

	switch {
	case errors.Is(err, errs.ErrDBBadVersion):
		res.Status = proto.Status_UNEXPECTED_VERSION_ID
		return nil
	case err != nil:
		return errors.Wrap(err, "oxia db: failed to apply batch")
	case se == nil:
		res.Status = proto.Status_KEY_NOT_FOUND
		return nil
	default:
		err = updateOperationCallback.OnDeleteWithEntry(batch, notifications, delReq.Key, se, d)
		if err != nil {
			return err
		}

		if err = batch.Delete(delReq.Key); err != nil {
			return err
		}

		if notifications != nil {
			notifications.Deleted(delReq.Key)
		}

		if d.log.Enabled(context.Background(), slog.LevelDebug) {
			d.log.Debug(
				"Applied delete operation",
				slog.String("key", delReq.Key),
			)
		}
		res.Status = proto.Status_OK
		return nil
	}
}

const DeleteRangeThreshold = 100

func (d *db) applyDeleteRange(batch kvstore.WriteBatch, notifications *Notifications, delReq *proto.DeleteRangeRequest, updateOperationCallback UpdateOperationCallback) (*proto.DeleteRangeResponse, error) {
	// With the feature, a delete range covers either regular keys or internal
	// keys. One that covers both, e.g. from a regular key to an internal one,
	// gets the INVALID_ARGUMENT status, before the callbacks run and before its
	// notification.
	//
	// In a range over the internal keys, the notification records are deleted
	// without being read: they are not storage entries. Each replica trims them
	// on its own schedule, so the ones in the range differ between replicas:
	// the range is deleted with a range deletion, whatever its size, as
	// deleting the records one by one would make the batch, and the DB
	// checksum, differ between replicas.
	endExclusive, internalKeys, regularKeys := d.deleteRangeEnd(batch, delReq)
	if internalKeys && regularKeys {
		return &proto.DeleteRangeResponse{Status: proto.Status_INVALID_ARGUMENT}, nil
	}

	if notifications != nil {
		// The notification keeps the end of the request, even when it is
		// empty: the clients read that as all the records from the start on,
		// which is what the range deletes. The end of the scan, "__oxia/",
		// would read as a different range: the clients don't sort the internal
		// keys after all the others.
		notifications.DeletedRange(delReq.StartInclusive, delReq.EndExclusive)
	}

	it, err := batch.RangeScan(delReq.StartInclusive, endExclusive)
	if err != nil {
		return nil, err
	}
	var validKeys []string
	var validKeysNum = 0
	for ; it.Valid(); it.Next() {
		key := it.Key()
		if internalKeys && strings.HasPrefix(key, notificationsPrefix+"/") {
			// No session or secondary index entry to clean up: the range
			// deletion below removes the record, which can't stay cached
			d.notificationsTracker.RecordsDeleted()
			continue
		}
		validKeysNum++
		if validKeysNum <= DeleteRangeThreshold {
			validKeys = append(validKeys, key)
		}
		value, err := it.Value()
		if err != nil {
			return nil, errors.Wrap(multierr.Combine(err, it.Close()), "oxia db: failed to get value on delete range")
		}
		se := proto.StorageEntryFromVTPool()
		if err = DeserializeMetadata(value, se); err != nil {
			se.ReturnToVTPool()
			return nil, errors.Wrap(deserializeFailure(key, err, it.Close()),
				"oxia db: failed to deserialize value on delete range")
		}
		if err = updateOperationCallback.OnDeleteWithEntry(batch, notifications, key, se, d); err != nil {
			se.ReturnToVTPool()
			return nil, errors.Wrap(multierr.Combine(err, it.Close()), "oxia db: failed to callback on delete range")
		}
		se.ReturnToVTPool()
	}
	if err := it.Close(); err != nil {
		return nil, errors.Wrap(err, "oxia db: failed to close iterator on delete range")
	}
	if internalKeys || validKeysNum > DeleteRangeThreshold {
		err = batch.DeleteRange(delReq.StartInclusive, endExclusive)
	} else {
		err = deleteKeys(batch, validKeys)
	}
	if err != nil {
		return nil, errors.Wrap(err, "oxia db: failed to delete range")
	}

	if d.log.Enabled(context.Background(), slog.LevelDebug) {
		d.log.Debug(
			"Applied delete range operation",
			slog.String("key-start", delReq.StartInclusive),
			slog.String("key-end", endExclusive),
		)
	}
	return &proto.DeleteRangeResponse{Status: proto.Status_OK}, nil
}

// deleteRangeEnd returns the end of the keys that a delete range covers, and
// whether they include internal keys and regular keys, which it reports with
// the feature only.
func (d *db) deleteRangeEnd(batch kvstore.WriteBatch, delReq *proto.DeleteRangeRequest) (
	endExclusive string, internalKeys, regularKeys bool) {
	endExclusive = delReq.EndExclusive
	if !d.IsFeatureEnabled(proto.Feature_FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS) {
		return endExclusive, false, false
	}
	if endExclusive == "" {
		// A range without an end stops before the internal keys, which sort at
		// or after their prefix with either key encoder. Every regular key
		// sorts before it, but for the natural keys that start with 0xff
		// bytes, which are not valid UTF-8.
		endExclusive = constant.InternalKeyPrefix
	}
	internalKeys, regularKeys = batch.RangeOverlaps(delReq.StartInclusive, endExclusive)
	return endExclusive, internalKeys, regularKeys
}

func deleteKeys(batch kvstore.WriteBatch, keys []string) error {
	for _, key := range keys {
		if err := batch.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

// pointReader is the point read of a kvstore.KV, which the reader of a
// snapshot's files provides as well.
type pointReader interface {
	Get(key string, comparisonType kvstore.ComparisonType, opts kvstore.IteratorOpts) (storedKey string, value []byte, closer io.Closer, err error)
}

func applyGet(kv pointReader, getReq *proto.GetRequest) (*proto.GetResponse, error) {
	switch getReq.GetComparisonType() {
	case proto.KeyComparisonType_EQUAL, proto.KeyComparisonType_FLOOR, proto.KeyComparisonType_CEILING,
		proto.KeyComparisonType_LOWER, proto.KeyComparisonType_HIGHER:
	default:
		return nil, errors.Errorf("unsupported comparison type: %v", getReq.GetComparisonType())
	}

	key, value, closer, err := kv.Get(getReq.Key, kvstore.ComparisonType(getReq.GetComparisonType()), kvstore.NoInternalKeys)

	if errors.Is(err, errs.ErrDBKeyNotFound) {
		return &proto.GetResponse{Status: proto.Status_KEY_NOT_FOUND}, nil
	} else if err != nil {
		return nil, errors.Wrap(err, "oxia db: failed to apply batch")
	}

	res, err := newGetResponse(getReq, key, value)
	if err = multierr.Append(err, closer.Close()); err != nil {
		return nil, err
	}
	return res, nil
}

// newGetResponse returns the response to getReq that found the record at key,
// whose entry is value.
func newGetResponse(getReq *proto.GetRequest, key string, value []byte) (*proto.GetResponse, error) {
	// The unmarshal aliases value: copy out only the fields the response
	// returns, and drop the partition key and secondary indexes uncopied
	se := proto.StorageEntryFromVTPool()
	deserializeErr := se.UnmarshalVTUnsafe(value)

	var res *proto.GetResponse
	if deserializeErr == nil {
		res = &proto.GetResponse{
			Version: &proto.Version{
				VersionId:          se.VersionId,
				ModificationsCount: se.ModificationsCount,
				CreatedTimestamp:   se.CreationTimestamp,
				ModifiedTimestamp:  se.ModificationTimestamp,
				SessionId:          se.SessionId,
			},
		}
		if getReq.IncludeValue {
			res.Value = bytes.Clone(se.Value)
		}
		if se.ClientIdentity != nil {
			ci := strings.Clone(*se.ClientIdentity)
			res.Version.ClientIdentity = &ci
		}
	} else {
		deserializeErr = errors.Wrap(deserializeErr, "failed to Deserialize storage entry")
	}

	// The pool keeps the Value capacity, which must not alias the read buffer
	se.Value = nil
	se.ReturnToVTPool()

	if deserializeErr != nil {
		return nil, deserializeErr
	}

	if getReq.ComparisonType != proto.KeyComparisonType_EQUAL {
		// Return the address of a copy: the address of key would move it to
		// the heap on every get, while the EQUAL ones don't return it
		foundKey := key
		res.Key = &foundKey
	}

	return res, nil
}

// GetStorageEntryMetadata reads the storage entry for key, skipping the value
// payload: the returned entry has Value nil and owns the rest of its fields.
// All the consumers of an existing entry (version checks, session shadows,
// secondary-index cleanup) only need the metadata, and copying the old value
// just to discard it costs a full memcpy per overwrite — and pins
// max-value-sized buffers in the entry pool.
func GetStorageEntryMetadata(batch kvstore.WriteBatch, key string) (*proto.StorageEntry, error) {
	value, closer, err := batch.Get(key)
	if err != nil {
		return nil, err
	}

	se := proto.StorageEntryFromVTPool()

	if err = DeserializeMetadata(value, se); err != nil {
		se.ReturnToVTPool()
		return nil, deserializeFailure(key, err, closer.Close())
	}
	if err = closer.Close(); err != nil {
		se.ReturnToVTPool()
		return nil, err
	}
	return se, nil
}

// checkExpectedVersionId returns the entry of the record at key, if any, once
// it checked that the record has the expected version id. A split child that
// still holds records outside its hash range passes its deferred filter,
// splitFilter: a record it doesn't keep doesn't exist (see filterEntry).
func (d *db) checkExpectedVersionId(batch kvstore.WriteBatch, key string, expectedVersionId *int64,
	splitFilter *DeferredSplitFilter, updateOperationCallback UpdateOperationCallback) (*proto.StorageEntry, error) {
	se, err := GetStorageEntryMetadata(batch, key)
	if err == nil && splitFilter != nil {
		if se, err = d.filterEntry(batch, key, se, splitFilter, updateOperationCallback); err == nil && se == nil {
			err = errs.ErrDBKeyNotFound
		}
	}
	if err != nil {
		if errors.Is(err, errs.ErrDBKeyNotFound) {
			if expectedVersionId == nil || *expectedVersionId == versionIdNotExists {
				// OK, we were checking that the key was not there, and it's indeed not there
				return nil, nil //nolint:nilnil
			}

			return nil, errs.ErrDBBadVersion
		}
		return nil, err
	}

	if expectedVersionId != nil {
		// A record that exists never satisfies versionIdNotExists, not even one
		// that holds it as its version id. The shard has to have negotiated the
		// feature first: a replica that rejects the write while another applies
		// it would commit different data at the same log offset
		assertsNotExists := *expectedVersionId == versionIdNotExists &&
			d.IsFeatureEnabled(proto.Feature_FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS)
		if assertsNotExists || se.VersionId != *expectedVersionId {
			se.ReturnToVTPool()
			return nil, errs.ErrDBBadVersion
		}
	}

	return se, nil
}

// DeserializeMetadata fills se from buf without copying the value payload:
// the unmarshal aliases buf, then every field that must outlive buf is copied
// out and Value is dropped.
func DeserializeMetadata(buf []byte, se *proto.StorageEntry) error {
	if err := se.UnmarshalVTUnsafe(buf); err != nil {
		// The unmarshal can fail after the value: drop it too, as the pool
		// keeps the Value capacity
		se.Value = nil
		return errors.Wrap(err, "failed to Deserialize storage entry")
	}

	se.Value = nil
	if se.ClientIdentity != nil {
		ci := strings.Clone(*se.ClientIdentity)
		se.ClientIdentity = &ci
	}
	if se.PartitionKey != nil {
		pk := strings.Clone(*se.PartitionKey)
		se.PartitionKey = &pk
	}
	for _, si := range se.SecondaryIndexes {
		si.IndexName = strings.Clone(si.IndexName)
		si.SecondaryKey = strings.Clone(si.SecondaryKey)
	}
	return nil
}

func Deserialize(value []byte, se *proto.StorageEntry) error {
	if err := se.UnmarshalVT(value); err != nil {
		return errors.Wrap(err, "failed to Deserialize storage entry")
	}

	return nil
}

func (d *db) ReadNextNotifications(ctx context.Context, startOffset int64) ([]proto.EncodedNotificationBatch, error) {
	if !d.notificationsEnabled.Load() {
		return nil, errors.Wrap(errs.ErrUnavailable, "notifications disabled")
	}
	batches, err := d.notificationsTracker.ReadNextNotifications(ctx, startOffset)
	if err != nil {
		return nil, err
	}
	// Loaded after the read: a split child records where the batches it
	// inherited end before it writes a batch of its own
	if inherited := d.inheritedNotifications.Load(); inherited != nil {
		return inherited.filter(batches, d.marshalNotifications)
	}
	return batches, nil
}

func (d *db) TrimmedNotificationsOffset() int64 {
	return d.notificationsTracker.TrimmedOffset()
}

func ToDbOption(opt *proto.NewTermOptions) TermOptions {
	to := TermOptions{NotificationsEnabled: true}
	if opt != nil {
		to.NotificationsEnabled = opt.EnableNotifications
		if len(opt.Features) > 0 {
			to.Features = slices.Clone(opt.Features)
			slices.Sort(to.Features)
		}
	}

	return to
}
