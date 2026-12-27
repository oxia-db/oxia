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

package kvstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oxia-db/oxia/oxiad/common/errs"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/pkg/errors"
	"go.uber.org/multierr"

	"github.com/oxia-db/oxia/common/failpoint"
	"github.com/oxia-db/oxia/oxiad/common/crc"

	"github.com/oxia-db/oxia/common/proto"

	"github.com/oxia-db/oxia/common/cache"

	"github.com/oxia-db/oxia/common/compare"
	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/metric"
	"github.com/oxia-db/oxia/common/validation"
)

func AbbreviatedKeyDisableSlash(key []byte) uint64 {
	slashPosition := bytes.IndexByte(key, '/')
	if slashPosition != -1 {
		return math.MaxUint64
	}
	return pebble.DefaultComparer.AbbreviatedKey(key)
}

var (
	OxiaSlashSpanComparer = &pebble.Comparer{
		Compare:              compare.CompareWithSlash,
		Equal:                pebble.DefaultComparer.Equal,
		AbbreviatedKey:       AbbreviatedKeyDisableSlash,
		FormatKey:            pebble.DefaultComparer.FormatKey,
		FormatValue:          pebble.DefaultComparer.FormatValue,
		Separator:            pebble.DefaultComparer.Separator,
		Split:                func([]byte) int { return 0 },
		ComparePointSuffixes: compare.CompareWithSlash,
		CompareRangeSuffixes: compare.CompareWithSlash,
		Successor:            pebble.DefaultComparer.Successor,
		ImmediateSuccessor:   pebble.DefaultComparer.ImmediateSuccessor,
		Name:                 "oxia-slash-spans",
	}
)

const (
	// memTableSize is the Pebble default, set explicitly because the memtable
	// slots of the cache are sized after it.
	memTableSize = 4 * 1024 * 1024

	// memTableSlotSize is the cache space that the memtables of a shard
	// reserve once they have grown to full size: the mutable memtable, and
	// the flushed one that Pebble keeps to recycle.
	memTableSlotSize = 2 * memTableSize

	// maxMemTableSlots is how many open shards get the space of their
	// memtables on top of the configured cache size. A free slot costs no
	// memory. Past that many shards, the memtables of the others take their
	// space from the blocks.
	maxMemTableSlots = 1024
)

type PebbleFactory struct {
	dataDir string
	cache   *pebble.Cache
	options *FactoryOptions

	// memTableSlots holds the release of the placeholder reservation of each
	// free memtable slot
	memTableSlotsLock sync.Mutex
	memTableSlots     []func()

	// snapshotCounter names the snapshot directories, across every database
	// the factory opens: a database reopened on the same shard must not
	// reuse the path of a snapshot a caller still holds
	snapshotCounter atomic.Int64

	// generations counts the replacements of the database of each shard,
	// see Factory.DatabaseGeneration
	generationsLock sync.Mutex
	generations     map[string]uint64

	gaugeCacheSize metric.Gauge
}

func NewPebbleKVFactory(options *FactoryOptions) (Factory, error) {
	if options == nil {
		options = DefaultFactoryOptions
	}
	options.EnsureDefaults()

	// Pebble reserves the memory of the memtables in the block cache, so that
	// the cache bounds both. The shards share the cache: with enough of them,
	// their memtables would leave no room for the blocks. So the cache gets a
	// slot for the memtables of each shard on top of the configured size, and
	// each free slot is held by a placeholder reservation, which a shard
	// releases while it is open. The blocks keep the configured size.
	blockCache := pebble.NewCache(options.CacheSizeMB*1024*1024 + maxMemTableSlots*memTableSlotSize)
	memTableSlots := make([]func(), maxMemTableSlots)
	for i := range memTableSlots {
		memTableSlots[i] = blockCache.Reserve(memTableSlotSize)
	}

	pf := &PebbleFactory{
		dataDir:       options.DataDir,
		options:       options,
		memTableSlots: memTableSlots,

		// Share a single cache instance across the databases for all the shards
		cache: blockCache,

		gaugeCacheSize: metric.NewGauge("oxia_server_kv_pebble_max_cache_size",
			"The max size configured for the Pebble block cache in bytes",
			metric.Bytes, map[string]any{}, func() int64 {
				return options.CacheSizeMB * 1024 * 1024
			}),
	}

	// Cleanup leftover snapshots from previous runs
	if err := pf.cleanupSnapshots(); err != nil {
		return nil, errors.Wrap(err, "failed to delete database snapshots")
	}

	return pf, nil
}

// The snapshots are left behind by a previous run: the "snapshots" name is
// reserved, so nothing else can be in there.
func (p *PebbleFactory) cleanupSnapshots() error {
	return p.options.FS.RemoveAll(filepath.Join(p.dataDir, validation.KeywordNamespaceSnapshots))
}

func (p *PebbleFactory) Close() error {
	p.gaugeCacheSize.Unregister()
	p.cache.Unref()
	return nil
}

// takeMemTableSlot releases a placeholder reservation, to make room for the
// memtables of a shard. It returns false when every slot is taken.
func (p *PebbleFactory) takeMemTableSlot() bool {
	p.memTableSlotsLock.Lock()
	defer p.memTableSlotsLock.Unlock()
	n := len(p.memTableSlots)
	if n == 0 {
		return false
	}
	p.memTableSlots[n-1]()
	p.memTableSlots = p.memTableSlots[:n-1]
	return true
}

// returnMemTableSlot holds a slot with a placeholder reservation again, once
// the memtables of the shard that had it are freed.
func (p *PebbleFactory) returnMemTableSlot() {
	p.memTableSlotsLock.Lock()
	defer p.memTableSlotsLock.Unlock()
	p.memTableSlots = append(p.memTableSlots, p.cache.Reserve(memTableSlotSize))
}

func (p *PebbleFactory) NewKV(namespace string, shardId int64, keySorting proto.KeySortingType) (KV, error) {
	return newKVPebble(p, namespace, shardId, keySorting, p.options.Failpoints)
}

func (p *PebbleFactory) NewSnapshotLoader(namespace string, shardId int64) (SnapshotLoader, error) {
	return newPebbleSnapshotLoader(p, p.options.FS, namespace, shardId)
}

func (p *PebbleFactory) DatabaseDir(namespace string, shardId int64) string {
	return p.getKVPath(namespace, shardId)
}

func (p *PebbleFactory) DatabaseGeneration(namespace string, shardId int64) uint64 {
	p.generationsLock.Lock()
	defer p.generationsLock.Unlock()
	return p.generations[generationKey(namespace, shardId)]
}

// databaseReplaced records that the database of a shard is being replaced
// or deleted.
func (p *PebbleFactory) databaseReplaced(namespace string, shardId int64) {
	p.generationsLock.Lock()
	defer p.generationsLock.Unlock()
	if p.generations == nil {
		p.generations = map[string]uint64{}
	}
	p.generations[generationKey(namespace, shardId)]++
}

func generationKey(namespace string, shardId int64) string {
	return fmt.Sprintf("%s/%d", namespace, shardId)
}

// getKVPath returns the directory of the shard. The namespace must have passed
// validation.ValidateNamespace, which keeps the path inside the data directory.
func (p *PebbleFactory) getKVPath(namespace string, shard int64) string {
	return filepath.Join(p.dataDir, namespace, fmt.Sprint("shard-", shard))
}

// getSnapshotsPath returns the directory of the snapshots of the shard: the
// ones that it sends, and the one that it installs.
func (p *PebbleFactory) getSnapshotsPath(shard int64) string {
	return filepath.Join(p.dataDir, validation.KeywordNamespaceSnapshots, fmt.Sprint("shard-", shard))
}

type Pebble struct {
	ctx          context.Context
	cancel       context.CancelFunc
	factory      *PebbleFactory
	namespace    string
	shardId      int64
	dbPath       string
	db           *pebble.DB
	writeOptions *pebble.WriteOptions
	memTableSlot bool

	keyEncoder compare.Encoder

	dbMetrics          func() *pebble.Metrics
	gauges             []metric.Gauge
	batchCommitLatency metric.LatencyHistogram

	writeBytes  metric.Counter
	writeCount  metric.Counter
	readBytes   metric.Counter
	readCount   metric.Counter
	readLatency metric.LatencyHistogram
	writeErrors metric.Counter
	readErrors  metric.Counter

	batchSizeHisto  metric.Histogram
	batchCountHisto metric.Histogram

	memTableStalls  metric.Counter
	l0Stalls        metric.Counter
	writeStallTime  metric.Counter
	writeStallStart atomic.Int64

	failpoints *failpoint.Failpoints
}

func newKVPebble(factory *PebbleFactory, namespace string, shardId int64, keySorting proto.KeySortingType, failpoints *failpoint.Failpoints) (KV, error) {
	if err := validation.ValidateNamespace(namespace); err != nil {
		return nil, err
	}

	ctx, cancelFunc := context.WithCancel(context.Background())
	labels := metric.LabelsForShard(namespace, shardId)
	stallLabels := func(reason string) map[string]any {
		l := metric.LabelsForShard(namespace, shardId)
		l["reason"] = reason
		return l
	}
	pb := &Pebble{
		ctx:        ctx,
		cancel:     cancelFunc,
		factory:    factory,
		namespace:  namespace,
		shardId:    shardId,
		dbPath:     factory.getKVPath(namespace, shardId),
		failpoints: failpoints,

		batchCommitLatency: metric.NewLatencyHistogram("oxia_server_kv_batch_commit_latency",
			"The latency for committing a batch into the database", labels),
		readLatency: metric.NewLatencyHistogram("oxia_server_kv_read_latency",
			"The latency for reading a value from the database", labels),
		writeBytes: metric.NewCounter("oxia_server_kv_write",
			"The amount of bytes written into the database", metric.Bytes, labels),
		writeCount: metric.NewCounter("oxia_server_kv_write_ops",
			"The amount of write operations", "count", labels),
		readBytes: metric.NewCounter("oxia_server_kv_read",
			"The amount of bytes read from the database", metric.Bytes, labels),
		readCount: metric.NewCounter("oxia_server_kv_read_ops",
			"The amount of read operations", "count", labels),
		writeErrors: metric.NewCounter("oxia_server_kv_write_errors",
			"The count of write operations errors", "count", labels),
		readErrors: metric.NewCounter("oxia_server_kv_read_errors",
			"The count of read operations errors", "count", labels),

		batchSizeHisto: metric.NewBytesHistogram("oxia_server_kv_batch_size",
			"The size in bytes for a given batch", labels),
		batchCountHisto: metric.NewCountHistogram("oxia_server_kv_batch_count",
			"The number of operations in a given batch", labels),

		memTableStalls: metric.NewCounter("oxia_server_kv_pebble_write_stalls",
			"The number of times Pebble stopped the writes", "count", stallLabels("memtable")),
		l0Stalls: metric.NewCounter("oxia_server_kv_pebble_write_stalls",
			"The number of times Pebble stopped the writes", "count", stallLabels("l0")),
		writeStallTime: metric.NewCounter("oxia_server_kv_pebble_write_stall_time",
			"The time during which Pebble kept the writes stopped", metric.Milliseconds, labels),
	}

	log := slog.With(
		slog.String("component", "pebble"),
		slog.String("namespace", namespace),
		slog.Int64("shard", shardId),
	)
	pebbleConv := newPebbleDbConversion(log, factory.options.FS, pb.dbPath, pb.failpoints)
	// Before choosing the encoder: without a key sorting, it comes from the
	// marker of the database
	if err := pebbleConv.restoreBackup(); err != nil {
		return nil, errors.Wrap(err, "failed to convert db")
	}

	var err error
	if pb.keyEncoder, err = getKeyEncoder(pb.dbPath, keySorting); err != nil {
		return nil, err
	}

	// A point read that misses the block cache reads and decompresses a whole
	// block: 16 KiB blocks cost a fraction of the 64 KiB ones, and take about
	// the same disk space
	levelOptions := [7]pebble.LevelOptions{}
	levelOptions[0] = pebble.LevelOptions{
		BlockSize: 16 * 1024,
		Compression: func() *sstable.CompressionProfile {
			return sstable.NoCompression
		},
		FilterPolicy: bloom.FilterPolicy(10),
	}

	for i := 1; i < len(levelOptions); i++ {
		levelOptions[i] = pebble.LevelOptions{
			BlockSize: 16 * 1024,
			// Snappy rather than zstd: compactions take half the CPU, and a
			// block cache miss decompresses faster, for about a quarter more
			// disk space
			Compression: func() *sstable.CompressionProfile {
				return sstable.SnappyCompression
			},
			FilterPolicy: bloom.FilterPolicy(10),
		}
	}

	pbOptions := &pebble.Options{
		Cache:        factory.cache,
		MemTableSize: memTableSize,
		Levels:       levelOptions,
		FS:           factory.options.FS,
		DisableWAL:   !factory.options.UseWAL,
		Logger:       &pebbleLogger{log},
		// Pebble fills in the events left out, as it does without a listener
		EventListener: pb.writeStallListener(),

		FormatMajorVersion: pebble.FormatVirtualSSTables,
	}

	if err := pebbleConv.checkConvertDB(pb.keyEncoder); err != nil {
		return nil, errors.Wrap(err, "failed to convert db")
	}

	if err := createMarker(pb.dbPath, pb.keyEncoder.Name()); err != nil {
		return nil, errors.Wrap(err, "failed to create marker")
	}

	pb.memTableSlot = factory.takeMemTableSlot()
	db, err := pebble.Open(pb.dbPath, pbOptions)
	if err != nil {
		if pb.memTableSlot {
			factory.returnMemTableSlot()
		}
		return nil, errors.Wrapf(err, "failed to open database at %s", pb.dbPath)
	}

	pb.db = db

	if factory.options.SyncData {
		pb.writeOptions = pebble.Sync
	} else {
		pb.writeOptions = pebble.NoSync
	}

	// Cache the calls to db.Metrics() which are common to all the gauges
	pb.dbMetrics = cache.Memoize(func() *pebble.Metrics {
		return pb.db.Metrics()
	}, 5*time.Second)

	pb.gauges = []metric.Gauge{
		metric.NewGauge("oxia_server_kv_pebble_block_cache_used",
			"The size of the block cache used by a given db shard",
			metric.Bytes, labels, func() int64 {
				return pb.dbMetrics().BlockCache.Size
			}),
		metric.NewGauge("oxia_server_kv_pebble_block_cache_hits",
			"The number of hits in the block cache",
			"count", labels, func() int64 {
				return pb.dbMetrics().BlockCache.Hits
			}),
		metric.NewGauge("oxia_server_kv_pebble_block_cache_misses",
			"The number of misses in the block cache",
			"count", labels, func() int64 {
				return pb.dbMetrics().BlockCache.Misses
			}),
		metric.NewGauge("oxia_server_kv_pebble_read_iterators",
			"The number of iterators open",
			"value", labels, func() int64 {
				return pb.dbMetrics().TableIters
			}),

		metric.NewGauge("oxia_server_kv_pebble_compactions_total",
			"The number of compactions operations",
			"count", labels, func() int64 {
				return pb.dbMetrics().Compact.Count
			}),
		metric.NewGauge("oxia_server_kv_pebble_compaction_debt",
			"The estimated number of bytes that need to be compacted",
			metric.Bytes, labels, func() int64 {
				return int64(pb.dbMetrics().Compact.EstimatedDebt)
			}),
		metric.NewGauge("oxia_server_kv_pebble_l0_sublevels",
			"The number of sublevels in L0: Pebble stops the writes at 12",
			"count", labels, func() int64 {
				return int64(pb.dbMetrics().Levels[0].Sublevels)
			}),
		metric.NewGauge("oxia_server_kv_pebble_flush_total",
			"The total number of db flushes",
			"count", labels, func() int64 {
				return pb.dbMetrics().Flush.Count
			}),
		metric.NewGauge("oxia_server_kv_pebble_flush",
			"The total amount of bytes flushed into the db",
			metric.Bytes, labels, func() int64 {
				return pb.dbMetrics().Flush.WriteThroughput.Bytes
			}),
		metric.NewGauge("oxia_server_kv_pebble_memtable_size",
			"The size of the memtable",
			metric.Bytes, labels, func() int64 {
				return int64(pb.dbMetrics().MemTable.Size)
			}),

		metric.NewGauge("oxia_server_kv_pebble_disk_space",
			"The total size of all the db files",
			metric.Bytes, labels, func() int64 {
				return int64(pb.dbMetrics().DiskSpaceUsage())
			}),
		metric.NewGauge("oxia_server_kv_pebble_num_files_total",
			"The total number of files for the db",
			"count", labels, func() int64 {
				return pb.dbMetrics().Total().TablesCount
			}),
		metric.NewGauge("oxia_server_kv_pebble_read",
			"The total amount of bytes read at this db level",
			metric.Bytes, labels, func() int64 {
				return int64(pb.dbMetrics().Total().TableBytesRead)
			}),
		metric.NewGauge("oxia_server_kv_pebble_write_amplification_percent",
			"The total amount of bytes read at this db level",
			"percent", labels, func() int64 {
				t := pb.dbMetrics().Total()
				return int64(t.WriteAmp() * 100)
			}),
	}

	// Add the per-LSM level metrics
	for i := 0; i < 7; i++ {
		level := i
		labels := map[string]any{
			"shard": shardId,
			"level": level,
		}

		pb.gauges = append(pb.gauges,
			metric.NewGauge("oxia_server_kv_pebble_per_level_num_files",
				"The total number of files at this db level",
				"count", labels, func() int64 {
					return pb.dbMetrics().Levels[level].TablesCount
				}),
			metric.NewGauge("oxia_server_kv_pebble_per_level_size",
				"The total size in bytes of the files at this db level",
				metric.Bytes, labels, func() int64 {
					return pb.dbMetrics().Levels[level].TablesSize
				}),
			metric.NewGauge("oxia_server_kv_pebble_per_level_read",
				"The total amount of bytes read at this db level",
				metric.Bytes, labels, func() int64 {
					return int64(pb.dbMetrics().Levels[level].TableBytesRead)
				}),
		)
	}

	return pb, nil
}

// writeStallListener counts the write stalls of the db, and the time they
// last. Pebble stops the writes when its memtables are full while the previous
// one is still being flushed, or when L0 has too many sublevels.
func (p *Pebble) writeStallListener() *pebble.EventListener {
	return &pebble.EventListener{
		WriteStallBegin: func(info pebble.WriteStallBeginInfo) {
			p.writeStallStart.Store(time.Now().UnixNano())
			// "L0 file count limit exceeded" or "memtable count limit reached"
			if strings.HasPrefix(info.Reason, "L0") {
				p.l0Stalls.Inc()
			} else {
				p.memTableStalls.Inc()
			}
		},
		WriteStallEnd: func() {
			if start := p.writeStallStart.Swap(0); start != 0 {
				p.writeStallTime.Add(int(time.Since(time.Unix(0, start)).Milliseconds()))
			}
		},
	}
}

func (p *Pebble) Close() error {
	select {
	case <-p.ctx.Done():
		return nil
	default:
		p.cancel()
		for _, g := range p.gauges {
			g.Unregister()
		}

		err := multierr.Append(
			p.failpoints.Fail("close.flush", p.db.Flush()),
			p.db.Close())
		if p.memTableSlot {
			p.factory.returnMemTableSlot()
		}
		return err
	}
}

func (p *Pebble) Delete() error {
	p.factory.databaseReplaced(p.namespace, p.shardId)
	return multierr.Combine(
		p.Close(),
		os.RemoveAll(p.factory.getKVPath(p.namespace, p.shardId)),
	)
}

func (p *Pebble) Flush() error {
	return p.db.Flush()
}

func (p *Pebble) DiskSpaceUsage() uint64 {
	return p.db.Metrics().DiskSpaceUsage()
}

func (p *Pebble) NewWriteBatch() WriteBatch {
	return &PebbleBatch{p: p, b: p.db.NewIndexedBatch()}
}

// getFloor answers at one point in time: from the exact get or, when it misses,
// from one iterator that searches the key and the keys below it. A batch can add
// the key between the two reads: a search below the key alone would skip it, and
// could return a key that was the floor at neither point.
func (p *Pebble) getFloor(key []byte, itOpts IteratorOpts) (returnedKey string, value []byte, closer io.Closer, err error) {
	// The exact get comes first, as it stops at the newest level that holds the
	// key, while the iterator positions all the levels, and reads their tables
	// of the keys below it.
	value, closer, err = p.db.Get(key)
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return "", nil, nil, err
	}

	if err == nil {
		// We found record with key ==
		return p.keyEncoder.Decode(key), value, closer, nil
	}

	// There is no <= seek in Pebble: the floor is the last key below the
	// immediate successor of the key. Unlike the empty key, that bound is never
	// empty, which Pebble would take as no bound. It keeps the internal keys in,
	// as the floor is the key itself even when it is an internal key.
	upperBound := pebble.DefaultComparer.ImmediateSuccessor(nil, key)
	it, err := p.db.NewIter(&pebble.IterOptions{UpperBound: upperBound})
	if err = p.failpoints.Fail("getFloor.newIter", err); err != nil {
		return "", nil, nil, closeFailedIter(it, err)
	}

	if !it.Last() {
		return "", nil, nil, closeNotFound(it, pebble.ErrNotFound)
	}
	if !itOpts.IncludeInternalKeys && !bytes.Equal(it.Key(), key) && p.keyEncoder.IsInternalKey(it.Key()) {
		// Jump below the internal region in a single seek. internalRegionSkipper
		// doesn't: with the hierarchical encoder it counts on bounds that prune
		// the region, and these keep it.
		start, _ := p.keyEncoder.InternalKeyRange()
		if !it.SeekLT(start) {
			return "", nil, nil, closeNotFound(it, pebble.ErrNotFound)
		}
	}

	returnedKey = p.keyEncoder.Decode(it.Key())
	value, err = it.ValueAndErr()
	return returnedKey, value, it, err
}

func (p *Pebble) getCeiling(key []byte, itOpts IteratorOpts) (returnedKey string, value []byte, closer io.Closer, err error) {
	it, err := p.db.NewIter(newIterOptions(p.keyEncoder, itOpts, key, nil))
	if err = p.failpoints.Fail("getCeiling.newIter", err); err != nil {
		return "", nil, nil, closeFailedIter(it, err)
	}
	skipper := newInternalRegionSkipper(p.keyEncoder, itOpts)

	if !it.First() || !skipper.forward(it) {
		return "", nil, nil, closeNotFound(it, pebble.ErrNotFound)
	}

	returnedKey = p.keyEncoder.Decode(it.Key())
	value, err = it.ValueAndErr()
	return returnedKey, value, it, err
}

func (p *Pebble) getLower(key []byte, itOpts IteratorOpts) (returnedKey string, value []byte, closer io.Closer, err error) {
	if len(key) == 0 {
		// Nothing sorts below the empty key. It can't be the upper bound either:
		// Pebble takes a nil bound as no bound, and the natural encoder returns
		// nil for a "" with no data pointer. Pebble also copies an empty bound
		// to nil when the buffer it copies the bounds into is not allocated yet.
		return "", nil, nil, pebble.ErrNotFound
	}

	it, err := p.db.NewIter(newIterOptions(p.keyEncoder, itOpts, nil, key))
	if err = p.failpoints.Fail("getLower.newIter", err); err != nil {
		return "", nil, nil, closeFailedIter(it, err)
	}
	skipper := newInternalRegionSkipper(p.keyEncoder, itOpts)

	// Backwards, the internal region is just as costly to step through: a floor
	// probe above it would walk the whole backlog in reverse.
	if !it.Last() || !skipper.backward(it) {
		return "", nil, nil, closeNotFound(it, pebble.ErrNotFound)
	}

	returnedKey = p.keyEncoder.Decode(it.Key())
	value, err = it.ValueAndErr()
	return returnedKey, value, it, err
}

func (p *Pebble) getHigher(key []byte, itOpts IteratorOpts) (returnedKey string, value []byte, closer io.Closer, err error) {
	it, err := p.db.NewIter(newIterOptions(p.keyEncoder, itOpts, key, nil))
	if err = p.failpoints.Fail("getHigher.newIter", err); err != nil {
		return "", nil, nil, closeFailedIter(it, err)
	}
	skipper := newInternalRegionSkipper(p.keyEncoder, itOpts)

	if !it.First() || !skipper.forward(it) {
		return "", nil, nil, closeNotFound(it, pebble.ErrNotFound)
	}

	// The lower bound is inclusive, so the iterator may be positioned exactly on
	// the key. We are looking for a strict `x > y`, so step over it.
	if bytes.Equal(it.Key(), key) {
		if !it.Next() || !skipper.forward(it) {
			return "", nil, nil, closeNotFound(it, pebble.ErrNotFound)
		}
	}

	returnedKey = p.keyEncoder.Decode(it.Key())
	value, err = it.ValueAndErr()
	return returnedKey, value, it, err
}

// closeNotFound closes an iterator that found no entry. The iterator is also
// invalid when a read failed: that error is returned then, rather than
// notFound, which would pass the failed read off as a missing key.
func closeNotFound(it *pebble.Iterator, notFound error) error {
	if err := it.Close(); err != nil {
		return err
	}
	return notFound
}

// closeFailedIter closes the iterator that a failed call returned anyway, if
// any.
func closeFailedIter(it *pebble.Iterator, err error) error {
	if it == nil {
		return err
	}
	return multierr.Append(err, it.Close())
}

func (p *Pebble) Get(key string, comparisonType ComparisonType, itOpts IteratorOpts) (returnedKey string, value []byte, closer io.Closer, err error) {
	timer := p.readLatency.Timer()
	defer timer.Done()
	p.readCount.Inc()

	k := p.keyEncoder.Encode(key)
	switch comparisonType {
	case ComparisonEqual:
		value, closer, err = p.db.Get(k)
		if err == nil {
			returnedKey = key
		}
	case ComparisonFloor:
		returnedKey, value, closer, err = p.getFloor(k, itOpts)
	case ComparisonCeiling:
		returnedKey, value, closer, err = p.getCeiling(k, itOpts)
	case ComparisonLower:
		returnedKey, value, closer, err = p.getLower(k, itOpts)
	case ComparisonHigher:
		returnedKey, value, closer, err = p.getHigher(k, itOpts)
	default:
		panic(fmt.Sprintf("Unknown comparison type: %v", comparisonType))
	}

	switch {
	case errors.Is(err, pebble.ErrNotFound):
		err = errs.ErrDBKeyNotFound
	case err != nil:
		p.readErrors.Inc()
	default:
		p.readBytes.Add(len(value))
	}
	return returnedKey, value, closer, err
}

func (p *Pebble) KeyRangeScan(lowerBound, upperBound string, opts IteratorOpts) (KeyIterator, error) {
	return p.RangeScan(lowerBound, upperBound, opts)
}

func (p *Pebble) KeyPrefixIterator(prefix, end string) (PrefixIterator, error) {
	ranges := p.keyEncoder.PrefixRanges(prefix)
	lower, upper := ranges.Bounds()
	if end != "" {
		// Pebble needs the bounds in order: an end before the keys with the
		// prefix leaves none
		encodedEnd := p.keyEncoder.Encode(end)
		if bytes.Compare(encodedEnd, lower) < 0 {
			upper = lower
		} else if upper == nil || bytes.Compare(encodedEnd, upper) < 0 {
			upper = encodedEnd
		}
	}
	pbit, err := p.db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err = p.failpoints.Fail("keyPrefixIterator.newIter", err); err != nil {
		return nil, closeFailedIter(pbit, err)
	}

	return &PebblePrefixIterator{p: p, pi: pbit, ranges: ranges}, nil
}

func (p *Pebble) KeyRangeScanReverse(lowerBound, upperBound string, itOpts IteratorOpts) (ReverseKeyIterator, error) {
	var lb, ub []byte
	if lowerBound != "" {
		lb = p.keyEncoder.Encode(lowerBound)
	}
	if upperBound != "" {
		ub = p.keyEncoder.Encode(upperBound)
	}
	pbit, err := p.db.NewIter(newIterOptions(p.keyEncoder, itOpts, lb, ub))
	if err = p.failpoints.Fail("keyRangeScanReverse.newIter", err); err != nil {
		return nil, closeFailedIter(pbit, err)
	}
	skipper := newInternalRegionSkipper(p.keyEncoder, itOpts)
	if pbit.Last() {
		skipper.backward(pbit)
	}
	return &PebbleReverseIterator{p, pbit, skipper}, nil
}

func (p *Pebble) RangeScan(lowerBound, upperBound string, itOpts IteratorOpts) (KeyValueIterator, error) {
	var lb, ub []byte
	if lowerBound != "" {
		lb = p.keyEncoder.Encode(lowerBound)
	}
	switch {
	case itOpts.IncludeUpperBound:
		// The smallest key above the upper bound. Appending to the key, rather
		// than to the encoded key, wouldn't do: with the hierarchical sorting,
		// a key ending in "//" would move to the next level.
		ub = append(bytes.Clone(p.keyEncoder.Encode(upperBound)), 0)
	case upperBound != "":
		ub = p.keyEncoder.Encode(upperBound)
	default:
		// No upper bound
	}

	pbit, err := p.db.NewIter(newIterOptions(p.keyEncoder, itOpts, lb, ub))
	if err = p.failpoints.Fail("rangeScan.newIter", err); err != nil {
		return nil, closeFailedIter(pbit, err)
	}

	skipper := newInternalRegionSkipper(p.keyEncoder, itOpts)
	if pbit.First() {
		skipper.forward(pbit)
	}
	return &PebbleIterator{p, pbit, skipper}, nil
}

func (p *Pebble) Seek(key string, comparisonType ComparisonType) (KeyValueIterator, error) {
	p.readCount.Inc()
	k := p.keyEncoder.Encode(key)
	var lower, upper []byte
	switch comparisonType {
	case ComparisonCeiling, ComparisonHigher:
		lower = k
	case ComparisonFloor:
		// The smallest key above k
		upper = append(bytes.Clone(k), 0)
	case ComparisonLower:
		if len(k) == 0 {
			// Nothing sorts below the empty key, and it can't be the upper
			// bound either (see getLower)
			return nil, errs.ErrDBKeyNotFound
		}
		upper = k
	default:
		return nil, errors.Errorf("unsupported comparison type: %v", comparisonType)
	}

	pbit, err := p.db.NewIter(newIterOptions(p.keyEncoder, NoInternalKeys, lower, upper))
	if err = p.failpoints.Fail("seek.newIter", err); err != nil {
		return nil, closeFailedIter(pbit, err)
	}
	it := &PebbleIterator{p, pbit, newInternalRegionSkipper(p.keyEncoder, NoInternalKeys)}
	switch comparisonType {
	case ComparisonCeiling:
		_ = pbit.First() && it.skipper.forward(pbit)
	case ComparisonHigher:
		// The lower bound is inclusive: step over the key itself
		if pbit.First() && it.skipper.forward(pbit) && bytes.Equal(pbit.Key(), k) {
			it.Next()
		}
	default:
		_ = pbit.Last() && it.skipper.backward(pbit)
	}
	return it, nil
}

func (p *Pebble) Scan(start []byte, visit func(key string, value []byte) (bool, error)) ([]byte, error) {
	pbit, err := p.db.NewIter(newIterOptions(p.keyEncoder, NoInternalKeys, start, nil))
	if err = p.failpoints.Fail("scan.newIter", err); err != nil {
		return nil, closeFailedIter(pbit, err)
	}
	skipper := newInternalRegionSkipper(p.keyEncoder, NoInternalKeys)
	for valid := pbit.First() && skipper.forward(pbit); valid; valid = pbit.Next() && skipper.forward(pbit) {
		value, err := pbit.ValueAndErr()
		if err != nil {
			return nil, multierr.Append(err, pbit.Close())
		}
		more, err := visit(p.keyEncoder.Decode(pbit.Key()), value)
		if err != nil {
			return nil, multierr.Append(err, pbit.Close())
		}
		if more {
			continue
		}
		// The smallest key above the last one visited, if that wasn't the last
		next := append(bytes.Clone(pbit.Key()), 0)
		if !pbit.Next() || !skipper.forward(pbit) {
			next = nil
		}
		// The iteration also stops when a read fails
		if err := multierr.Append(pbit.Error(), pbit.Close()); err != nil {
			return nil, err
		}
		return next, nil
	}

	if err := multierr.Append(pbit.Error(), pbit.Close()); err != nil {
		return nil, err
	}
	return nil, nil
}

func (p *Pebble) CompareKeys(a, b string) int {
	return bytes.Compare(p.keyEncoder.Encode(a), p.keyEncoder.Encode(b))
}

func (p *Pebble) KeySorting() proto.KeySortingType {
	if p.keyEncoder == compare.EncoderNatural {
		return proto.KeySortingType_NATURAL
	}
	return proto.KeySortingType_HIERARCHICAL
}

func (p *Pebble) Snapshot() (Snapshot, error) {
	return newPebbleSnapshot(p)
}

// Batch wrapper methods

type PebbleBatch struct {
	p *Pebble
	b *pebble.Batch
	// getIter serves the point reads of the batch after the first one. A Get
	// of the batch builds a whole iterator stack for every key, while seeking
	// an existing iterator costs a fraction of it. Building the iterator
	// costs more than a Get, though: the first read, which might be the only
	// one, is a Get.
	getIter *pebble.Iterator
	gotOne  bool
}

// getIterOptions must stay the same for every refresh of getIter, which then
// only extends its view of the batch.
var getIterOptions = pebble.IterOptions{}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }

func (b *PebbleBatch) Count() int {
	return int(b.b.Count())
}

func (b *PebbleBatch) Size() int {
	return b.b.Len()
}

func (b *PebbleBatch) DeleteRange(lowerBound, upperBound string) error {
	return b.b.DeleteRange(
		b.p.keyEncoder.Encode(lowerBound),
		b.p.keyEncoder.Encode(upperBound),
		b.p.writeOptions)
}

func (b *PebbleBatch) KeyRangeScan(lowerBound, upperBound string) (KeyIterator, error) {
	return b.RangeScan(lowerBound, upperBound)
}

// scanBounds returns the iterator bounds of RangeScan, which RangeOverlaps
// must read the same way.
func (b *PebbleBatch) scanBounds(lowerBound, upperBound string) (lb, ub []byte) {
	lb = b.p.keyEncoder.Encode(lowerBound)
	ub = b.p.keyEncoder.Encode(upperBound)
	if len(ub) == 0 {
		// Only the natural encoder encodes a key to an empty slice, for "". It
		// returns nil for the "" of a decoded request, which leaves the range
		// open: keep it open for any "", whatever its data pointer.
		ub = nil
	} else if bytes.Compare(lb, ub) > 0 {
		// An inverted range is empty. Bound it as such: the seek below would
		// clamp to the upper bound, under the lower one, which Pebble asserts
		// against in its invariants builds.
		ub = lb
	}
	return lb, ub
}

func (b *PebbleBatch) RangeScan(lowerBound, upperBound string) (KeyValueIterator, error) {
	lb, ub := b.scanBounds(lowerBound, upperBound)
	pbit, err := b.b.NewIter(&pebble.IterOptions{
		LowerBound: lb,
		UpperBound: ub,
	})
	if err = b.p.failpoints.Fail("batchRangeScan.newIter", err); err != nil {
		return nil, closeFailedIter(pbit, err)
	}
	pbit.SeekGE(lb)
	return &PebbleIterator{b.p, pbit, internalRegionSkipper{}}, nil
}

func (b *PebbleBatch) RangeOverlaps(lowerBound, upperBound string) (internalKeys, regularKeys bool) {
	// As for the iterator, a nil upper bound is unbounded
	lb, ub := b.scanBounds(lowerBound, upperBound)
	if ub != nil && bytes.Compare(lb, ub) >= 0 {
		// The range is empty
		return false, false
	}
	// Every internal key sorts at or after their prefix, with either encoder,
	// while the region of the hierarchical one starts lower: a range that ends
	// at the prefix covers no internal key. The regular keys sort before the
	// internal ones and, with the natural encoder, after them too.
	start := b.p.keyEncoder.Encode(constant.InternalKeyPrefix)
	_, end := b.p.keyEncoder.InternalKeyRange()
	internalKeys = (ub == nil || bytes.Compare(start, ub) < 0) && (end == nil || bytes.Compare(lb, end) < 0)
	regularKeys = bytes.Compare(lb, start) < 0 || (end != nil && (ub == nil || bytes.Compare(end, ub) < 0))
	return internalKeys, regularKeys
}

func (b *PebbleBatch) Close() error {
	return multierr.Append(b.closeGetIter(), b.b.Close())
}

func (b *PebbleBatch) closeGetIter() error {
	if b.getIter == nil {
		return nil
	}
	err := b.getIter.Close()
	b.getIter = nil
	return err
}

func (b *PebbleBatch) Put(key string, value []byte) error {
	err := b.p.failpoints.Fail("batchPut.set", b.b.Set(b.p.keyEncoder.Encode(key), value, b.p.writeOptions))
	if err != nil {
		b.p.writeErrors.Inc()
	}
	return err
}

func (b *PebbleBatch) PutMarshalable(key string, m ProtoMarshalable) error {
	encodedKey := b.p.keyEncoder.Encode(key)
	op := b.b.SetDeferred(len(encodedKey), m.SizeVT())
	copy(op.Key, encodedKey)
	n, err := m.MarshalToSizedBufferVT(op.Value)
	if err != nil {
		b.p.writeErrors.Inc()
		return err
	}
	if n != len(op.Value) {
		// The record length is fixed once reserved: a partial fill would
		// leave garbage bytes in the committed value
		b.p.writeErrors.Inc()
		return errors.Errorf("kv: marshaled size %d does not match the reserved record size %d", n, len(op.Value))
	}
	if err := b.p.failpoints.Fail("batchPutMarshalable.finish", op.Finish()); err != nil {
		b.p.writeErrors.Inc()
		return err
	}
	return nil
}

func (b *PebbleBatch) Delete(key string) error {
	err := b.p.failpoints.Fail("batchDelete.delete", b.b.Delete(b.p.keyEncoder.Encode(key), b.p.writeOptions))
	if err != nil {
		b.p.writeErrors.Inc()
	}
	return err
}

func (b *PebbleBatch) Get(key string) ([]byte, io.Closer, error) {
	encodedKey := b.p.keyEncoder.Encode(key)
	if !b.gotOne {
		b.gotOne = true
		value, closer, err := b.b.Get(encodedKey)
		if errors.Is(err, pebble.ErrNotFound) {
			err = errs.ErrDBKeyNotFound
		} else if err != nil {
			b.p.readErrors.Inc()
		}
		return value, closer, err
	}
	if b.getIter == nil {
		it, err := b.b.NewIter(&getIterOptions)
		if err = b.p.failpoints.Fail("batchGet.newIter", err); err != nil {
			b.p.readErrors.Inc()
			return nil, nil, closeFailedIter(it, err)
		}
		b.getIter = it
	} else {
		// The iterator sees the batch as it was when created or last
		// refreshed: refresh it, to see the mutations since then too
		b.getIter.SetOptions(&getIterOptions)
	}

	// The comparers split no suffix off: the prefix is the whole key
	if !b.getIter.SeekPrefixGE(encodedKey) || !bytes.Equal(b.getIter.Key(), encodedKey) {
		if err := b.getIter.Error(); err != nil {
			b.p.readErrors.Inc()
			return nil, nil, err
		}
		return nil, nil, errs.ErrDBKeyNotFound
	}
	value, err := b.getIter.ValueAndErr()
	if err != nil {
		b.p.readErrors.Inc()
		return nil, nil, err
	}
	return value, nopCloser{}, nil
}

func (b *PebbleBatch) FindLower(key string) (lowerKey string, err error) {
	it, err := b.b.NewIter(&pebble.IterOptions{
		UpperBound: b.p.keyEncoder.Encode(key),
	})
	if err = b.p.failpoints.Fail("batchFindLower.newIter", err); err != nil {
		return "", closeFailedIter(it, err)
	}

	if !it.Last() {
		return "", closeNotFound(it, errs.ErrDBKeyNotFound)
	}

	lowerKey = b.p.keyEncoder.Decode(it.Key())
	return lowerKey, it.Close()
}

func (b *PebbleBatch) Checksum(init crc.Checksum) crc.Checksum {
	return init.Update(b.b.Repr())
}

func (b *PebbleBatch) Commit() error {
	if err := b.closeGetIter(); err != nil {
		return err
	}
	b.p.writeCount.Add(b.Count())
	b.p.writeBytes.Add(b.Size())
	b.p.batchCountHisto.Record(b.Count())
	b.p.batchSizeHisto.Record(b.Size())

	timer := b.p.batchCommitLatency.Timer()
	defer timer.Done()

	err := b.b.Commit(b.p.writeOptions)
	if err != nil {
		b.p.writeErrors.Inc()
	}
	return err
}

// Iterator wrapper methods

type PebbleIterator struct {
	p       *Pebble
	pi      *pebble.Iterator
	skipper internalRegionSkipper
}

func (p *PebbleIterator) Close() error {
	return p.pi.Close()
}

func (p *PebbleIterator) Valid() bool {
	return p.pi.Valid()
}

func (p *PebbleIterator) Key() string {
	return p.p.keyEncoder.Decode(p.pi.Key())
}

func (p *PebbleIterator) Next() bool {
	return p.pi.Next() && p.skipper.forward(p.pi)
}

func (p *PebbleIterator) Prev() bool {
	return p.pi.Prev() && p.skipper.backward(p.pi)
}

func (p *PebbleIterator) SeekGE(key string) bool {
	return p.pi.SeekGE(p.p.keyEncoder.Encode(key)) && p.skipper.forward(p.pi)
}

func (p *PebbleIterator) SeekLT(key string) bool {
	return p.pi.SeekLT(p.p.keyEncoder.Encode(key)) && p.skipper.backward(p.pi)
}

func (p *PebbleIterator) Error() error {
	return p.pi.Error()
}

func (p *PebbleIterator) Value() ([]byte, error) {
	res, err := p.pi.ValueAndErr()
	if err != nil {
		p.p.readErrors.Inc()
	}
	return res, err
}

// Iterator wrapper methods

type PebbleReverseIterator struct {
	p       *Pebble
	pi      *pebble.Iterator
	skipper internalRegionSkipper
}

func (p *PebbleReverseIterator) Close() error {
	return p.pi.Close()
}

func (p *PebbleReverseIterator) Valid() bool {
	return p.pi.Valid()
}

func (p *PebbleReverseIterator) Key() string {
	return p.p.keyEncoder.Decode(p.pi.Key())
}

func (p *PebbleReverseIterator) Prev() bool {
	return p.pi.Prev() && p.skipper.backward(p.pi)
}

func (p *PebbleReverseIterator) Value() ([]byte, error) {
	res, err := p.pi.ValueAndErr()
	if err != nil {
		p.p.readErrors.Inc()
	}
	return res, err
}

// PebblePrefixIterator iterates the keys that start with a prefix. When the
// encoder does not keep them in a single range, it seeks from one range to the
// next over the keys in between.
type PebblePrefixIterator struct {
	p      *Pebble
	pi     *pebble.Iterator
	ranges compare.PrefixRanges
	valid  bool
	// lookupIter serves the lookups, from the first one on: a clone of pi,
	// which reads at the same sequence number. A Get builds a whole iterator
	// stack for every key, while seeking an existing iterator costs a fraction
	// of it.
	lookupIter *pebble.Iterator
	// lookupKey holds the encoded key of a lookup, and is reused by the next
	// one: Pebble keeps no reference to the key of a seek once it returns.
	lookupKey []byte
}

// lookupIterOptions has no bounds: the clone would keep the ones of pi, and a
// seek to a key outside of them fails.
var lookupIterOptions = pebble.IterOptions{}

func (p *PebblePrefixIterator) Close() error {
	var err error
	if p.lookupIter != nil {
		err = p.lookupIter.Close()
	}
	return multierr.Append(err, p.pi.Close())
}

func (p *PebblePrefixIterator) Valid() bool {
	return p.valid
}

func (p *PebblePrefixIterator) Key() string {
	return p.p.keyEncoder.Decode(p.pi.Key())
}

func (p *PebblePrefixIterator) Next() bool {
	p.pi.Next()
	return p.forward()
}

func (p *PebblePrefixIterator) Prev() bool {
	p.pi.Prev()
	return p.backward()
}

func (p *PebblePrefixIterator) SeekGE(key string) bool {
	p.pi.SeekGE(p.p.keyEncoder.Encode(key))
	return p.forward()
}

func (p *PebblePrefixIterator) SeekLT(key string) bool {
	p.pi.SeekLT(p.p.keyEncoder.Encode(key))
	return p.backward()
}

func (p *PebblePrefixIterator) Error() error {
	return p.pi.Error()
}

func (p *PebblePrefixIterator) Lookup(key string) ([]byte, error) {
	if p.lookupIter == nil {
		it, err := p.pi.Clone(pebble.CloneOptions{IterOptions: &lookupIterOptions})
		if err = p.p.failpoints.Fail("prefixIteratorLookup.clone", err); err != nil {
			p.p.readErrors.Inc()
			return nil, closeFailedIter(it, err)
		}
		p.lookupIter = it
	}

	// The comparer splits no suffix off: the prefix is the whole key, and the
	// seek skips the tables whose bloom filter doesn't have it
	p.lookupKey = p.p.keyEncoder.AppendEncode(p.lookupKey[:0], key)
	if !p.lookupIter.SeekPrefixGE(p.lookupKey) || !bytes.Equal(p.lookupIter.Key(), p.lookupKey) {
		if err := p.lookupIter.Error(); err != nil {
			p.p.readErrors.Inc()
			return nil, err
		}
		return nil, errs.ErrDBKeyNotFound
	}
	value, err := p.lookupIter.ValueAndErr()
	if err != nil {
		p.p.readErrors.Inc()
	}
	return value, err
}

// forward moves the iterator from a key between two ranges to the start of
// the next one.
func (p *PebblePrefixIterator) forward() bool {
	p.valid = p.pi.Valid()
	for p.valid && !p.ranges.Contains(p.pi.Key()) {
		start := p.ranges.NextStart(p.pi.Key())
		p.valid = start != nil && p.pi.SeekGE(start)
	}
	return p.valid
}

// backward moves the iterator from a key between two ranges to the end of the
// previous one.
func (p *PebblePrefixIterator) backward() bool {
	p.valid = p.pi.Valid()
	for p.valid && !p.ranges.Contains(p.pi.Key()) {
		end := p.ranges.PrevEnd(p.pi.Key())
		p.valid = end != nil && p.pi.SeekLT(end)
	}
	return p.valid
}

// pebbleSnapshotLoader writes the files of a snapshot in stagedPath, and
// Complete puts them in place of the database. Wherever that stops, the next
// open of the shard finds the old database or the new one, whole: it restores
// or removes the backup, as after a conversion (see pebbleDbConversion).
//
// It writes through fs, which is FactoryOptions.FS. The tests also install a
// snapshot on vfs.NewCrashableMem, which simulates a machine crash by keeping
// only what was synced.
type pebbleSnapshotLoader struct {
	pf         *PebbleFactory
	namespace  string
	shard      int64
	fs         vfs.FS
	dbPath     string
	stagedPath string
	complete   bool
	file       vfs.File
}

func newPebbleSnapshotLoader(pf *PebbleFactory, fs vfs.FS, namespace string, shard int64) (SnapshotLoader, error) {
	if err := validation.ValidateNamespace(namespace); err != nil {
		return nil, err
	}

	sl := &pebbleSnapshotLoader{
		pf:         pf,
		namespace:  namespace,
		shard:      shard,
		fs:         fs,
		dbPath:     pf.getKVPath(namespace, shard),
		stagedPath: filepath.Join(pf.getSnapshotsPath(shard), "install"),
	}

	// The generation counts the replacement from here on, whether or not the
	// install completes
	pf.databaseReplaced(namespace, shard)
	if err := fs.RemoveAll(sl.stagedPath); err != nil {
		return nil, errors.Wrap(err, "failed to remove the files of a previous snapshot")
	}

	if err := fs.MkdirAll(sl.stagedPath, 0755); err != nil {
		return nil, errors.Wrap(err, "failed to create snapshot dir")
	}

	// The directory of the namespace can be new, and must survive a machine
	// crash too
	if err := fs.MkdirAll(filepath.Dir(sl.dbPath), 0755); err != nil {
		return nil, errors.Wrap(err, "failed to create namespace dir")
	}
	if err := syncDir(fs, pf.dataDir); err != nil {
		return nil, errors.Wrap(err, "failed to sync data dir")
	}

	return sl, nil
}

func (sl *pebbleSnapshotLoader) Close() error {
	if sl.complete {
		return nil
	}

	// If we failed to successfully load, remove all intermediate files
	return sl.fs.RemoveAll(sl.stagedPath)
}

func (sl *pebbleSnapshotLoader) AddChunk(fileName string, chunkIndex int32, chunkCount int32, content []byte) error {
	var err error
	if chunkIndex == 0 {
		if sl.file != nil {
			return errors.Errorf("Inconsistent snapshot: previous file not finished")
		}
		// fileName arrives from the snapshot sender over the network. The sender
		// only ever emits the base names of the regular files sitting directly in
		// the checkpoint dir, so require exactly that: no traversal, no absolute
		// path, no nested path, and not the loader dir itself.
		if fileName != filepath.Base(fileName) || fileName == "." || !filepath.IsLocal(fileName) {
			return errors.Errorf("invalid snapshot chunk file name: %q", fileName)
		}
		sl.file, err = sl.fs.Create(filepath.Join(sl.stagedPath, fileName), vfs.WriteCategoryUnspecified)
		if err != nil {
			return err
		}
		// Closing the file syncs it. Once the follower acks the snapshot, the
		// leader only sends the entries that follow it: the snapshot must
		// survive a machine crash
		sl.file = vfs.NewSyncingFile(sl.file, vfs.SyncingFileOptions{})
	}
	for len(content) > 0 {
		w, err := sl.file.Write(content)
		if err != nil {
			return err
		}
		content = content[w:]
	}
	if chunkIndex == chunkCount-1 {
		err = sl.file.Close()
		sl.file = nil
		if err != nil {
			return err
		}
	}

	return nil
}

func (sl *pebbleSnapshotLoader) Complete() error {
	if sl.file != nil {
		return errors.Errorf("Inconsistent snapshot: last file not finished")
	}
	// The files are synced already. Sync their directory entries too
	if err := syncDir(sl.fs, sl.stagedPath); err != nil {
		return err
	}

	// Without a database in its place, a backup is the database of the shard,
	// and stays until the snapshot is there
	if _, err := sl.fs.Stat(sl.dbPath); err == nil {
		if err = removeBackup(sl.fs, sl.dbPath); err != nil {
			return err
		}
		if err = sl.fs.Rename(sl.dbPath, makeDbBackupPath(sl.dbPath)); err != nil {
			return err
		}
		if err = syncDir(sl.fs, filepath.Dir(sl.dbPath)); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	if err := sl.fs.Rename(sl.stagedPath, sl.dbPath); err != nil {
		return err
	}
	if err := syncDir(sl.fs, filepath.Dir(sl.stagedPath)); err != nil {
		return err
	}
	if err := removeBackup(sl.fs, sl.dbPath); err != nil {
		return err
	}
	sl.complete = true
	return nil
}

func syncDir(fs vfs.FS, path string) error {
	dir, err := fs.OpenDir(path)
	if err != nil {
		return err
	}
	return multierr.Combine(dir.Sync(), dir.Close())
}

// newIterOptions builds the Pebble iterator options for a scan that may have to
// exclude the internal-key region.
//
// It deliberately does not use pebble's SkipPoint. SkipPoint is a *filter*: the
// iterator still steps through — and loads the blocks of — every internal key it
// passes, so a ceiling/higher lookup past the last user key, or a scan with no
// upper bound, walks the entire live notification backlog before returning. It
// also hides those keys from us, so we could not detect the region to seek past
// it. Instead: when the internal region runs to the end of the keyspace it is
// pruned outright with an upper bound, and otherwise internalRegionSkipper
// jumps over it with a single seek.
func newIterOptions(enc compare.Encoder, itOpts IteratorOpts, lowerBound, upperBound []byte) *pebble.IterOptions {
	if len(lowerBound) == 0 {
		// Nothing sorts below the empty key, so as a lower bound it is no bound.
		// Pass it as nil: Pebble's seek to an empty key panics in its invariants
		// builds, which the race detector enables.
		lowerBound = nil
	}
	opts := &pebble.IterOptions{LowerBound: lowerBound, UpperBound: upperBound}
	if itOpts.IncludeInternalKeys {
		return opts
	}
	if start, end := enc.InternalKeyRange(); end == nil {
		// No user key can sort after the internal keys: bound them away.
		if opts.UpperBound == nil || bytes.Compare(start, opts.UpperBound) < 0 {
			opts.UpperBound = start
		}
	}
	return opts
}

// internalRegionSkipper keeps an iterator out of the contiguous internal-key
// region, jumping over it in a single seek rather than stepping through it.
//
// It is a no-op when internal keys are wanted, and when newIterOptions already
// pruned the region with an upper bound (hierarchical). It carries its weight
// for the natural encoder, where a user key is stored raw and can sort *after*
// the internal keys, so the region cannot be bounded away.
type internalRegionSkipper struct {
	enc        compare.Encoder
	start, end []byte
}

func newInternalRegionSkipper(enc compare.Encoder, itOpts IteratorOpts) internalRegionSkipper {
	if itOpts.IncludeInternalKeys {
		return internalRegionSkipper{}
	}
	start, end := enc.InternalKeyRange()
	if end == nil {
		// Already pruned by the upper bound in newIterOptions.
		return internalRegionSkipper{}
	}
	return internalRegionSkipper{enc: enc, start: start, end: end}
}

// forward moves the iterator past the internal region when it is positioned
// inside it, and reports whether it is still valid. A single seek suffices: the
// region is contiguous, so nothing at or after end is an internal key.
func (s internalRegionSkipper) forward(it *pebble.Iterator) bool {
	if s.end == nil || !it.Valid() || !s.enc.IsInternalKey(it.Key()) {
		return it.Valid()
	}
	return it.SeekGE(s.end)
}

// backward moves the iterator before the internal region when it is positioned
// inside it, and reports whether it is still valid.
func (s internalRegionSkipper) backward(it *pebble.Iterator) bool {
	if s.end == nil || !it.Valid() || !s.enc.IsInternalKey(it.Key()) {
		return it.Valid()
	}
	return it.SeekLT(s.start)
}
