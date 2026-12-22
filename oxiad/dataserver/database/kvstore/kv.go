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
	"io"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/oxia-db/oxia/common/failpoint"
	"github.com/oxia-db/oxia/oxiad/common/crc"

	"github.com/oxia-db/oxia/common/proto"
)

var (
	MaxSnapshotChunkSize int64 = 1024 * 1024 // bytes

)

// ProtoMarshalable is the subset of the vtproto message API that allows
// marshaling directly into a caller-provided buffer.
type ProtoMarshalable interface {
	SizeVT() int
	MarshalToSizedBufferVT(dAtA []byte) (int, error)
}

type WriteBatch interface {
	io.Closer

	Put(key string, value []byte) error
	// PutMarshalable marshals m directly into the batch's arena, avoiding the
	// intermediate buffer and second copy of marshal-then-Put. If it returns
	// an error the batch contents are undefined: discard the batch without
	// committing.
	PutMarshalable(key string, m ProtoMarshalable) error
	Delete(key string) error
	// Get returns the value of key with the mutations of the batch applied.
	// The value is only valid until the closer is closed, and until the next
	// Get of the batch, which holds a db iterator from its second Get until
	// it is committed or closed.
	Get(key string) ([]byte, io.Closer, error)
	FindLower(key string) (lowerKey string, err error)

	DeleteRange(lowerBound, upperBound string) error
	KeyRangeScan(lowerBound, upperBound string) (KeyIterator, error)
	RangeScan(lowerBound, upperBound string) (KeyValueIterator, error)

	// RangeOverlaps reports whether the range [lowerBound, upperBound), with
	// the bounds read as RangeScan reads them, overlaps the region of the
	// internal keys, and the regular keys outside of it. The answer depends
	// only on the bounds, not on the keys stored.
	RangeOverlaps(lowerBound, upperBound string) (internalKeys, regularKeys bool)

	// Count is the number of transactions that are currently in the batch
	Count() int

	// Size of all the transactions that are currently in the batch
	Size() int

	Commit() error

	Checksum(init crc.Checksum) crc.Checksum
}

type KeyIterator interface {
	io.Closer

	Valid() bool
	Key() string
	Prev() bool
	Next() bool

	SeekGE(key string) bool
	SeekLT(key string) bool

	// Error returns the error of a failed read. The iterator becomes invalid
	// both at the end of the range and when a read fails, so a scan must check
	// Error before taking what it read as the complete range.
	Error() error
}

type ReverseKeyIterator interface {
	io.Closer

	Valid() bool
	Key() string
	Prev() bool
}

// KeyValueIterator is a KeyIterator that also reads the value of the record it
// is on. KV.RangeScan returns one over the records of a range.
//
// The iterator is positioned on one record at a time: Valid reports whether it
// is on one, and Key and Value read that record. Next, Prev, SeekGE and SeekLT
// move it to another record, and Close releases it.
type KeyValueIterator interface {
	KeyIterator

	// Value returns the value of the record the iterator is on. Call it only
	// while Valid reports true.
	//
	// The returned bytes belong to the iterator, not to the caller:
	//   - They are only valid until the iterator moves, with Next, Prev, SeekGE
	//     or SeekLT, or is closed. The store reuses their memory afterwards, so
	//     a slice kept past that point can hold the bytes of another record.
	//   - The caller must not modify them.
	//
	// A caller that keeps the value beyond the current record, for example in
	// a response that is sent after the scan moves on, must copy it first,
	// with bytes.Clone or by decoding it into a value of its own.
	//
	// When the read fails, Value returns the error, and the bytes are not to be
	// used.
	Value() ([]byte, error)
}

// PrefixIterator is the iterator of KV.KeyPrefixIterator, which also reads the
// other keys of the store as they were when it was created.
type PrefixIterator interface {
	KeyIterator

	// Lookup returns the value of key, wherever it sorts, at the point in time
	// of the iterator, or errs.ErrDBKeyNotFound. It doesn't move the iterator. The
	// value is only valid until the next Lookup, and until the iterator is
	// closed.
	Lookup(key string) ([]byte, error)
}

type SnapshotChunk interface {
	Name() string
	Index() int32
	TotalCount() int32
	Content() []byte
}

type Snapshot interface {
	io.Closer

	BasePath() string

	Valid() bool
	Chunk() (SnapshotChunk, error)
	Next() bool
}

// SnapshotLoader installs a snapshot as the database of a shard, which keeps
// the one that it had until Complete.
type SnapshotLoader interface {
	io.Closer

	AddChunk(fileName string, chunkIndex int32, chunkCount int32, content []byte) error

	// Complete signals that the snapshot is now complete, and durably replaces
	// the database with it. If it fails, the next open finds either of them.
	Complete() error
}

type ComparisonType proto.KeyComparisonType

const (
	ComparisonEqual ComparisonType = iota
	ComparisonFloor
	ComparisonCeiling
	ComparisonLower
	ComparisonHigher
)

type KV interface {
	io.Closer

	NewWriteBatch() WriteBatch

	Get(key string, comparisonType ComparisonType, opts IteratorOpts) (storedKey string, value []byte, closer io.Closer, err error)

	KeyRangeScan(lowerBound, upperBound string, opts IteratorOpts) (KeyIterator, error)
	KeyRangeScanReverse(lowerBound, upperBound string, opts IteratorOpts) (ReverseKeyIterator, error)

	// KeyPrefixIterator returns an iterator over the keys that start with
	// prefix and sort before end, or all of them if end is empty, internal
	// keys included, to position with SeekGE or SeekLT
	KeyPrefixIterator(prefix, end string) (PrefixIterator, error)

	RangeScan(lowerBound, upperBound string, opts IteratorOpts) (KeyValueIterator, error)

	// Seek returns an iterator over the regular keys, positioned on the key
	// that Get finds with the comparison, but EQUAL, if any. The iterator moves
	// away from key: with Next for CEILING and HIGHER, and with Prev for FLOOR
	// and LOWER.
	Seek(key string, comparisonType ComparisonType) (KeyValueIterator, error)

	// Scan visits the regular keys, with their values, in order from the
	// stored key start on, or from the first key if start is nil, until visit
	// returns false. It returns the stored key to start the next scan from,
	// right after the last key visited, or nil if that was the last key. A
	// stored key keeps its position, which the key decoded from it can lose
	// (see compare.Encoder.Decode).
	Scan(start []byte, visit func(key string, value []byte) (bool, error)) (next []byte, err error)

	// CompareKeys compares two keys in the order the store sorts them, which
	// depends on the key sorting
	CompareKeys(a, b string) int

	// KeySorting returns the key sorting of the store: NATURAL or
	// HIERARCHICAL, never UNKNOWN
	KeySorting() proto.KeySortingType

	Snapshot() (Snapshot, error)

	Flush() error

	Delete() error

	DiskSpaceUsage() uint64
}
type FactoryOptions struct {
	DataDir     string
	CacheSizeMB int64
	UseWAL      bool
	SyncData    bool
	Failpoints  *failpoint.Failpoints
	// FS holds the databases and the snapshots. Nil is vfs.Default.
	FS vfs.FS
}

var DefaultFactoryOptions = &FactoryOptions{
	DataDir:     "data",
	CacheSizeMB: 100,
	UseWAL:      true,
	SyncData:    true,
	Failpoints:  nil,
	FS:          vfs.Default,
}

func (fo *FactoryOptions) EnsureDefaults() {
	if fo.DataDir == "" {
		fo.DataDir = DefaultFactoryOptions.DataDir
	}

	if fo.CacheSizeMB == 0 {
		fo.CacheSizeMB = DefaultFactoryOptions.CacheSizeMB
	}

	if fo.FS == nil {
		fo.FS = DefaultFactoryOptions.FS
	}
}

func NewFactoryOptionsForTest(t *testing.T) *FactoryOptions {
	t.Helper()
	return &FactoryOptions{
		DataDir:     t.TempDir(),
		CacheSizeMB: 1,
		UseWAL:      false,
		SyncData:    false,
	}
}

type Factory interface {
	io.Closer

	NewKV(namespace string, shardId int64, keySorting proto.KeySortingType) (KV, error)

	NewSnapshotLoader(namespace string, shardId int64) (SnapshotLoader, error)

	// DatabaseDir returns the directory that holds the database of a shard,
	// which a SnapshotLoader replaces as a whole. The files kept next to the
	// database, e.g. the backup record of the shard, go with it.
	DatabaseDir(namespace string, shardId int64) string

	// DatabaseGeneration counts the replacements of the database of a shard
	// since the factory opened: a snapshot loader created for it, or its
	// deletion. A caller that took a checkpoint compares it to tell whether
	// the database on disk is still the one it checkpointed.
	DatabaseGeneration(namespace string, shardId int64) uint64
}

type IteratorOpts struct {
	IncludeInternalKeys bool
	// IncludeUpperBound makes RangeScan and KeyRangeScan include the key of
	// their upper bound. An empty upper bound is then the empty key, rather
	// than no bound.
	IncludeUpperBound bool
}

var (
	NoInternalKeys   = IteratorOpts{IncludeInternalKeys: false}
	ShowInternalKeys = IteratorOpts{IncludeInternalKeys: true}
)
