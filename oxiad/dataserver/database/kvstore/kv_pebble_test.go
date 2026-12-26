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
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/oxia-db/oxia/oxiad/common/errs"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oxia-db/oxia/common/compare"
	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/failpoint"
	"github.com/oxia-db/oxia/common/proto"
	"github.com/oxia-db/oxia/common/validation"
	"github.com/oxia-db/oxia/oxiad/common/crc"
)

func TestOxiaSlashSpanComparerMeetsPebbleContract(t *testing.T) {
	keys := [][]byte{
		[]byte("a"), []byte("b"), []byte("a/b"), []byte("a-c"), []byte("/a/b/c"), []byte("/b"),
		[]byte("/key/01499"), []byte("0"),
	}
	assert.NoError(t, pebble.CheckComparer(OxiaSlashSpanComparer.EnsureDefaults(), [][]byte{nil}, keys))
}

func TestPebbbleSimple(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("a", []byte("0")))
	assert.NoError(t, wb.Put("b", []byte("1")))
	assert.NoError(t, wb.Put("c", []byte("2")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	key, res, closer, err := kv.Get("a", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("b", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "b", key)
	assert.Equal(t, "1", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("c", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("non-existing", ComparisonEqual, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	wb = kv.NewWriteBatch()
	assert.NoError(t, wb.Put("a", []byte("00")))
	assert.NoError(t, wb.Put("b", []byte("11")))
	assert.NoError(t, wb.Put("d", []byte("22")))
	assert.NoError(t, wb.Delete("c"))

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	key, res, closer, err = kv.Get("a", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "00", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("b", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "b", key)
	assert.Equal(t, "11", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("c", ComparisonEqual, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	key, res, closer, err = kv.Get("d", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "d", key)
	assert.Equal(t, "22", string(res))
	assert.NoError(t, closer.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbbleKeyRangeScan(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/a", []byte("a")))
	assert.NoError(t, wb.Put("/root/b", []byte("b")))
	assert.NoError(t, wb.Put("/root/c", []byte("c")))
	assert.NoError(t, wb.Put("/root/d", []byte("d")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	it, err := kv.KeyRangeScan("/root/a", "/root/c", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// Scan with empty result
	it, err = kv.KeyRangeScan("/xyz/a", "/xyz/c", NoInternalKeys)
	assert.NoError(t, err)
	assert.False(t, it.Valid())
	assert.NoError(t, it.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbbleKeyRangeScanReverse(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/a", []byte("a")))
	assert.NoError(t, wb.Put("/root/b", []byte("b")))
	assert.NoError(t, wb.Put("/root/c", []byte("c")))
	assert.NoError(t, wb.Put("/root/d", []byte("d")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	it, err := kv.KeyRangeScanReverse("/root/a", "/root/c", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	assert.False(t, it.Prev())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// Scan with empty result
	it, err = kv.KeyRangeScanReverse("/xyz/a", "/xyz/c", NoInternalKeys)
	assert.NoError(t, err)
	assert.False(t, it.Valid())
	assert.NoError(t, it.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleRangeScan(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/a", []byte("a")))
	assert.NoError(t, wb.Put("/root/b", []byte("b")))
	assert.NoError(t, wb.Put("/root/c", []byte("c")))
	assert.NoError(t, wb.Put("/root/d", []byte("d")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	it, err := kv.RangeScan("/root/a", "/root/c", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	value, err := it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "a", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "b", string(value))
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// Scan with empty result
	it, err = kv.RangeScan("/xyz/a", "/xyz/c", NoInternalKeys)
	assert.NoError(t, err)
	assert.False(t, it.Valid())
	assert.NoError(t, it.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleRangeScanWithSlashOrder(t *testing.T) {
	keys := []string{
		"/a/a/a/zzzzzz",
		"/a/b/a/a/a/a",
		"/a/b/a/c",
		"/a/b/a/a",
		"/a/b/a/a/a",
		"/a/b/a/b",
	}

	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()

	for _, k := range keys {
		assert.NoError(t, wb.Put(k, []byte(k)))
	}

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	it, err := kv.KeyRangeScan("/a/b/a/", "/a/b/a//", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/a/b/a/a", it.Key())
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/a/b/a/b", it.Key())
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/a/b/a/c", it.Key())
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())
}

// A range scan that includes its upper bound returns the key of the bound with
// the keys of the range, in either key sorting. Its end is the smallest stored
// key after the one of the bound: with the hierarchical sorting, it is not the
// one of the key followed by a zero byte for a key ending in "//", which has a
// level less than its separators. An empty upper bound is the empty key.
func TestPebbleRangeScanIncludeUpperBound(t *testing.T) {
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			defer func() { assert.NoError(t, factory.Close()) }()
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, keySorting)
			require.NoError(t, err)
			defer func() { assert.NoError(t, kv.Close()) }()
			p := kv.(*Pebble)

			keys := []string{"", "a", "a\x00", "a/", "a//", "a//\x00", "a//b", "a/b", "b", "/", "//", "/a//"}
			if keySorting == proto.KeySortingType_NATURAL {
				keys = append(keys, keyBeforeInternalRegion, keyAfterInternalRegion)
			}
			putAll(t, kv, keys...)
			putAll(t, kv, constant.InternalKeyPrefix+"a", constant.InternalKeyPrefix+"z")
			compareKeys := func(a, b string) int {
				return bytes.Compare(p.keyEncoder.Encode(a), p.keyEncoder.Encode(b))
			}

			for _, lower := range keys {
				for _, upper := range keys {
					var expected []string
					for _, key := range storedOrder(p, keys) {
						if compareKeys(lower, key) <= 0 && compareKeys(key, upper) <= 0 {
							expected = append(expected, key)
						}
					}
					it, err := kv.RangeScan(lower, upper, IteratorOpts{IncludeUpperBound: true})
					require.NoError(t, err)
					var scanned []string
					for ; it.Valid(); it.Next() {
						scanned = append(scanned, it.Key())
					}
					require.NoError(t, it.Close())
					assert.Equal(t, expected, scanned, "[%q, %q]", lower, upper)
				}
			}
		})
	}
}

func TestPebbleCompareKeys(t *testing.T) {
	keys := []string{"/", "a", "a.c", "a/", "a/y/z", "a0", "b/x", "__oxia/term", "__oxia/idx/i/a\x01a"}

	for _, sorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(sorting.String(), func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			assert.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, sorting)
			assert.NoError(t, err)

			// The keys have to compare in the order the store returns them
			putAll(t, kv, keys...)
			sorted := scanAllKeys(t, kv, ShowInternalKeys)
			assert.Equal(t, len(keys), len(sorted))
			for i, a := range sorted {
				for j, b := range sorted {
					assert.Equal(t, cmp.Compare(i, j), kv.CompareKeys(a, b), "%q %q", a, b)
				}
			}

			assert.NoError(t, kv.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

// A store opened without a key sorting keeps the one it has, and is
// hierarchical when it is new.
func TestPebbleKeySorting(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 0, proto.KeySortingType_UNKNOWN)
	require.NoError(t, err)
	assert.Equal(t, proto.KeySortingType_HIERARCHICAL, kv.KeySorting())
	require.NoError(t, kv.Close())

	for shard, sorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		for _, open := range []proto.KeySortingType{sorting, proto.KeySortingType_UNKNOWN} {
			kv, err = factory.NewKV(constant.DefaultNamespace, int64(shard)+1, open)
			require.NoError(t, err)
			assert.Equal(t, sorting, kv.KeySorting(), "opened with %v", open)
			require.NoError(t, kv.Close())
		}
	}
	assert.NoError(t, factory.Close())
}

// The hierarchical sorting keeps the keys with a prefix in one range per level,
// with other keys between the ranges: here, the entries of the neighbouring
// indexes and other internal keys. However it is positioned and moved, the
// iterator has to return the keys with the prefix that sort before its end,
// and only them, in the order of the store.
func TestPebbleKeyPrefixIterator(t *testing.T) {
	keys := []string{"a", "b/c", "/a", "/a/b", "//",
		"__oxia/term", "__oxia/session/0001", "__oxia/session/0001/k", "__oxia/notifications/0001"}
	for _, index := range []string{"a", "b", "c"} {
		secondaryKeys := []string{"", "x", "/", "x/y", "x/y/z", "x/y/z/w", "x/y/z/w/v"}
		if index == "b" {
			// Levels where only the neighbouring indexes have entries
			secondaryKeys = []string{"", "x", "/", "x/y", "x/y/z/w/v"}
		}
		for _, secondaryKey := range secondaryKeys {
			keys = append(keys, "__oxia/idx/"+index+"/"+secondaryKey+"\x01p")
		}
	}
	probes := append([]string{"", "zzz", "__oxia/idx/b/", "__oxia/idx/b/x/y/y\x01", "__oxia/idx/b/x/y/z/w/v/u\x01"}, keys...)

	for _, sorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(sorting.String(), func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			assert.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, sorting)
			assert.NoError(t, err)

			putAll(t, kv, keys...)
			all := scanAllKeys(t, kv, ShowInternalKeys)

			for _, prefix := range []string{"__oxia/idx/b/", "__oxia/idx/", "__oxia/idx/missing/", "/", "/a/"} {
				// The first probe, "", is no end
				for _, end := range probes {
					var expected []string
					for _, key := range all {
						if strings.HasPrefix(key, prefix) && (end == "" || kv.CompareKeys(key, end) < 0) {
							expected = append(expected, key)
						}
					}

					it, err := kv.KeyPrefixIterator(prefix, end)
					assert.NoError(t, err)

					var found []string
					for it.SeekGE(prefix); it.Valid(); it.Next() {
						found = append(found, it.Key())
					}
					assert.Equal(t, expected, found, "%q end %q", prefix, end)

					for _, probe := range probes {
						// The position of the first key with the prefix at or after the probe
						n := sort.Search(len(expected), func(i int) bool { return kv.CompareKeys(expected[i], probe) >= 0 })

						it.SeekGE(probe)
						assertIteratorAt(t, it, expected, n, "%q end %q SeekGE %q", prefix, end, probe)
						it.Prev()
						assertIteratorAt(t, it, expected, n-1, "%q end %q SeekGE %q, Prev", prefix, end, probe)

						it.SeekLT(probe)
						assertIteratorAt(t, it, expected, n-1, "%q end %q SeekLT %q", prefix, end, probe)
						it.Next()
						assertIteratorAt(t, it, expected, n, "%q end %q SeekLT %q, Next", prefix, end, probe)
					}

					assert.NoError(t, it.Close())
				}
			}

			assert.NoError(t, kv.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

func assertIteratorAt(t *testing.T, it KeyIterator, keys []string, i int, msgAndArgs ...any) {
	t.Helper()
	if i < 0 || i >= len(keys) {
		assert.False(t, it.Valid(), msgAndArgs...)
		return
	}
	if assert.True(t, it.Valid(), msgAndArgs...) {
		assert.Equal(t, keys[i], it.Key(), msgAndArgs...)
	}
}

// Between two ranges of the keys with a prefix, the iterator must seek over
// the other keys, however many they are, and over the levels without keys.
func TestPebbleKeyPrefixIteratorSeeksOverOtherKeys(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	// The prefix has a key at the levels 3 and 53. In between, 1000 keys sort
	// after it at level 3, and 1000 before it at level 53.
	deep := strings.Repeat("x/", 50)
	first, last := "__oxia/idx/b/k", "__oxia/idx/b/"+deep+"k"
	keys := []string{first, last}
	for i := range 1000 {
		keys = append(keys, fmt.Sprintf("__oxia/idx/c/%04d", i), fmt.Sprintf("__oxia/idx/a/%s%04d", deep, i))
	}
	putAll(t, kv, keys...)

	it, err := kv.KeyPrefixIterator("__oxia/idx/b/", "")
	assert.NoError(t, err)
	pi := it.(*PebblePrefixIterator).pi

	// One step onto the keys after the range at level 3, one seek that lands on
	// the keys before the range at level 53, and one seek over them
	assert.True(t, it.SeekGE(first))
	before := pi.Stats()
	assert.True(t, it.Next())
	assert.Equal(t, last, it.Key())
	after := pi.Stats()
	assert.Equal(t, 1, after.ForwardStepCount[pebble.InterfaceCall]-before.ForwardStepCount[pebble.InterfaceCall])
	assert.Equal(t, 2, after.ForwardSeekCount[pebble.InterfaceCall]-before.ForwardSeekCount[pebble.InterfaceCall])

	// And the same way back
	before = pi.Stats()
	assert.True(t, it.Prev())
	assert.Equal(t, first, it.Key())
	after = pi.Stats()
	assert.Equal(t, 1, after.ReverseStepCount[pebble.InterfaceCall]-before.ReverseStepCount[pebble.InterfaceCall])
	assert.Equal(t, 2, after.ReverseSeekCount[pebble.InterfaceCall]-before.ReverseSeekCount[pebble.InterfaceCall])

	assert.NoError(t, it.Close())
	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

// A lookup reads any key of the store as it was when the iterator was created,
// in the flushed tables as in the memtable: the writes since don't show.
func TestPebblePrefixIteratorLookupReadsAtIteratorView(t *testing.T) {
	for _, sorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(sorting.String(), func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, sorting)
			require.NoError(t, err)

			putAll(t, kv, "", "/a", "/a/b", "__oxia/idx/i/x\x01%2Fa", "zzz")
			require.NoError(t, kv.Flush())
			putAll(t, kv, "/c")

			it, err := kv.KeyPrefixIterator("__oxia/idx/i/", "")
			require.NoError(t, err)

			wb := kv.NewWriteBatch()
			require.NoError(t, wb.Put("/a", []byte("updated")))
			require.NoError(t, wb.Delete("/a/b"))
			require.NoError(t, wb.Delete("/c"))
			require.NoError(t, wb.Put("/new", []byte("new")))
			require.NoError(t, wb.Commit())
			require.NoError(t, wb.Close())

			for _, key := range []string{"", "/a", "/a/b", "/c", "zzz"} {
				value, err := it.Lookup(key)
				require.NoError(t, err, key)
				assert.Equal(t, "v-"+key, string(value), key)
			}
			for _, key := range []string{"/new", "/a/", "/b"} {
				_, err := it.Lookup(key)
				assert.ErrorIs(t, err, errs.ErrDBKeyNotFound, key)
			}

			// The lookups don't move the iterator
			assert.True(t, it.SeekGE("__oxia/idx/i/"))
			_, err = it.Lookup("/a")
			require.NoError(t, err)
			assert.Equal(t, "__oxia/idx/i/x\x01%2Fa", it.Key())
			assert.False(t, it.Next())

			assert.NoError(t, it.Close())
			assert.NoError(t, kv.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

func TestPebbbleGetWithinBatch(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("a", []byte("0")))
	assert.NoError(t, wb.Put("b", []byte("1")))
	assert.NoError(t, wb.Put("c", []byte("2")))

	value, closer, err := wb.Get("a")
	assert.NoError(t, err)
	assert.Equal(t, "0", string(value))
	assert.NoError(t, closer.Close())

	value, closer, err = wb.Get("non-existent")
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Nil(t, value)
	assert.Nil(t, closer)

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	// Second batch

	wb = kv.NewWriteBatch()
	value, closer, err = wb.Get("a")
	assert.NoError(t, err)
	assert.Equal(t, "0", string(value))
	assert.NoError(t, closer.Close())

	assert.NoError(t, wb.Put("a", []byte("00")))

	value, closer, err = wb.Get("a")
	assert.NoError(t, err)
	assert.Equal(t, "00", string(value))
	assert.NoError(t, closer.Close())

	assert.NoError(t, wb.Delete("a"))

	value, closer, err = wb.Get("a")
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Nil(t, value)
	assert.Nil(t, closer)
	assert.NoError(t, wb.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

// From its second read on, a batch reads through one iterator, which must see
// the mutations made after it was created: a range deletion too, which pebble
// handles by rebuilding the iterator stack.
func TestPebbleBatchGetAfterDeleteRange(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)

	wb := kv.NewWriteBatch()
	for _, key := range []string{"a", "b", "c"} {
		require.NoError(t, wb.Put(key, []byte(key)))
	}
	require.NoError(t, wb.Commit())
	require.NoError(t, wb.Close())

	wb = kv.NewWriteBatch()
	for _, key := range []string{"a", "b"} {
		value, closer, err := wb.Get(key)
		require.NoError(t, err)
		assert.Equal(t, key, string(value))
		require.NoError(t, closer.Close())
	}

	require.NoError(t, wb.DeleteRange("b", "c"))
	_, _, err = wb.Get("b")
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	value, closer, err := wb.Get("c")
	require.NoError(t, err)
	assert.Equal(t, "c", string(value))
	require.NoError(t, closer.Close())

	require.NoError(t, wb.Put("b", []byte("bb")))
	value, closer, err = wb.Get("b")
	require.NoError(t, err)
	assert.Equal(t, "bb", string(value))
	require.NoError(t, closer.Close())
	require.NoError(t, wb.Close())

	require.NoError(t, kv.Close())
	require.NoError(t, factory.Close())
}

// PutMarshalable writes through pebble SetDeferred instead of Set: the entry
// must be readable back, byte-identical to a regular marshal, both within the
// same indexed batch (read-your-writes) and after the commit.
func TestPebblePutMarshalableWithinBatch(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	sessionId := int64(42)
	entry := &proto.StorageEntry{
		Value:                 []byte("payload"),
		VersionId:             7,
		ModificationsCount:    3,
		CreationTimestamp:     100,
		ModificationTimestamp: 200,
		SessionId:             &sessionId,
	}
	expected, err := entry.MarshalVT()
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.PutMarshalable("a", entry))

	// Read-your-writes within the same indexed batch
	value, closer, err := wb.Get("a")
	assert.NoError(t, err)
	assert.Equal(t, expected, value)
	assert.NoError(t, closer.Close())

	// Overwrite within the same batch through the same path
	entry.VersionId = 8
	expected2, err := entry.MarshalVT()
	assert.NoError(t, err)
	assert.NoError(t, wb.PutMarshalable("a", entry))

	value, closer, err = wb.Get("a")
	assert.NoError(t, err)
	assert.Equal(t, expected2, value)
	assert.NoError(t, closer.Close())

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	// Visible after commit
	storedKey, value, closer, err := kv.Get("a", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", storedKey)
	assert.Equal(t, expected2, value)
	assert.NoError(t, closer.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbbleDurability(t *testing.T) {
	options := NewFactoryOptionsForTest(t)

	// Open and write a key
	{
		factory, err := NewPebbleKVFactory(options)
		assert.NoError(t, err)
		kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
		assert.NoError(t, err)

		wb := kv.NewWriteBatch()
		assert.NoError(t, wb.Put("a", []byte("0")))
		assert.NoError(t, wb.Commit())
		assert.NoError(t, wb.Close())

		assert.NoError(t, kv.Close())
		assert.NoError(t, factory.Close())
	}

	// Open again and read it back
	{
		factory, err := NewPebbleKVFactory(options)
		assert.NoError(t, err)
		kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
		assert.NoError(t, err)

		key, res, closer, err := kv.Get("a", ComparisonEqual, NoInternalKeys)
		assert.NoError(t, err)
		assert.Equal(t, "a", key)
		assert.Equal(t, "0", string(res))
		assert.NoError(t, closer.Close())

		assert.NoError(t, kv.Close())
		assert.NoError(t, factory.Close())
	}
}

func TestPebbbleRangeScanInBatch(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/a", []byte("a")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	wb = kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/b", []byte("b")))
	assert.NoError(t, wb.Put("/root/c", []byte("c")))

	it, err := wb.KeyRangeScan("/root/a", "/root/c")
	assert.NoError(t, err)
	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	assert.NoError(t, wb.Put("/root/d", []byte("d")))

	assert.NoError(t, wb.Delete("/root/a"))

	it, err = wb.KeyRangeScan("/root/a", "/root/c")
	assert.NoError(t, err)
	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	// Scan with empty result
	it, err = kv.KeyRangeScan("/xyz/a", "/xyz/c", NoInternalKeys)
	assert.NoError(t, err)
	assert.False(t, it.Valid())
	assert.NoError(t, it.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

// A batch scan of an inverted range is empty, and an upper bound encoded to an
// empty key leaves the range open, whatever the data pointer of the "".
func TestPebbleBatchRangeScanBounds(t *testing.T) {
	// The "" of a decoded request has no data pointer, while a "" literal may
	// have one, e.g. in a composite literal the compiler lays out statically
	emptyWithoutData := unsafe.String(nil, 0)
	require.Nil(t, unsafe.StringData(emptyWithoutData))
	emptyWithData := unsafe.String(new(byte), 0)
	require.NotNil(t, unsafe.StringData(emptyWithData))

	for _, test := range []struct {
		name         string
		keySorting   proto.KeySortingType
		lower, upper string
		expected     []string
	}{
		{"natural inverted", proto.KeySortingType_NATURAL, "c", "a", nil},
		{"hierarchical inverted", proto.KeySortingType_HIERARCHICAL, "c", "a", nil},
		// "/a/b" has more separators, so it sorts after "/b"
		{"hierarchical inverted levels", proto.KeySortingType_HIERARCHICAL, "/a/b", "/b", nil},
		{"natural empty end", proto.KeySortingType_NATURAL, "b", emptyWithoutData, []string{"b", "c"}},
		{"natural empty end with data", proto.KeySortingType_NATURAL, "b", emptyWithData, []string{"b", "c"}},
		// The empty key sorts first with the hierarchical encoder
		{"hierarchical empty end", proto.KeySortingType_HIERARCHICAL, "b", emptyWithoutData, nil},
		{"hierarchical empty end with data", proto.KeySortingType_HIERARCHICAL, "b", emptyWithData, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, test.keySorting)
			require.NoError(t, err)

			wb := kv.NewWriteBatch()
			for _, key := range []string{"a", "b", "c", "/a/b", "/b"} {
				require.NoError(t, wb.Put(key, []byte(key)))
			}

			it, err := wb.KeyRangeScan(test.lower, test.upper)
			require.NoError(t, err)
			assert.Equal(t, test.expected, toList(it))

			assert.NoError(t, wb.Close())
			assert.NoError(t, kv.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

func TestPebbbleDeleteRangeInBatch(t *testing.T) {
	keys := []string{
		"/a/a/a/zzzzzz",
		"/a/b/a/a/a/a",
		"/a/b/a/c",
		"/a/b/a/a",
		"/a/b/a/a/a",
		"/a/b/a/b",
	}

	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()

	for _, k := range keys {
		assert.NoError(t, wb.Put(k, []byte(k)))
	}

	err = wb.DeleteRange("/a/b/a/", "/a/b/a//")
	assert.NoError(t, err)

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	key, res, closer, err := kv.Get("/a/b/a/a", ComparisonEqual, NoInternalKeys)
	assert.Nil(t, res)
	assert.Nil(t, closer)
	assert.Equal(t, "", key)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)

	key, res, closer, err = kv.Get("/a/a/a/zzzzzz", ComparisonEqual, NoInternalKeys)
	assert.Nil(t, err)
	assert.Equal(t, "/a/a/a/zzzzzz", key)
	assert.Equal(t, "/a/a/a/zzzzzz", string(res))
	assert.NoError(t, closer.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbbleDoubleOpen(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	kv2, err2 := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.Error(t, err2)
	assert.Nil(t, kv2)

	assert.NoError(t, kv.Close())
}

func TestPebbleCloseClosesDbWhenFlushFails(t *testing.T) {
	factory, kv := newKVWithFailpoint(t, "close.flush")

	assert.ErrorIs(t, kv.Close(), errFailpoint)
	assert.Len(t, factory.memTableSlots, maxMemTableSlots)

	reopened, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	assert.ErrorIs(t, reopened.Close(), errFailpoint)
}

func TestPebbleSnapshot(t *testing.T) {
	copiedLocation := t.TempDir()
	copiedLocationDbPath := filepath.Join(copiedLocation, constant.DefaultNamespace, "shard-1")

	{
		factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
		assert.NoError(t, err)
		kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
		assert.NoError(t, err)

		for i := 0; i < 100; i++ {
			wb := kv.NewWriteBatch()
			for j := 0; j < 100; j++ {
				assert.NoError(t, wb.Put(fmt.Sprintf("key-%d-%d", i, j),
					[]byte(fmt.Sprintf("value-%d-%d", i, j))))
			}

			assert.NoError(t, wb.Commit())
			assert.NoError(t, wb.Close())
		}

		s, err := kv.Snapshot()
		assert.NoError(t, err)

		// Copy the snapshot to a new directory
		assert.NoError(t, os.MkdirAll(copiedLocationDbPath, 0755))

		for ; s.Valid(); s.Next() {
			f, err := s.Chunk()
			assert.NoError(t, err)
			content := f.Content()
			fileName := f.Name()
			file, err := os.OpenFile(filepath.Join(copiedLocationDbPath, fileName), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
			assert.NoError(t, err)
			for len(content) > 0 {
				n, err := file.Write(content)
				assert.NoError(t, err)
				content = content[n:]
			}
			assert.NoError(t, file.Close())
		}

		_, err = os.Stat(s.BasePath())
		assert.NoError(t, err)

		// Closing the snapshot must get rid of its directory
		assert.NoError(t, s.Close())

		_, err = os.Stat(s.BasePath())
		assert.ErrorIs(t, err, os.ErrNotExist)

		assert.NoError(t, kv.Close())
	}

	{
		// Open the database from the copied location
		factory2, err := NewPebbleKVFactory(&FactoryOptions{
			DataDir:     copiedLocation,
			CacheSizeMB: 1,
		})
		assert.NoError(t, err)
		kv2, err := factory2.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
		assert.NoError(t, err)

		for i := 0; i < 100; i++ {
			for j := 0; j < 100; j++ {
				k := fmt.Sprintf("key-%d-%d", i, j)
				key, r, closer, err := kv2.Get(k, ComparisonEqual, NoInternalKeys)
				assert.NoError(t, err)
				assert.Equal(t, k, key)
				assert.Equal(t, fmt.Sprintf("value-%d-%d", i, j), string(r))
				assert.NoError(t, closer.Close())
			}
		}

		assert.NoError(t, kv2.Close())
		assert.NoError(t, factory2.Close())
	}
}

// A snapshot a caller keeps open outlives its database when the shard is
// closed and reopened, e.g. a follower promoted to leader: the reopened
// database must not name its next snapshot after the one still held.
func TestPebbleSnapshotPathsStayUniqueAcrossReopen(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	held, err := kv.Snapshot()
	require.NoError(t, err)
	require.NoError(t, kv.Close())

	kv, err = factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	next, err := kv.Snapshot()
	require.NoError(t, err)
	assert.NotEqual(t, held.BasePath(), next.BasePath())
	_, err = os.Stat(held.BasePath())
	assert.NoError(t, err, "the held snapshot is intact")

	assert.NoError(t, next.Close())
	assert.NoError(t, held.Close())
	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleDatabaseGenerationCountsReplacementsAndDeletions(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	assert.EqualValues(t, 0, factory.DatabaseGeneration(constant.DefaultNamespace, 1))
	require.NoError(t, kv.Close())

	loader, err := factory.NewSnapshotLoader(constant.DefaultNamespace, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, factory.DatabaseGeneration(constant.DefaultNamespace, 1),
		"a snapshot loader counts from its creation")
	assert.EqualValues(t, 0, factory.DatabaseGeneration(constant.DefaultNamespace, 2), "other shards are not affected")
	require.NoError(t, loader.Close())

	kv, err = factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	assert.EqualValues(t, 1, factory.DatabaseGeneration(constant.DefaultNamespace, 1), "reopening keeps the database")
	require.NoError(t, kv.Delete())
	assert.EqualValues(t, 2, factory.DatabaseGeneration(constant.DefaultNamespace, 1))
	assert.NoError(t, factory.Close())
}

func TestPebbleSnapshot_Loader(t *testing.T) {
	originalLocation := t.TempDir()
	newLocation := t.TempDir()

	factory, err := NewPebbleKVFactory(&FactoryOptions{
		DataDir:     originalLocation,
		CacheSizeMB: 1,
	})
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	for i := 0; i < 100; i++ {
		wb := kv.NewWriteBatch()
		for j := 0; j < 100; j++ {
			assert.NoError(t, wb.Put(fmt.Sprintf("key-%d-%d", i, j),
				[]byte(fmt.Sprintf("value-%d-%d", i, j))))
		}

		assert.NoError(t, wb.Commit())
		assert.NoError(t, wb.Close())
	}

	snapshot, err := kv.Snapshot()
	assert.NoError(t, err)

	// Use the snapshot to load a new DB
	factory2, err := NewPebbleKVFactory(&FactoryOptions{
		DataDir:     newLocation,
		CacheSizeMB: 1,
	})
	assert.NoError(t, err)

	kv2, err := factory2.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	// Any existing key would be removed when we load the snapshot
	wb := kv2.NewWriteBatch()
	assert.NoError(t, wb.Put("my-key-2", []byte("my-value-2")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv2.Close())

	loader, err := factory2.NewSnapshotLoader(constant.DefaultNamespace, 1)
	assert.NoError(t, err)

	for ; snapshot.Valid(); snapshot.Next() {
		f, err := snapshot.Chunk()
		assert.NoError(t, err)
		assert.NoError(t, loader.AddChunk(f.Name(), f.Index(), f.TotalCount(), f.Content()))
	}

	assert.NoError(t, loader.Complete())
	assert.NoError(t, loader.Close())
	assert.NoError(t, snapshot.Close())

	kv2, err = factory2.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	for i := 0; i < 100; i++ {
		for j := 0; j < 100; j++ {
			k := fmt.Sprintf("key-%d-%d", i, j)
			key, r, closer, err := kv2.Get(k, ComparisonEqual, NoInternalKeys)
			assert.NoError(t, err)
			assert.Equal(t, k, key)
			assert.Equal(t, fmt.Sprintf("value-%d-%d", i, j), string(r))
			assert.NoError(t, closer.Close())
		}
	}

	key, r, closer, err := kv2.Get("my-key", ComparisonEqual, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, r)
	assert.Nil(t, closer)

	assert.NoError(t, kv2.Close())
	assert.NoError(t, factory2.Close())
}

// The leader never sends the snapshot again once the follower acked it, so the
// installed database must survive a machine crash, which loses whatever was not
// synced to disk.
func TestPebbleSnapshotLoader_SurvivesMachineCrash(t *testing.T) {
	for _, test := range []struct {
		name string
		// The follower opens the installed database before acking the snapshot
		openBeforeCrash bool
	}{
		{"crash-after-install", false},
		{"crash-after-open", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
			require.NoError(t, err)

			wb := kv.NewWriteBatch()
			for i := 0; i < 100; i++ {
				require.NoError(t, wb.Put(fmt.Sprintf("key-%d", i), []byte(fmt.Sprintf("value-%d", i))))
			}
			require.NoError(t, wb.Commit())
			require.NoError(t, wb.Close())

			snapshot, err := kv.Snapshot()
			require.NoError(t, err)

			fs := vfs.NewCrashableMem()
			pf := &PebbleFactory{dataDir: "/data"}
			dbPath := pf.getKVPath(constant.DefaultNamespace, 1)
			openDB := func(fs vfs.FS) (*pebble.DB, error) {
				return pebble.Open(dbPath, &pebble.Options{
					FS:                 fs,
					DisableWAL:         true,
					Logger:             &pebbleLogger{slog.Default()},
					FormatMajorVersion: pebble.FormatVirtualSSTables,
				})
			}

			// The follower already has a database, which the snapshot replaces
			db, err := openDB(fs)
			require.NoError(t, err)
			require.NoError(t, db.Close())

			loader, err := newPebbleSnapshotLoader(pf, fs, constant.DefaultNamespace, 1)
			require.NoError(t, err)
			for ; snapshot.Valid(); snapshot.Next() {
				chunk, err := snapshot.Chunk()
				require.NoError(t, err)
				require.NoError(t, loader.AddChunk(chunk.Name(), chunk.Index(), chunk.TotalCount(), chunk.Content()))
			}
			require.NoError(t, loader.Complete())
			require.NoError(t, loader.Close())
			require.NoError(t, snapshot.Close())
			require.NoError(t, kv.Close())
			require.NoError(t, factory.Close())

			if test.openBeforeCrash {
				db, err = openDB(fs)
				require.NoError(t, err)
				defer db.Close()
			}

			crashed := fs.CrashClone(vfs.CrashCloneCfg{})

			db, err = openDB(crashed)
			require.NoError(t, err)
			defer db.Close()
			for i := 0; i < 100; i++ {
				value, closer, err := db.Get(compare.EncoderNatural.Encode(fmt.Sprintf("key-%d", i)))
				require.NoError(t, err)
				assert.Equal(t, fmt.Sprintf("value-%d", i), string(value))
				require.NoError(t, closer.Close())
			}

			marker, err := crashed.Open(filepath.Join(dbPath, markerFileName))
			require.NoError(t, err)
			defer marker.Close()
			encoding, err := io.ReadAll(marker)
			require.NoError(t, err)
			assert.Equal(t, compare.EncoderNatural.Name(), string(encoding))
		})
	}
}

// An install that stops, at any of its operations on the filesystem, leaves the
// database that the shard had or the one of the snapshot, whole: the next open
// of the shard finds it, in its own key encoding.
func TestPebbleSnapshotLoaderLeavesWholeDatabaseWhereverItStops(t *testing.T) {
	const (
		failure      = "failure"
		processKill  = "process-kill"
		machineCrash = "machine-crash"

		oldDb = "natural [old/a old/a/1 old/b]"
		newDb = "hierarchical [new/a new/b new/a/1]"
	)
	chunks := snapshotChunks(t, proto.KeySortingType_HIERARCHICAL, "new/a", "new/a/1", "new/b")
	pf := &PebbleFactory{dataDir: "/data"}

	// openShard returns the encoding and the keys of the database that a server
	// finds when it starts on the files of fs
	opened := map[string]string{}
	openShard := func(t *testing.T, fs *vfs.MemFS) string {
		t.Helper()
		// The start of a server removes them
		require.NoError(t, fs.RemoveAll(filepath.Join(pf.dataDir, validation.KeywordNamespaceSnapshots)))
		tree := fs.String()
		if _, ok := opened[tree]; !ok {
			options := NewFactoryOptionsForTest(t)
			_, err := vfs.Clone(fs, vfs.Default, pf.dataDir, options.DataDir)
			require.NoError(t, err)
			opened[tree] = openDescribed(t, options)
		}
		return opened[tree]
	}

	for _, test := range []struct {
		name string
		// Changes what the install finds: the closed database at dbPath
		prepare func(t *testing.T, dbPath string)
		found   string
	}{
		{"database", func(*testing.T, string) {}, oldDb},
		{"database-and-stale-backup", addStaleBackup, oldDb},
		{"backup-only", func(t *testing.T, dbPath string) {
			t.Helper()
			require.NoError(t, os.Rename(dbPath, makeDbBackupPath(dbPath)))
		}, oldDb},
		{"nothing", func(t *testing.T, dbPath string) {
			t.Helper()
			require.NoError(t, os.RemoveAll(filepath.Dir(dbPath)))
		}, "hierarchical []"},
	} {
		options := newClosedDb(t, proto.KeySortingType_NATURAL, "old/a", "old/a/1", "old/b")
		test.prepare(t, filepath.Join(options.DataDir, constant.DefaultNamespace, "shard-1"))
		before := vfs.NewCrashableMem()
		_, err := vfs.Clone(vfs.Default, before, options.DataDir, pf.dataDir, vfs.CloneSync)
		require.NoError(t, err)
		require.NoError(t, syncDir(before, filepath.Dir(pf.dataDir)))

		for _, stop := range []string{failure, processKill, machineCrash} {
			t.Run(test.name+"/"+stop, func(t *testing.T) {
				expected := test.found
				for stopAt, completed := 1, false; !completed; stopAt++ {
					fs := before.CrashClone(vfs.CrashCloneCfg{})
					ops := 0
					err := installSnapshot(pf, fileByFileFS{mem: fs, FS: errorfs.Wrap(fs,
						errorfs.InjectorFunc(func(errorfs.Op) error {
							ops++
							// Nothing changes on the disk after the last two stops
							if ops == stopAt || (ops > stopAt && stop != failure) {
								return errorfs.ErrInjected
							}
							return nil
						}))}, chunks)
					completed = ops < stopAt
					require.Equal(t, completed, err == nil, "at operation %d: %v", stopAt, err)
					if stop == machineCrash {
						fs = fs.CrashClone(vfs.CrashCloneCfg{})
					}

					db := openShard(t, fs)
					if db == newDb {
						// From one of the operations on
						expected = newDb
					}
					require.Equal(t, expected, db, "at operation %d", stopAt)
				}
				require.Equal(t, newDb, expected)
			})
		}
	}
}

// TestPebbleRemovesTheInstallMarkOfTheRustServer checks that Pebble removes the
// empty file that the Rust server leaves in a snapshot whose shard still has the
// log of the database before it (docs/rust/4-compatibility.md §2.3). This server
// keeps that log, and the Rust server would remove it with what this one wrote,
// if it found the file later.
func TestPebbleRemovesTheInstallMarkOfTheRustServer(t *testing.T) {
	options := newClosedDb(t, proto.KeySortingType_NATURAL, "a")
	mark := filepath.Join(options.DataDir, constant.DefaultNamespace, "shard-1", "temporary.000000.dbtmp")
	require.NoError(t, os.WriteFile(mark, nil, 0o600))

	assert.Equal(t, "natural [a]", openDescribed(t, options))
	assert.NoFileExists(t, mark)
}

// Each step is durable before the next one relies on it. The database moves to
// its backup, and nothing is removed from it before the snapshot has its place.
func TestPebbleSnapshotLoaderCompleteSyncsEachStep(t *testing.T) {
	options := newClosedDb(t, proto.KeySortingType_NATURAL, "old")
	addStaleBackup(t, filepath.Join(options.DataDir, constant.DefaultNamespace, "shard-1"))
	chunks := snapshotChunks(t, proto.KeySortingType_HIERARCHICAL, "new")

	var steps []string
	names := map[errorfs.OpKind]string{
		errorfs.OpFileSync:  "sync",
		errorfs.OpRename:    "rename",
		errorfs.OpRemoveAll: "remove",
	}
	factory := newFactoryWithFaults(t, options.DataDir, func(op errorfs.Op) bool {
		if name, ok := names[op.Kind]; ok {
			path, err := filepath.Rel(options.DataDir, op.Path)
			assert.NoError(t, err)
			steps = append(steps, name+" "+path)
		}
		return false
	})
	loader, err := factory.NewSnapshotLoader(constant.DefaultNamespace, 1)
	require.NoError(t, err)
	for _, chunk := range chunks {
		require.NoError(t, loader.AddChunk(chunk.Name(), chunk.Index(), chunk.TotalCount(), chunk.Content()))
	}

	steps = nil
	require.NoError(t, loader.Complete())
	assert.Equal(t, []string{
		"sync snapshots/shard-1/install",
		// The stale backup
		"sync default",
		"remove default/shard-1-backup",
		"rename default/shard-1",
		"sync default",
		"rename snapshots/shard-1/install",
		"sync snapshots/shard-1",
		"sync default",
		"remove default/shard-1-backup",
	}, steps)
	assert.NoError(t, loader.Close())
	assert.Equal(t, "hierarchical [new]", openDescribed(t, options))
}

// The sender ends the stream within a file: the snapshot is not whole, and the
// shard keeps its database.
func TestPebbleSnapshotLoaderCompleteRejectsUnfinishedFile(t *testing.T) {
	options := newClosedDb(t, proto.KeySortingType_NATURAL, "old")
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	loader, err := factory.NewSnapshotLoader(constant.DefaultNamespace, 1)
	require.NoError(t, err)

	require.NoError(t, loader.AddChunk("a", 0, 2, []byte("first")))
	assert.ErrorContains(t, loader.Complete(), "last file not finished")
	assert.NoError(t, loader.Close())
	assert.NoDirExists(t, filepath.Join(options.DataDir, validation.KeywordNamespaceSnapshots, "shard-1", "install"))
	assert.Equal(t, "natural [old]", openDescribed(t, options))
}

// The files that another install left are not part of the snapshot. A checkpoint
// of the shard, which is next to them, can still be in use.
func TestPebbleSnapshotLoaderStartsFromNoFile(t *testing.T) {
	options := newClosedDb(t, proto.KeySortingType_NATURAL, "old")
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	checkpoint, err := kv.Snapshot()
	require.NoError(t, err)
	require.NoError(t, kv.Close())
	unclosed, err := factory.NewSnapshotLoader(constant.DefaultNamespace, 1)
	require.NoError(t, err)
	require.NoError(t, unclosed.AddChunk("stray", 0, 1, []byte("content")))

	chunks := snapshotChunks(t, proto.KeySortingType_HIERARCHICAL, "new")
	require.NoError(t, installSnapshot(factory.(*PebbleFactory), vfs.Default, chunks))
	files, err := os.ReadDir(factory.DatabaseDir(constant.DefaultNamespace, 1))
	require.NoError(t, err)
	assert.Len(t, files, len(chunks))
	for i, file := range files {
		assert.Equal(t, chunks[i].Name(), file.Name())
	}
	for ; checkpoint.Valid(); checkpoint.Next() {
		_, err = checkpoint.Chunk()
		assert.NoError(t, err)
	}
	assert.NoError(t, checkpoint.Close())
}

func TestPebbleSnapshotLoader_RejectsPathTraversal(t *testing.T) {
	dataDir := t.TempDir()
	factory, err := NewPebbleKVFactory(&FactoryOptions{
		DataDir:     dataDir,
		CacheSizeMB: 1,
	})
	require.NoError(t, err)

	loader, err := factory.NewSnapshotLoader(constant.DefaultNamespace, 1)
	require.NoError(t, err)

	dbPath := filepath.Join(dataDir, constant.DefaultNamespace, "shard-1")
	// Point the chunk name above the data dir; the sender only ever emits plain
	// file names, so a name carrying ".." can only come from a hostile peer.
	outside := filepath.Join(filepath.Dir(dataDir), "escape-marker.txt")
	rel, err := filepath.Rel(dbPath, outside)
	require.NoError(t, err)

	err = loader.AddChunk(rel, 0, 1, []byte("payload"))
	assert.Error(t, err)

	_, statErr := os.Stat(outside)
	assert.True(t, os.IsNotExist(statErr))

	// Anything else that isn't a plain file name is rejected too, so a peer can't
	// reach into a nested path or name the loader dir itself.
	for _, fileName := range []string{"", ".", "..", "sub/dir/file", "./MANIFEST-000001", outside} {
		assert.Error(t, loader.AddChunk(fileName, 0, 1, []byte("payload")), "expected %q to be rejected", fileName)
	}

	// A name the sender actually emits still goes through.
	assert.NoError(t, loader.AddChunk(markerFileName, 0, 1, []byte("payload")))

	assert.NoError(t, loader.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleFactoryNewKVRejectsEmptyNamespace(t *testing.T) {
	factory, err := NewPebbleKVFactory(&FactoryOptions{DataDir: t.TempDir(), CacheSizeMB: 1})
	require.NoError(t, err)
	defer factory.Close()

	kv, err := factory.NewKV("", 1, proto.KeySortingType_NATURAL)

	assert.ErrorContains(t, err, "namespace must not be empty")
	assert.Nil(t, kv)
}

func TestPebbleFactoryNewSnapshotLoaderRejectsEmptyNamespace(t *testing.T) {
	factory, err := NewPebbleKVFactory(&FactoryOptions{DataDir: t.TempDir(), CacheSizeMB: 1})
	require.NoError(t, err)
	defer factory.Close()

	loader, err := factory.NewSnapshotLoader("", 1)

	assert.ErrorContains(t, err, "namespace must not be empty")
	assert.Nil(t, loader)
}

func TestPebbleRangeScanNoLimits(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/a", []byte("a")))
	assert.NoError(t, wb.Put("/root/b", []byte("b")))
	assert.NoError(t, wb.Put("/root/c", []byte("c")))
	assert.NoError(t, wb.Put("/root/d", []byte("d")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	// No max
	it, err := kv.RangeScan("/root/b", "", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	value, err := it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "b", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/c", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "c", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/d", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "d", string(value))
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// No min
	it, err = kv.RangeScan("", "/root/c", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "a", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "b", string(value))
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// No min and max
	it, err = kv.RangeScan("", "", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "a", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "b", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/c", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "c", string(value))
	assert.True(t, it.Next())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/d", it.Key())
	value, err = it.Value()
	assert.NoError(t, err)
	assert.Equal(t, "d", string(value))
	assert.False(t, it.Next())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleReverseRangeScanNoLimits(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("/root/a", []byte("a")))
	assert.NoError(t, wb.Put("/root/b", []byte("b")))
	assert.NoError(t, wb.Put("/root/c", []byte("c")))
	assert.NoError(t, wb.Put("/root/d", []byte("d")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	// No max
	it, err := kv.KeyRangeScanReverse("/root/b", "", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/d", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/c", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.False(t, it.Prev())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// No min
	it, err = kv.KeyRangeScanReverse("", "/root/c", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	assert.False(t, it.Prev())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	// No min and max
	it, err = kv.KeyRangeScanReverse("", "", NoInternalKeys)
	assert.NoError(t, err)

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/d", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/c", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/b", it.Key())
	assert.True(t, it.Prev())

	assert.True(t, it.Valid())
	assert.Equal(t, "/root/a", it.Key())
	assert.False(t, it.Prev())

	assert.False(t, it.Valid())

	assert.NoError(t, it.Close())

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbbleFloorCeiling(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	key, res, closer, err := kv.Get("e", ComparisonFloor, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	key, res, closer, err = kv.Get("e", ComparisonCeiling, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	key, res, closer, err = kv.Get("e", ComparisonLower, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	key, res, closer, err = kv.Get("e", ComparisonHigher, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	// ---------------------------------------------------------------

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("a", []byte("0")))
	// assert.NoError(t, wb.Put("b", []byte("1"))) // Intentionally skipped
	assert.NoError(t, wb.Put("c", []byte("2")))
	assert.NoError(t, wb.Put("d", []byte("3")))
	assert.NoError(t, wb.Put("e", []byte("4")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	key, res, closer, err = kv.Get("a", ComparisonEqual, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("a", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("a", ComparisonCeiling, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("a", ComparisonLower, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	key, res, closer, err = kv.Get("a", ComparisonHigher, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	// ---------------------------------------------------------------
	key, res, closer, err = kv.Get("b", ComparisonEqual, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	key, res, closer, err = kv.Get("b", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("b", ComparisonCeiling, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("b", ComparisonLower, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("b", ComparisonHigher, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	// ---------------------------------------------------------------

	key, res, closer, err = kv.Get("c", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("c", ComparisonCeiling, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("c", ComparisonLower, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "a", key)
	assert.Equal(t, "0", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("c", ComparisonHigher, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "d", key)
	assert.Equal(t, "3", string(res))
	assert.NoError(t, closer.Close())

	// ---------------------------------------------------------------

	key, res, closer, err = kv.Get("d", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "d", key)
	assert.Equal(t, "3", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("d", ComparisonCeiling, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "d", key)
	assert.Equal(t, "3", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("d", ComparisonLower, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "c", key)
	assert.Equal(t, "2", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("d", ComparisonHigher, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "e", key)
	assert.Equal(t, "4", string(res))
	assert.NoError(t, closer.Close())

	// ---------------------------------------------------------------

	key, res, closer, err = kv.Get("e", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "e", key)
	assert.Equal(t, "4", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("e", ComparisonCeiling, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "e", key)
	assert.Equal(t, "4", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("e", ComparisonLower, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "d", key)
	assert.Equal(t, "3", string(res))
	assert.NoError(t, closer.Close())

	key, res, closer, err = kv.Get("e", ComparisonHigher, NoInternalKeys)
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)
	assert.Nil(t, res)
	assert.Nil(t, closer)

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

// A floor read answers at one point in time. The store holds "a", "c" and "e",
// and a batch that puts "d" and deletes "c" commits while the floor of "d" is
// read: the floor is "c" before the batch and "d" after it, never "a". The batch
// commits when the exact get opens the sstable of the keys, which nothing opened
// before: Pebble only opens a table it flushed to collect the stats of its
// deletions. So the get misses "d", and the search that follows must find it.
func TestPebbleGetFloorReadsOnePointInTime(t *testing.T) {
	var kv KV
	var armed atomic.Bool
	options := NewFactoryOptionsForTest(t)
	options.FS = errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpOpen && filepath.Ext(op.Path) == ".sst" && armed.CompareAndSwap(true, false) {
			wb := kv.NewWriteBatch()
			assert.NoError(t, wb.Put("d", []byte("v-d")))
			assert.NoError(t, wb.Delete("c"))
			assert.NoError(t, wb.Commit())
			assert.NoError(t, wb.Close())
		}
		return nil
	}))
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err = factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	putAll(t, kv, "a", "c", "e")
	require.NoError(t, kv.Flush())

	armed.Store(true)
	found, err := getKey(t, kv, "d", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "d", found)
	assert.False(t, armed.Load(), "the batch did not commit during the read")
}

// The floor of an internal key is the key itself when it exists, even without
// the internal keys, which are only skipped below it.
func TestPebbleGetFloorOfInternalKey(t *testing.T) {
	const notFound = "<not found>"

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, keySorting)
			require.NoError(t, err)

			lookup := func(key string, opts IteratorOpts) string {
				found, err := getKey(t, kv, key, ComparisonFloor, opts)
				if errors.Is(err, errs.ErrDBKeyNotFound) {
					return notFound
				}
				assert.NoError(t, err)
				return found
			}

			putAll(t, kv, "__oxia/notifications/0001", "__oxia/notifications/0003")
			assert.Equal(t, "__oxia/notifications/0001", lookup("__oxia/notifications/0001", NoInternalKeys))
			assert.Equal(t, notFound, lookup("__oxia/notifications/0002", NoInternalKeys))
			assert.Equal(t, "__oxia/notifications/0001", lookup("__oxia/notifications/0002", ShowInternalKeys))

			putAll(t, kv, "a")
			assert.Equal(t, "__oxia/notifications/0001", lookup("__oxia/notifications/0001", NoInternalKeys))
			assert.Equal(t, "a", lookup("__oxia/notifications/0002", NoInternalKeys))
			assert.Equal(t, "__oxia/notifications/0001", lookup("__oxia/notifications/0002", ShowInternalKeys))

			assert.NoError(t, kv.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

// The exact match of a floor read doesn't read the keys below it: "e", in the
// memtable, is found without opening the sstable of "c" and "d", which is
// unreadable.
func TestPebbleGetFloorExactMatchDoesNotReadLowerKeys(t *testing.T) {
	kv := newKVWithUnreadableSST(t)
	putAll(t, kv, "e")

	found, err := getKey(t, kv, "e", ComparisonFloor, NoInternalKeys)
	assert.NoError(t, err)
	assert.Equal(t, "e", found)
}

// Nothing sorts below the empty key: its floor is "" itself when it exists, and
// its lower is never found.
func TestPebbleGetEmptyKey(t *testing.T) {
	const notFound = "<not found>"

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			kv, err := factory.NewKV(constant.DefaultNamespace, 1, keySorting)
			require.NoError(t, err)

			lookup := func(comparison ComparisonType) string {
				key, err := getKey(t, kv, "", comparison, NoInternalKeys)
				if errors.Is(err, errs.ErrDBKeyNotFound) {
					return notFound
				}
				assert.NoError(t, err)
				return key
			}

			putAll(t, kv, "a", "b", "c")
			assert.Equal(t, notFound, lookup(ComparisonFloor))
			assert.Equal(t, notFound, lookup(ComparisonLower))
			assert.Equal(t, "a", lookup(ComparisonCeiling))
			assert.Equal(t, "a", lookup(ComparisonHigher))

			putAll(t, kv, "")
			assert.Equal(t, "", lookup(ComparisonFloor))
			assert.Equal(t, notFound, lookup(ComparisonLower))
			assert.Equal(t, "", lookup(ComparisonCeiling))
			assert.Equal(t, "a", lookup(ComparisonHigher))

			assert.NoError(t, kv.Close())
			assert.NoError(t, factory.Close())
		})
	}
}

// The natural encoder encodes "" to an empty slice, which is nil when the "" has
// no data pointer, as when it is decoded from a request, and may not be nil
// otherwise. The lookups must take both for the empty key.
func TestPebbleGetEmptyEncodedKey(t *testing.T) {
	const notFound = "<not found>"

	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	p := kv.(*Pebble)

	lookups := map[ComparisonType]func([]byte, IteratorOpts) (string, []byte, io.Closer, error){
		ComparisonFloor:   p.getFloor,
		ComparisonLower:   p.getLower,
		ComparisonCeiling: p.getCeiling,
		ComparisonHigher:  p.getHigher,
	}
	lookup := func(key []byte, comparison ComparisonType) string {
		found, _, closer, err := lookups[comparison](key, NoInternalKeys)
		if errors.Is(err, pebble.ErrNotFound) {
			return notFound
		}
		require.NoError(t, err)
		assert.NoError(t, closer.Close())
		return found
	}

	putAll(t, kv, "a", "b", "c")
	for _, key := range [][]byte{nil, {}} {
		assert.Equal(t, notFound, lookup(key, ComparisonFloor))
		assert.Equal(t, notFound, lookup(key, ComparisonLower))
		assert.Equal(t, "a", lookup(key, ComparisonCeiling))
		assert.Equal(t, "a", lookup(key, ComparisonHigher))
	}

	putAll(t, kv, "")
	for _, key := range [][]byte{nil, {}} {
		assert.Equal(t, "", lookup(key, ComparisonFloor))
		assert.Equal(t, notFound, lookup(key, ComparisonLower))
		assert.Equal(t, "", lookup(key, ComparisonCeiling))
		assert.Equal(t, "a", lookup(key, ComparisonHigher))
	}

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleFindLowerInBatch(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	assert.NoError(t, wb.Put("a", []byte("a")))
	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	wb = kv.NewWriteBatch()
	assert.NoError(t, wb.Put("b", []byte("b")))
	assert.NoError(t, wb.Put("c", []byte("c")))

	key, err := wb.FindLower("a")
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	assert.Equal(t, "", key)

	key, err = wb.FindLower("b")
	assert.NoError(t, err)
	assert.Equal(t, "a", key)

	key, err = wb.FindLower("c")
	assert.NoError(t, err)
	assert.Equal(t, "b", key)

	key, err = wb.FindLower("d")
	assert.NoError(t, err)
	assert.Equal(t, "c", key)

	key, err = wb.FindLower("z")
	assert.NoError(t, err)
	assert.Equal(t, "c", key)

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleGetAndFindLowerReadFailure(t *testing.T) {
	kv := newKVWithUnreadableSST(t)

	for _, c := range []struct {
		comparisonType ComparisonType
		key            string
	}{
		// The exact lookup of FLOOR reads the unreadable sstable
		{ComparisonFloor, "c"},
		// "e" is past both sstables: the exact lookup of FLOOR reads neither
		{ComparisonFloor, "e"},
		{ComparisonCeiling, "c"},
		{ComparisonLower, "e"},
		{ComparisonHigher, "c"},
		// Lands on "b" in the readable sstable, then fails to step to "c"
		{ComparisonHigher, "b"},
	} {
		_, _, _, err := kv.Get(c.key, c.comparisonType, NoInternalKeys)
		assert.ErrorIs(t, err, os.ErrPermission, "comparison type %d, key %q", c.comparisonType, c.key)
	}

	wb := kv.NewWriteBatch()
	defer wb.Close()
	_, err := wb.FindLower("e")
	assert.ErrorIs(t, err, os.ErrPermission)
	assert.NotErrorIs(t, err, errs.ErrDBKeyNotFound)
}

func TestPebbleScanReadFailure(t *testing.T) {
	kv := newKVWithUnreadableSST(t)

	for _, test := range []struct {
		name string
		more bool
	}{
		// Fails to step from "b" to "c"
		{"all", true},
		// Fails to find whether "b" is the last key
		{"first", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var visited []string
			_, err := kv.Scan(nil, func(key string, _ []byte) (bool, error) {
				visited = append(visited, key)
				return test.more, nil
			})
			assert.ErrorIs(t, err, os.ErrPermission)
			assert.Equal(t, []string{"b"}, visited)
		})
	}
}

func TestPebbleBatchGetReadFailure(t *testing.T) {
	kv := newKVWithUnreadableSST(t)
	wb := kv.NewWriteBatch()
	defer wb.Close()

	// The first Get of a batch reads through the batch
	_, _, err := wb.Get("c")
	assert.ErrorIs(t, err, os.ErrPermission)
	// The next ones through an iterator, which keeps the failure
	_, _, err = wb.Get("d")
	assert.ErrorIs(t, err, os.ErrPermission)
	assert.ErrorIs(t, wb.Commit(), os.ErrPermission)
}

func TestPebbleScanFailsWhenValueCannotBeRead(t *testing.T) {
	kv := newKVWithUnreadableValueBlocks(t)

	var visited []string
	_, err := kv.Scan(nil, func(key string, _ []byte) (bool, error) {
		visited = append(visited, key)
		return true, nil
	})
	assert.ErrorIs(t, err, errorfs.ErrInjected)
	assert.Equal(t, []string{"a"}, visited)
}

func TestPebbleBatchGetFailsWhenValueCannotBeRead(t *testing.T) {
	kv := newKVWithUnreadableValueBlocks(t)
	wb := kv.NewWriteBatch()

	// The first Get of a batch reads through the batch, the next ones through
	// an iterator
	value, closer, err := wb.Get("a")
	require.NoError(t, err)
	assert.Equal(t, []byte("value-a"), value)
	assert.NoError(t, closer.Close())
	_, _, err = wb.Get("b")
	assert.ErrorIs(t, err, errorfs.ErrInjected)
	assert.ErrorIs(t, wb.Close(), errorfs.ErrInjected)
}

func TestPebbleIteratorValueFailsWhenValueCannotBeRead(t *testing.T) {
	kv := newKVWithUnreadableValueBlocks(t)
	it, err := kv.RangeScan("b", "", NoInternalKeys)
	require.NoError(t, err)

	require.True(t, it.Valid())
	_, err = it.Value()
	assert.ErrorIs(t, err, errorfs.ErrInjected)
	assert.ErrorIs(t, it.Close(), errorfs.ErrInjected)
}

func TestPebbleReverseIteratorValueFailsWhenValueCannotBeRead(t *testing.T) {
	kv := newKVWithUnreadableValueBlocks(t)
	it, err := kv.KeyRangeScanReverse("a", "", NoInternalKeys)
	require.NoError(t, err)

	require.True(t, it.Valid())
	_, err = it.(*PebbleReverseIterator).Value()
	assert.ErrorIs(t, err, errorfs.ErrInjected)
	assert.ErrorIs(t, it.Close(), errorfs.ErrInjected)
}

func TestPebblePrefixIteratorLookupFailsWhenValueCannotBeRead(t *testing.T) {
	kv := newKVWithUnreadableValueBlocks(t)
	it, err := kv.KeyPrefixIterator("", "")
	require.NoError(t, err)

	value, err := it.Lookup("a")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value-a"), value)
	_, err = it.Lookup("b")
	assert.ErrorIs(t, err, errorfs.ErrInjected)
	assert.ErrorIs(t, it.Close(), errorfs.ErrInjected)
}

// Pebble rejects a synced write without a WAL, the one commit failure that
// it returns rather than reporting through the logger's Fatalf.
func TestPebbleBatchCommitFailsWhenPebbleRejectsTheBatch(t *testing.T) {
	options := NewFactoryOptionsForTest(t)
	options.SyncData = true
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	wb := kv.NewWriteBatch()
	defer wb.Close()
	require.NoError(t, wb.Put("a", []byte("a")))
	assert.ErrorContains(t, wb.Commit(), "WAL disabled")
}

func toList(it KeyIterator) []string {
	var list []string

	for it.Valid() {
		list = append(list, it.Key())
		it.Next()
	}

	it.Close()
	return list
}

func TestPebbleHierarchicalScanStop(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)

	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
	assert.NoError(t, err)

	wb := kv.NewWriteBatch()
	keys := []string{"/a", "/b", "/a/a-1", "/a/a-2", "/b/c", "/b/c/b", "/b/c/b/1"}

	for _, key := range keys {
		assert.NoError(t, wb.Put(key, []byte(key)))
	}

	assert.NoError(t, wb.Commit())
	assert.NoError(t, wb.Close())

	it, _ := kv.KeyRangeScan("/", "//", NoInternalKeys)
	assert.Equal(t, []string{"/a", "/b"}, toList(it))

	it, _ = kv.KeyRangeScan("/a/", "/a//", NoInternalKeys)
	assert.Equal(t, []string{"/a/a-1", "/a/a-2"}, toList(it))

	it, _ = kv.KeyRangeScan("/b/", "/b//", NoInternalKeys)
	assert.Equal(t, []string{"/b/c"}, toList(it))

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleBatchChecksum(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	// Test that checksum is computed from batch content
	wb1 := kv.NewWriteBatch()
	assert.NoError(t, wb1.Put("key1", []byte("value1")))

	wb2 := kv.NewWriteBatch()
	assert.NoError(t, wb2.Put("key1", []byte("value1")))

	// Same content should produce same checksum
	cs1 := wb1.Checksum(crc.Checksum(0))
	cs2 := wb2.Checksum(crc.Checksum(0))
	assert.Equal(t, cs1, cs2, "identical batches should produce same checksum")

	// Different content should produce different checksum
	wb3 := kv.NewWriteBatch()
	assert.NoError(t, wb3.Put("key1", []byte("value2")))

	cs3 := wb3.Checksum(crc.Checksum(0))
	assert.NotEqual(t, cs1, cs3, "different content should produce different checksum")

	// Additional operations should change checksum
	assert.NoError(t, wb1.Put("key2", []byte("value2")))
	cs4 := wb1.Checksum(crc.Checksum(0))
	assert.NotEqual(t, cs1, cs4, "additional operations should change checksum")

	// Test that initial checksum affects result
	cs5 := wb2.Checksum(crc.Checksum(100))
	assert.NotEqual(t, cs2, cs5, "different initial checksum should produce different result")

	assert.NoError(t, wb1.Close())
	assert.NoError(t, wb2.Close())
	assert.NoError(t, wb3.Close())
	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleBatchChecksumChaining(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	assert.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.NoError(t, err)

	// Simulate chaining checksums across batches (like the database fingerprint feature)
	var runningChecksum crc.Checksum

	wb1 := kv.NewWriteBatch()
	assert.NoError(t, wb1.Put("a", []byte("1")))
	cs1 := wb1.Checksum(runningChecksum)
	runningChecksum = cs1
	assert.NoError(t, wb1.Commit())
	assert.NoError(t, wb1.Close())

	wb2 := kv.NewWriteBatch()
	assert.NoError(t, wb2.Put("b", []byte("2")))
	cs2 := wb2.Checksum(runningChecksum)
	assert.NoError(t, wb2.Commit())
	assert.NoError(t, wb2.Close())

	// Repeat the same sequence and verify we get the same final checksum
	var runningChecksum2 crc.Checksum

	wb3 := kv.NewWriteBatch()
	assert.NoError(t, wb3.Put("a", []byte("1")))
	cs3 := wb3.Checksum(runningChecksum2)
	runningChecksum2 = cs3
	assert.NoError(t, wb3.Close())

	wb4 := kv.NewWriteBatch()
	assert.NoError(t, wb4.Put("b", []byte("2")))
	cs4 := wb4.Checksum(runningChecksum2)
	assert.NoError(t, wb4.Close())

	assert.Equal(t, cs2, cs4, "same sequence of operations should produce same final checksum")

	assert.NoError(t, kv.Close())
	assert.NoError(t, factory.Close())
}

func TestPebbleRejectsInvalidNamespace(t *testing.T) {
	options := NewFactoryOptionsForTest(t)
	factory, err := NewPebbleKVFactory(options)
	assert.NoError(t, err)

	_, err = factory.NewKV("../escaped-ns", 7, proto.KeySortingType_HIERARCHICAL)
	assert.ErrorContains(t, err, "invalid path traversal sequence")

	_, err = factory.NewSnapshotLoader("../escaped-ns", 7)
	assert.ErrorContains(t, err, "invalid path traversal sequence")

	// The data dir is a t.TempDir(), so its parent is the per-test temp root
	_, err = os.Stat(filepath.Join(filepath.Dir(options.DataDir), "escaped-ns"))
	assert.ErrorIs(t, err, os.ErrNotExist)

	assert.NoError(t, factory.Close())
}

// The snapshots left behind by a previous run are removed at startup. The
// "snapshots" name is reserved, so the whole directory can go.
func TestPebbleCleanupSnapshots(t *testing.T) {
	options := NewFactoryOptionsForTest(t)

	snapshotsDir := filepath.Join(options.DataDir, validation.KeywordNamespaceSnapshots)
	require.NoError(t, os.MkdirAll(filepath.Join(snapshotsDir, "shard-1", "snapshot-1"), 0o755))

	// A data server restart creates a new factory on the same data dir
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)

	_, err = os.Stat(snapshotsDir)
	assert.True(t, os.IsNotExist(err), "the leftover snapshot should have been removed")

	assert.NoError(t, factory.Close())
}

func TestCompareWithDataset(t *testing.T) {
	for _, test := range []struct {
		leftKey  string
		rightKey string
		expect   int
	}{
		{"aaa", "aaa", 0},
		{"aaa", "zzzzz", -1},
		{"bbbbb", "aaaaa", +1},
		{"aaaaa", "", +1},
		{"", "aaaaaa", -1},
		{"", "", 0},
		{"aaaaa", "aaaaaaaaaaa", -1},
		{"aaaaaaaaaaa", "aaa", +1},
		{"a", "/", -1},
		{"/", "a", +1},
		{"/aaaa", "/bbbbb", -1},
		{"/aaaa", "/aa/a", -1},
		{"/aaaa/a", "/aaaa/b", -1},
		{"/aaaa/a/a", "/bbbbbbbbbb", +1},
		{"/aaaa/a/a", "/aaaa/bbbbbbbbbb", +1},
		{"/a/b/a/a/a", "/a/b/a/b", +1},

		{"/a", "/b", -1},
		{"/a", "/a/", -1},
		{"/a/", "/a//", -1},
		{"/a/a-2", "/b/c", -1},
		{"/", "/a", -1},
		{"/a", "//", -1},
		{"/b", "//", -1},
		{"//", "/a/a-1", -1},

		{"//", "/a/a-1", -1},

		{"/a/a-1", "/a//", -1},
		{"/a//", "/b/c", -1},
	} {
		t.Run(fmt.Sprintf("%v?%v", test.leftKey, test.rightKey), func(t *testing.T) {
			// test compare with slash
			assert.Equal(t, test.expect, compare.CompareWithSlash([]byte(test.leftKey), []byte(test.rightKey)))
			// test compare with abbreviated key
			lbk := AbbreviatedKeyDisableSlash([]byte(test.leftKey))
			rbk := AbbreviatedKeyDisableSlash([]byte(test.rightKey))
			if lbk == rbk {
				assert.Equal(t, test.expect, compare.CompareWithSlash([]byte(test.leftKey), []byte(test.rightKey)))
			} else {
				assert.Equal(t, test.expect, cmp.Compare(lbk, rbk))
			}

			// Test encoded compare to ensure we are going to
			// have the same exact sorting
			encodedLeft := compare.EncoderHierarchical.Encode(test.leftKey)
			encodedRight := compare.EncoderHierarchical.Encode(test.rightKey)
			assert.Equal(t, test.expect, bytes.Compare(encodedLeft, encodedRight))
		})
	}
}

func TestNewPebbleKVFactoryUsesDefaultOptions(t *testing.T) {
	t.Chdir(t.TempDir())
	snapshotsDir := filepath.Join(DefaultFactoryOptions.DataDir, validation.KeywordNamespaceSnapshots)
	require.NoError(t, os.MkdirAll(filepath.Join(snapshotsDir, "shard-1"), 0o755))

	factory, err := NewPebbleKVFactory(nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })

	assert.Equal(t, DefaultFactoryOptions.DataDir, factory.(*PebbleFactory).dataDir)
	assert.NoDirExists(t, snapshotsDir)
}

func TestNewPebbleKVFactoryFailsWhenSnapshotsCannotBeRemoved(t *testing.T) {
	options := NewFactoryOptionsForTest(t)
	snapshotDir := filepath.Join(options.DataDir, validation.KeywordNamespaceSnapshots, "shard-1")
	require.NoError(t, os.MkdirAll(snapshotDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(snapshotDir, "file"), nil, 0o644))
	require.NoError(t, os.Chmod(snapshotDir, 0o500))
	t.Cleanup(func() { assert.NoError(t, os.Chmod(snapshotDir, 0o700)) })

	_, err := NewPebbleKVFactory(options)
	assert.ErrorIs(t, err, os.ErrPermission)
	assert.ErrorContains(t, err, "failed to delete database snapshots")
}

func TestPebbleFactoryTakeMemTableSlotFailsWhenAllTaken(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	pf := factory.(*PebbleFactory)

	for i := 0; i < maxMemTableSlots; i++ {
		require.True(t, pf.takeMemTableSlot())
	}
	assert.False(t, pf.takeMemTableSlot())

	pf.returnMemTableSlot()
	assert.True(t, pf.takeMemTableSlot())
	for i := 0; i < maxMemTableSlots; i++ {
		pf.returnMemTableSlot()
	}
}

func TestPebbleNewKVFailsWhenMarkerCannotBeCreated(t *testing.T) {
	options := NewFactoryOptionsForTest(t)
	// A file in place of the namespace directory
	require.NoError(t, os.WriteFile(filepath.Join(options.DataDir, constant.DefaultNamespace), nil, 0o644))
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })

	_, err = factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	assert.ErrorContains(t, err, "failed to create marker")
}

func TestPebbleGetPanicsOnUnknownComparison(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	assert.PanicsWithValue(t, "Unknown comparison type: 99", func() {
		_, _, _, _ = kv.Get("a", ComparisonType(99), NoInternalKeys)
	})
}

func TestPebbleSeekRejectsUnknownComparison(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	_, err = kv.Seek("a", ComparisonEqual)
	assert.ErrorContains(t, err, "unsupported comparison type")
}

func TestPebbleReverseIteratorValue(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })
	wb := kv.NewWriteBatch()
	require.NoError(t, wb.Put("a", []byte("value-a")))
	require.NoError(t, wb.Put("b", []byte("value-b")))
	require.NoError(t, wb.Commit())
	require.NoError(t, wb.Close())

	it, err := kv.KeyRangeScanReverse("a", "c", NoInternalKeys)
	require.NoError(t, err)
	reverse := it.(*PebbleReverseIterator)
	var values []string
	for ; reverse.Valid(); reverse.Prev() {
		value, err := reverse.Value()
		require.NoError(t, err)
		values = append(values, string(value))
	}
	assert.Equal(t, []string{"value-b", "value-a"}, values)
	assert.NoError(t, it.Close())
}

func TestPebbleBatchPutMarshalableFailsWhenMarshalingFails(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	marshalErr := errors.New("marshal failed")
	wb := kv.NewWriteBatch()
	err = wb.PutMarshalable("k", &fakeMarshalable{size: 4, marshal: func([]byte) (int, error) { return 0, marshalErr }})
	assert.ErrorIs(t, err, marshalErr)
	assert.NoError(t, wb.Close())
}

func TestPebbleBatchPutMarshalableFailsWhenMarshalingFillsLessThanItsSize(t *testing.T) {
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })

	wb := kv.NewWriteBatch()
	err = wb.PutMarshalable("k", &fakeMarshalable{size: 4, marshal: func(b []byte) (int, error) { return copy(b, "ab"), nil }})
	assert.ErrorContains(t, err, "does not match the reserved record size")
	assert.NoError(t, wb.Close())
}

func TestPebbleSnapshotLoaderAddChunkRejectsUnfinishedFile(t *testing.T) {
	pf := &PebbleFactory{dataDir: "/data"}
	loader, err := newPebbleSnapshotLoader(pf, vfs.NewMem(), constant.DefaultNamespace, 1)
	require.NoError(t, err)

	require.NoError(t, loader.AddChunk("a", 0, 2, []byte("first")))
	err = loader.AddChunk("b", 0, 1, []byte("other"))
	assert.ErrorContains(t, err, "previous file not finished")
}

func TestPebbleSnapshotLoaderFailsOnFilesystemErrors(t *testing.T) {
	pf := &PebbleFactory{dataDir: "/data"}
	dbPath := pf.getKVPath(constant.DefaultNamespace, 1)
	stagedPath := filepath.Join(pf.getSnapshotsPath(1), "install")
	addChunk := func(loader SnapshotLoader) error { return loader.AddChunk("a", 0, 1, []byte("content")) }
	for _, test := range []struct {
		name   string
		inject func(op errorfs.Op) bool
		// The step that fails, after the loader got created
		step func(loader SnapshotLoader) error
	}{
		{"remove-previous-files", opIs(errorfs.OpRemoveAll, stagedPath), nil},
		{"create-snapshot-dir", opIs(errorfs.OpMkdirAll, stagedPath), nil},
		{"create-namespace-dir", opIs(errorfs.OpMkdirAll, filepath.Dir(dbPath)), nil},
		{"open-data-dir", opIs(errorfs.OpOpenDir, pf.dataDir), nil},
		{"create-file", opIs(errorfs.OpCreate, ""), addChunk},
		{"write-file", opIs(errorfs.OpFileWrite, ""), addChunk},
		{"sync-file", func(op errorfs.Op) bool {
			return op.Path == filepath.Join(stagedPath, "a") &&
				(op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData || op.Kind == errorfs.OpFileSyncTo)
		}, addChunk},
		{"open-snapshot-dir", opIs(errorfs.OpOpenDir, stagedPath), SnapshotLoader.Complete},
		{"open-parent-dir", opIs(errorfs.OpOpenDir, filepath.Dir(dbPath)), SnapshotLoader.Complete},
	} {
		t.Run(test.name, func(t *testing.T) {
			fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
				if test.inject(op) {
					return errorfs.ErrInjected
				}
				return nil
			}))

			loader, err := newPebbleSnapshotLoader(pf, fs, constant.DefaultNamespace, 1)
			if test.step == nil {
				assert.ErrorIs(t, err, errorfs.ErrInjected)
				return
			}
			require.NoError(t, err)
			assert.ErrorIs(t, test.step(loader), errorfs.ErrInjected)
		})
	}
}

func TestPebbleGetFailsWhenIteratorCannotBeCreated(t *testing.T) {
	for _, test := range []struct {
		name           string
		failpoint      string
		comparisonType ComparisonType
	}{
		{"ceiling", "getCeiling.newIter", ComparisonCeiling},
		{"lower", "getLower.newIter", ComparisonLower},
		{"floor", "getFloor.newIter", ComparisonFloor},
		{"higher", "getHigher.newIter", ComparisonHigher},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, kv := newKVWithFailpoint(t, test.failpoint)

			_, _, closer, err := kv.Get("a", test.comparisonType, NoInternalKeys)
			assert.ErrorIs(t, err, errFailpoint)
			assert.Nil(t, closer)
			assert.NoError(t, kv.Close())
		})
	}
}

func TestPebbleKeyPrefixIteratorFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "keyPrefixIterator.newIter")

	it, err := kv.KeyPrefixIterator("a", "")
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, it)
	assert.NoError(t, kv.Close())
}

func TestPebbleKeyRangeScanReverseFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "keyRangeScanReverse.newIter")

	it, err := kv.KeyRangeScanReverse("a", "b", NoInternalKeys)
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, it)
	assert.NoError(t, kv.Close())
}

func TestPebbleRangeScanFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "rangeScan.newIter")

	it, err := kv.RangeScan("a", "b", NoInternalKeys)
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, it)
	assert.NoError(t, kv.Close())
}

func TestPebbleSeekFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "seek.newIter")

	it, err := kv.Seek("a", ComparisonCeiling)
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, it)
	assert.NoError(t, kv.Close())
}

func TestPebbleScanFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "scan.newIter")

	next, err := kv.Scan(nil, func(string, []byte) (bool, error) {
		return true, nil
	})
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, next)
	assert.NoError(t, kv.Close())
}

func TestPebbleBatchRangeScanFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "batchRangeScan.newIter")
	wb := kv.NewWriteBatch()

	it, err := wb.RangeScan("a", "b")
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, it)
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv.Close())
}

func TestPebbleBatchPutFailsWhenSetFails(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "batchPut.set")
	wb := kv.NewWriteBatch()

	assert.ErrorIs(t, wb.Put("a", []byte("value")), errFailpoint)
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv.Close())
}

func TestPebbleBatchPutMarshalableFailsWhenFinishFails(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "batchPutMarshalable.finish")
	wb := kv.NewWriteBatch()

	err := wb.PutMarshalable("a", &fakeMarshalable{size: 1, marshal: func(b []byte) (int, error) {
		return copy(b, "v"), nil
	}})
	assert.ErrorIs(t, err, errFailpoint)
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv.Close())
}

func TestPebbleBatchDeleteFailsWhenDeleteFails(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "batchDelete.delete")
	wb := kv.NewWriteBatch()

	assert.ErrorIs(t, wb.Delete("a"), errFailpoint)
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv.Close())
}

func TestPebbleBatchGetFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "batchGet.newIter")
	wb := kv.NewWriteBatch()

	// The first Get of a batch reads through the batch, the next ones through
	// an iterator
	_, _, err := wb.Get("a")
	assert.ErrorIs(t, err, errs.ErrDBKeyNotFound)
	_, closer, err := wb.Get("b")
	assert.ErrorIs(t, err, errFailpoint)
	assert.Nil(t, closer)
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv.Close())
}

func TestPebbleBatchFindLowerFailsWhenIteratorCannotBeCreated(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "batchFindLower.newIter")
	wb := kv.NewWriteBatch()

	_, err := wb.FindLower("b")
	assert.ErrorIs(t, err, errFailpoint)
	assert.NoError(t, wb.Close())
	assert.NoError(t, kv.Close())
}

func TestPebblePrefixIteratorLookupFailsWhenIteratorCannotBeCloned(t *testing.T) {
	_, kv := newKVWithFailpoint(t, "prefixIteratorLookup.clone")
	it, err := kv.KeyPrefixIterator("a", "")
	require.NoError(t, err)

	_, err = it.Lookup("a/b")
	assert.ErrorIs(t, err, errFailpoint)
	assert.NoError(t, it.Close())
	assert.NoError(t, kv.Close())
}

func TestCloseFailedIterWithoutIterator(t *testing.T) {
	assert.ErrorIs(t, closeFailedIter(nil, errFailpoint), errFailpoint)
}

// fakeMarshalable reserves size bytes, and fills them with marshal.
type fakeMarshalable struct {
	size    int
	marshal func(b []byte) (int, error)
}

func (m *fakeMarshalable) SizeVT() int {
	return m.size
}

func (m *fakeMarshalable) MarshalToSizedBufferVT(b []byte) (int, error) {
	return m.marshal(b)
}

// opIs matches the filesystem operations of the given kind, on the given path
// if any.
func opIs(kind errorfs.OpKind, path string) func(op errorfs.Op) bool {
	return func(op errorfs.Op) bool {
		return op.Kind == kind && (path == "" || op.Path == path)
	}
}

// newFactoryWithFaults returns a factory on dataDir whose filesystem fails the
// operations that inject matches with errorfs.ErrInjected.
func newFactoryWithFaults(t *testing.T, dataDir string, inject func(op errorfs.Op) bool) Factory {
	t.Helper()
	injector := errorfs.InjectorFunc(func(op errorfs.Op) error {
		if inject(op) {
			return errorfs.ErrInjected
		}
		return nil
	})
	options := NewFactoryOptionsForTest(t)
	options.DataDir = dataDir
	options.FS = closeFaultFS{FS: errorfs.Wrap(vfs.Default, injector), injector: injector}
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	return factory
}

// newKVWithUnreadableSST returns a store with the key "b" in an sstable that
// stays readable, and "c" and "d" in one that is unreadable. They don't
// overlap, so they are in the same level, and a lookup only opens the second
// one when it reaches its keys.
func newKVWithUnreadableSST(t *testing.T) KV {
	t.Helper()
	factory, err := NewPebbleKVFactory(NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = factory.Close() })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = kv.Close() })

	for _, keys := range [][]string{{"b"}, {"c", "d"}} {
		wb := kv.NewWriteBatch()
		for _, key := range keys {
			require.NoError(t, wb.Put(key, []byte(key)))
		}
		require.NoError(t, wb.Commit())
		require.NoError(t, wb.Close())
		require.NoError(t, kv.Flush())
	}

	// Reading the second sstable fails with an I/O error. Pebble doesn't open a
	// table it just flushed: the reads of the test are the first to open it. A
	// corrupted block wouldn't do: Pebble reports corruptions through the
	// logger's Fatalf, which exits the process.
	ssts, err := filepath.Glob(filepath.Join(kv.(*Pebble).dbPath, "*.sst"))
	require.NoError(t, err)
	require.Len(t, ssts, 2)
	require.NoError(t, os.Chmod(ssts[1], 0))
	t.Cleanup(func() { _ = os.Chmod(ssts[1], 0600) })
	if f, err := os.Open(ssts[1]); err == nil {
		assert.NoError(t, f.Close())
		t.Skip("the sstable is still readable, as when running as root")
	}
	return kv
}

// newKVWithUnreadableValueBlocks returns a store with the keys "a", "b" and
// "c" in an sstable whose value blocks cannot be read: the value of "a" sits
// with its key, and the others in the value blocks. Pebble only moves to the
// value blocks the values of the keys that share the prefix of the previous
// key: the sstable is written with a comparer that takes no key prefix, under
// the name of the default one, and without bloom filters, which index the
// prefixes.
func newKVWithUnreadableValueBlocks(t *testing.T) KV {
	t.Helper()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, constant.DefaultNamespace, "shard-1")
	require.NoError(t, createMarker(dbPath, compare.EncoderNatural.Name()))
	comparer := *pebble.DefaultComparer
	comparer.Split = func([]byte) int { return 0 }
	db, err := pebble.Open(dbPath, &pebble.Options{
		Comparer:           &comparer,
		DisableWAL:         true,
		FormatMajorVersion: pebble.FormatVirtualSSTables,
	})
	require.NoError(t, err)
	for _, key := range []string{"a", "b", "c"} {
		require.NoError(t, db.Set(compare.EncoderNatural.Encode(key), []byte("value-"+key), pebble.NoSync))
	}
	require.NoError(t, db.Flush())
	require.NoError(t, db.Close())

	ssts, err := filepath.Glob(filepath.Join(dbPath, "*.sst"))
	require.NoError(t, err)
	require.Len(t, ssts, 1)
	start, end := valueBlocksRange(t, ssts[0])
	factory := newFactoryWithFaults(t, dataDir, func(op errorfs.Op) bool {
		return op.Kind == errorfs.OpFileReadAt && op.Path == ssts[0] && op.Offset >= start && op.Offset < end
	})
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	require.Equal(t, dbPath, kv.(*Pebble).dbPath)
	t.Cleanup(func() { assert.NoError(t, kv.Close()) })
	return kv
}

// closeFaultFS passes the Close of the files and directories that it opens to
// injector, as errorfs.OpFileClose: errorfs injects no close errors. A Close
// that fails leaves the file open.
type closeFaultFS struct {
	vfs.FS
	injector errorfs.Injector
}

func (fs closeFaultFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := fs.FS.Open(name, opts...)
	if err != nil {
		return nil, err
	}
	return closeFaultFile{File: f, path: name, injector: fs.injector}, nil
}

func (fs closeFaultFS) OpenDir(name string) (vfs.File, error) {
	f, err := fs.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return closeFaultFile{File: f, path: name, injector: fs.injector}, nil
}

type closeFaultFile struct {
	vfs.File
	path     string
	injector errorfs.Injector
}

func (f closeFaultFile) Close() error {
	if err := f.injector.MaybeError(errorfs.Op{Kind: errorfs.OpFileClose, Path: f.path}); err != nil {
		return err
	}
	return f.File.Close()
}

// newClosedDb creates the database of the shard 1, with each key in its own
// sstable, and closes it. It returns the options of a factory that opens it.
func newClosedDb(t *testing.T, keySorting proto.KeySortingType, keys ...string) *FactoryOptions {
	t.Helper()
	options := NewFactoryOptionsForTest(t)
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, keySorting)
	require.NoError(t, err)
	for _, key := range keys {
		putAll(t, kv, key)
		require.NoError(t, kv.Flush())
	}
	require.NoError(t, kv.Close())
	require.NoError(t, factory.Close())
	return options
}

// openDescribed opens the database of the shard 1, and returns its key encoding
// and its keys, in their order, or the error that the open fails with.
func openDescribed(t *testing.T, options *FactoryOptions) string {
	t.Helper()
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	defer func() { assert.NoError(t, factory.Close()) }()
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_UNKNOWN)
	if err != nil {
		return err.Error()
	}
	defer func() { assert.NoError(t, kv.Close()) }()
	assert.NoDirExists(t, makeDbBackupPath(kv.(*Pebble).dbPath))
	return fmt.Sprint(kv.(*Pebble).keyEncoder.Name(), " ", scanAllKeys(t, kv, NoInternalKeys))
}

// addStaleBackup adds the backup that an earlier replacement of the database
// left, removed in part.
func addStaleBackup(t *testing.T, dbPath string) {
	t.Helper()
	backupPath := makeDbBackupPath(dbPath)
	require.NoError(t, os.Mkdir(backupPath, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(backupPath, "MANIFEST-000001"), []byte("stale"), 0o644))
}

// snapshotChunks returns the chunks of a snapshot of a database with the given
// keys.
func snapshotChunks(t *testing.T, keySorting proto.KeySortingType, keys ...string) []SnapshotChunk {
	t.Helper()
	factory, err := NewPebbleKVFactory(newClosedDb(t, keySorting, keys...))
	require.NoError(t, err)
	defer func() { assert.NoError(t, factory.Close()) }()
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, keySorting)
	require.NoError(t, err)
	defer func() { assert.NoError(t, kv.Close()) }()
	snapshot, err := kv.Snapshot()
	require.NoError(t, err)
	defer func() { assert.NoError(t, snapshot.Close()) }()

	var chunks []SnapshotChunk
	for ; snapshot.Valid(); snapshot.Next() {
		chunk, err := snapshot.Chunk()
		require.NoError(t, err)
		chunks = append(chunks, chunk)
	}
	return chunks
}

// installSnapshot installs a snapshot as the database of the shard 1, as a
// follower does. It keeps the chunks as they are: vfs.File.Write can change the
// content that it gets, as vfs.MemFS does in a race build.
func installSnapshot(pf *PebbleFactory, fs vfs.FS, chunks []SnapshotChunk) error {
	loader, err := newPebbleSnapshotLoader(pf, fs, constant.DefaultNamespace, 1)
	if err != nil {
		return err
	}
	defer loader.Close()
	for _, chunk := range chunks {
		content := slices.Clone(chunk.Content())
		if err = loader.AddChunk(chunk.Name(), chunk.Index(), chunk.TotalCount(), content); err != nil {
			return err
		}
	}
	return loader.Complete()
}

// fileByFileFS removes the files of a directory one by one, as a disk does, and
// each for good, where vfs.MemFS removes them at once, and has them back after
// a crash. A rename still needs the sync of its directory: a crash can keep the
// removals and lose the rename before them.
type fileByFileFS struct {
	vfs.FS
	mem *vfs.MemFS
}

func (fs fileByFileFS) RemoveAll(dir string) error {
	names, err := fs.List(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	for _, name := range names {
		err = errors.Join(err, fs.Remove(filepath.Join(dir, name)), syncDir(fs.mem, dir))
	}
	return errors.Join(err, fs.Remove(dir))
}

var errFailpoint = errors.New("failpoint")

// newKVWithFailpoint returns a store whose failpoint name fails with
// errFailpoint, along with its factory.
func newKVWithFailpoint(t *testing.T, name string) (*PebbleFactory, KV) {
	t.Helper()
	skipWithoutFailpoints(t)
	options := NewFactoryOptionsForTest(t)
	options.Failpoints = failpoint.New(map[string]func() error{
		name: func() error { return errFailpoint },
	})
	factory, err := NewPebbleKVFactory(options)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, factory.Close()) })
	kv, err := factory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_NATURAL)
	require.NoError(t, err)
	return factory.(*PebbleFactory), kv
}

func skipWithoutFailpoints(t *testing.T) {
	t.Helper()
	if !failpoint.Enabled {
		t.Skip("needs failpoints: disabled by the disable_trap tag")
	}
}
