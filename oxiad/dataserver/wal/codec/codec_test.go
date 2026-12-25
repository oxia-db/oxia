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

package codec

import (
	"encoding/binary"
	"errors"
	"flag"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oxia-db/oxia/oxiad/common/vfs"
)

func TestCodec_GetOrCreate(t *testing.T) {
	baseDir := os.TempDir()
	nonExistFileName := "0"
	v1FileName := "1"
	v2FileName := "2"
	_, err := os.Create(path.Join(baseDir, v1FileName+v1.GetTxnExtension()))
	assert.NoError(t, err)
	_, err = os.Create(path.Join(baseDir, v2FileName+v2.GetTxnExtension()))
	assert.NoError(t, err)

	codec, exist, err := GetOrCreate(vfs.OSFS{}, path.Join(baseDir, nonExistFileName))
	assert.NoError(t, err)
	assert.EqualValues(t, v2, codec)
	assert.EqualValues(t, false, exist)

	codec, exist, err = GetOrCreate(vfs.OSFS{}, path.Join(baseDir, v1FileName))
	assert.NoError(t, err)
	assert.EqualValues(t, v1, codec)
	assert.EqualValues(t, true, exist)

	codec, exist, err = GetOrCreate(vfs.OSFS{}, path.Join(baseDir, v2FileName))
	assert.NoError(t, err)
	assert.EqualValues(t, v2, codec)
	assert.EqualValues(t, true, exist)
}

func TestGetOrCreateReturnsStatError(t *testing.T) {
	file := path.Join(t.TempDir(), "file")
	assert.NoError(t, os.WriteFile(file, nil, 0o600))

	// Stat fails with ENOTDIR, not with a missing file
	codec, exist, err := GetOrCreate(vfs.OSFS{}, path.Join(file, "0"))
	assert.Error(t, err)
	assert.False(t, errors.Is(err, os.ErrNotExist))
	assert.Nil(t, codec)
	assert.False(t, exist)
}

// The WAL reader decodes the payload zero-copy, so the payload must not alias
// the buffer it was read from: that buffer is a segment's mmap, which gets
// unmapped.
func TestCodec_ReadRecordCopiesPayload(t *testing.T) {
	for name, codec := range map[string]Codec{"v1": v1, "v2": v2} {
		t.Run(name, func(t *testing.T) {
			buf := make([]byte, 100)
			payload := []byte{1, 2, 3}
			codec.WriteRecord(buf, 0, 0, payload)

			readPayload, _, _, err := codec.ReadRecordWithValidation(buf, 0)
			assert.NoError(t, err)

			clear(buf)
			assert.EqualValues(t, payload, readPayload)
		})
	}
}

var updateGolden = flag.Bool("update", false, "write the segments and indexes of testdata from the codecs")

// The sizes of the payloads of the golden segments: around the lengths at
// which a CRC implementation changes how it folds the bytes.
var goldenPayloadSizes = []int{1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4096}

// The CRC that the first record of a golden segment chains after. As in any
// segment but the first of a log, it isn't zero.
const goldenPreviousCrc uint32 = 0x0a1b2c3d

// TestCodecGolden checks a segment and its index, as each codec writes them,
// against the committed files that the Rust port is tested with
// (crates/oxia-dataserver), so that the files can't drift from what the Go
// code does. Regenerate them with:
//
//	go test ./oxiad/dataserver/wal/codec -run TestCodecGolden -update
func TestCodecGolden(t *testing.T) {
	for _, c := range SupportedCodecs {
		t.Run(c.GetTxnExtension(), func(t *testing.T) {
			// The records, then the zeros of a segment that isn't full
			size := c.GetHeaderSize()
			for _, payloadSize := range goldenPayloadSizes {
				size += c.GetHeaderSize() + uint32(payloadSize)
			}
			segment := make([]byte, size)
			var index []byte
			offset, previousCrc := uint32(0), goldenPreviousCrc
			for i, payloadSize := range goldenPayloadSizes {
				index = binary.BigEndian.AppendUint32(index, offset)
				var recordSize uint32
				recordSize, previousCrc = c.WriteRecord(segment, offset, previousCrc, goldenPayload(i, payloadSize))
				offset += recordSize
			}

			indexPath := filepath.Join(t.TempDir(), "0"+c.GetIdxExtension())
			require.NoError(t, c.WriteIndex(vfs.OSFS{}, indexPath, index))
			indexFile, err := os.ReadFile(indexPath)
			require.NoError(t, err)

			checkGolden(t, "0"+c.GetTxnExtension(), segment)
			checkGolden(t, "0"+c.GetIdxExtension(), indexFile)
		})
	}
}

// goldenPayload is the payload of the i-th record of a golden segment.
func goldenPayload(i, size int) []byte {
	payload := make([]byte, size)
	for j := range payload {
		payload[j] = byte((i*31 + j) % 251)
	}
	return payload
}

// checkGolden checks bytes against a file of testdata, after writing them to
// it with -update.
func checkGolden(t *testing.T, name string, actual []byte) {
	t.Helper()
	p := filepath.Join("testdata", name)
	if *updateGolden {
		require.NoError(t, os.WriteFile(p, actual, 0o600))
	}
	golden, err := os.ReadFile(p)
	require.NoError(t, err)
	assert.Equal(t, golden, actual, "regenerate with -update")
}
