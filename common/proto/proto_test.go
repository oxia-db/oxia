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

package proto

import (
	"encoding/hex"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var appendRequest = &Append{
	Term: 1,
	Entry: &LogEntry{
		Term:      1,
		Offset:    128,
		Value:     make([]byte, 1024),
		Timestamp: uint64(time.Now().UnixNano()),
	},
	CommitOffset: 128,
}

func Benchmark_ProtoMarshall(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, err := proto.Marshal(appendRequest)
		assert.NoError(b, err)
	}
}

func Benchmark_VTProtoMarshall(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, err := appendRequest.MarshalVT()
		assert.NoError(b, err)
	}
}

func Benchmark_VTProtoMarshall_WithBuffer(b *testing.B) {
	buf := make([]byte, appendRequest.SizeVT())
	for i := 0; i < b.N; i++ {
		_, err := appendRequest.MarshalToSizedBufferVT(buf)
		assert.NoError(b, err)
	}
}

var updateGolden = flag.Bool("update", false, "write testdata/stored_messages.golden from the messages")

const goldenHeader = `# The messages that a data server keeps in its log and its database, encoded
# by the Go code, which the Rust port of common/proto reads to check that it
# decodes them, and encodes them to the same bytes (crates/oxia-proto).
# Written by TestStoredMessagesGolden:
#
#   go test ./common/proto -run TestStoredMessagesGolden -update
#
# Columns: message, case, encoding in hex ("-" for no bytes).

`

// TestStoredMessagesGolden checks the encodings of the messages that a data
// server keeps against the committed file that the Rust port is tested with, so
// that the file can't drift from what the Go code does.
func TestStoredMessagesGolden(t *testing.T) {
	var b strings.Builder
	b.WriteString(goldenHeader)
	for _, c := range storedMessages(t) {
		encoded, err := c.message.MarshalVT()
		require.NoError(t, err)
		column := "-"
		if len(encoded) > 0 {
			column = hex.EncodeToString(encoded)
		}
		fmt.Fprintln(&b, c.message.ProtoReflect().Descriptor().FullName(), c.name, column)
	}

	path := filepath.Join("testdata", "stored_messages.golden")
	if *updateGolden {
		require.NoError(t, os.WriteFile(path, []byte(b.String()), 0o600))
	}
	golden, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, string(golden), b.String(), "regenerate with -update")
}

type goldenMessage interface {
	MarshalVT() ([]byte, error)
	ProtoReflect() protoreflect.Message
}

type goldenCase struct {
	name    string
	message goldenMessage
}

// storedMessages are the cases of the golden file: each message that a data
// server writes to its log or its database, with the encodings that are easy to
// get wrong: a zero in an optional field, which is still written; no oneof arm,
// or an empty one; negative numbers; and strings that aren't UTF-8, which the
// Go code neither checks nor rejects.
func storedMessages(t *testing.T) []goldenCase {
	t.Helper()
	secondaryIndexes := []*SecondaryIndex{
		{IndexName: "by-owner", SecondaryKey: "alice"},
		{IndexName: "by-owner", SecondaryKey: "\xff\xfe"},
	}
	fullEntry := &StorageEntry{
		Value:                 []byte("value"),
		VersionId:             7,
		ModificationsCount:    3,
		CreationTimestamp:     1_700_000_000_000,
		ModificationTimestamp: 1_700_000_000_001,
		SessionId:             proto.Int64(42),
		ClientIdentity:        proto.String("client-1"),
		PartitionKey:          proto.String("partition"),
		SecondaryIndexes:      secondaryIndexes,
	}
	encodedEntry, err := fullEntry.MarshalVT()
	require.NoError(t, err)
	// Field 100, a varint, which no version of StorageEntry has: Go keeps it
	// and writes it back
	withUnknownField := &StorageEntry{}
	require.NoError(t, withUnknownField.UnmarshalVT(append(encodedEntry, 0xa0, 0x06, 0x01)))

	control := func(request isControlRequest_Value) *LogEntryValue {
		return &LogEntryValue{Value: &LogEntryValue_ControlRequest{ControlRequest: &ControlRequest{Value: request}}}
	}

	return []goldenCase{
		{"empty", &StorageEntry{}},
		{"full", fullEntry},
		{"optional-zero", &StorageEntry{
			SessionId:      proto.Int64(0),
			ClientIdentity: proto.String(""),
			PartitionKey:   proto.String(""),
		}},
		{"negative", &StorageEntry{VersionId: -1, ModificationsCount: math.MinInt64}},
		{"max", &StorageEntry{
			VersionId:             math.MaxInt64,
			CreationTimestamp:     math.MaxUint64,
			ModificationTimestamp: math.MaxUint64,
		}},
		{"non-utf8", &StorageEntry{
			Value:            []byte{0xff},
			ClientIdentity:   proto.String("\xff"),
			PartitionKey:     proto.String("\xc3\x28"),
			SecondaryIndexes: []*SecondaryIndex{{IndexName: "\xff", SecondaryKey: "\xfe"}},
		}},
		{"unknown-field", withUnknownField},

		{"empty", &SessionMetadata{}},
		{"full", &SessionMetadata{TimeoutMs: 30_000, Identity: "client-1"}},

		{"confirmation", &NotificationBatch{Shard: 1, Offset: 5}},
		{"entries", &NotificationBatch{
			Shard:     2,
			Offset:    1024,
			Timestamp: 1_700_000_000_000,
			Notifications: []*NotificationEntry{
				{Key: proto.String(""), Value: &Notification{Type: NotificationType_KEY_CREATED, VersionId: proto.Int64(0)}},
				{Key: proto.String("a"), Value: &Notification{Type: NotificationType_KEY_MODIFIED, VersionId: proto.Int64(3)}},
				{Key: proto.String("b"), Value: &Notification{Type: NotificationType_KEY_DELETED}},
				{Key: proto.String("c"), Value: &Notification{
					Type:         NotificationType_KEY_RANGE_DELETED,
					KeyRangeLast: proto.String("d"),
				}},
				{Key: proto.String("\xff"), Value: &Notification{}},
				{Key: proto.String("\xff\xff")},
			},
		}},

		{"empty", &LogEntry{}},
		{"full", &LogEntry{Term: 3, Offset: 1024, Value: []byte("value"), Timestamp: 1_700_000_000_000}},
		{"negative", &LogEntry{Term: -1, Offset: -1}},

		{"empty", &LogEntryValue{}},
		{"requests", &LogEntryValue{Value: &LogEntryValue_Requests{Requests: &WriteRequests{Writes: []*WriteRequest{
			{
				Shard: proto.Int64(0),
				Puts: []*PutRequest{
					{
						Key:                        "a",
						Value:                      []byte("1"),
						ExpectedVersionId:          proto.Int64(-1),
						SessionId:                  proto.Int64(5),
						ClientIdentity:             proto.String("client-1"),
						PartitionKey:               proto.String("p"),
						SequenceKeyDelta:           []uint64{1, 2, math.MaxUint64},
						SecondaryIndexes:           secondaryIndexes,
						OverrideVersionId:          proto.Int64(0),
						OverrideModificationsCount: proto.Int64(0),
					},
					{Key: "\xff\xfe", OpIndex: 3},
				},
				Deletes: []*DeleteRequest{
					{Key: "b", ExpectedVersionId: proto.Int64(0), PartitionKey: proto.String(""), OpIndex: 1},
				},
				DeleteRanges: []*DeleteRangeRequest{{StartInclusive: "c", EndExclusive: "\xff", OpIndex: 2}},
			},
			{},
		}}}}},
		{"requests-empty", &LogEntryValue{Value: &LogEntryValue_Requests{Requests: &WriteRequests{}}}},
		{"feature-enable", control(&ControlRequest_FeatureEnable{FeatureEnable: &FeatureEnableRequest{
			Features: []Feature{Feature_FEATURE_DB_CHECKSUM, Feature_FEATURE_RANGE_END_INCLUSIVE},
		}})},
		{"record-checksum", control(&ControlRequest_RecordChecksum{RecordChecksum: &RecordChecksumRequest{}})},
		{"split-filter", control(&ControlRequest_SplitFilter{SplitFilter: &SplitFilterRequest{MaxRecords: 100}})},
	}
}
