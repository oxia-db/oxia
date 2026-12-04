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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWriteRequestValidateKeys(t *testing.T) {
	invalid := "\xff\xffoxia/term"

	assert.NoError(t, (*WriteRequest)(nil).ValidateKeys())
	assert.NoError(t, (&WriteRequest{
		Puts:         []*PutRequest{{Key: "a/b"}, {Key: "键"}},
		Deletes:      []*DeleteRequest{{Key: "a"}},
		DeleteRanges: []*DeleteRangeRequest{{StartInclusive: "a", EndExclusive: "b"}},
	}).ValidateKeys())

	assert.Error(t, (&WriteRequest{Puts: []*PutRequest{{Key: invalid}}}).ValidateKeys())
	assert.Error(t, (&WriteRequest{Deletes: []*DeleteRequest{{Key: invalid}}}).ValidateKeys())
	assert.Error(t, (&WriteRequest{DeleteRanges: []*DeleteRangeRequest{{StartInclusive: invalid, EndExclusive: "b"}}}).ValidateKeys())
	assert.Error(t, (&WriteRequest{DeleteRanges: []*DeleteRangeRequest{{StartInclusive: "a", EndExclusive: invalid}}}).ValidateKeys())
}
