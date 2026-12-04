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
	"fmt"
	"unicode/utf8"
)

// ValidateKeys returns an error when a put key, a delete key or a delete range
// bound of the request is not valid UTF-8.
func (x *WriteRequest) ValidateKeys() error {
	for _, put := range x.GetPuts() {
		if !utf8.ValidString(put.GetKey()) {
			return fmt.Errorf("put key is not valid UTF-8: %q", put.GetKey())
		}
	}
	for _, del := range x.GetDeletes() {
		if !utf8.ValidString(del.GetKey()) {
			return fmt.Errorf("delete key is not valid UTF-8: %q", del.GetKey())
		}
	}
	for _, dr := range x.GetDeleteRanges() {
		if !utf8.ValidString(dr.GetStartInclusive()) || !utf8.ValidString(dr.GetEndExclusive()) {
			return fmt.Errorf("delete range bound is not valid UTF-8: [%q, %q)", dr.GetStartInclusive(), dr.GetEndExclusive())
		}
	}
	return nil
}
