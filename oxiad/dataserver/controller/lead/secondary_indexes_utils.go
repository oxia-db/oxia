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
	"strings"

	"github.com/oxia-db/oxia/oxiad/dataserver/database"
	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"
)

func isEntryOfKey(it kvstore.KeyIterator, searchKey string) bool {
	if !it.Valid() {
		return false
	}
	rest, found := strings.CutPrefix(it.Key(), searchKey)
	return found && !strings.Contains(rest, secondaryIdxSeparator)
}

func compareSecondaryKeys(db database.DB, indexPrefix string, a string, b string) int {
	switch {
	case a == b:
		return 0
	case strings.HasPrefix(b, a):
		return -1
	case strings.HasPrefix(a, b):
		return 1
	}
	return db.CompareKeys(indexPrefix+a+secondaryIdxSeparator, indexPrefix+b+secondaryIdxSeparator)
}
