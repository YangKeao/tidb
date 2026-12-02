// Copyright 2026 PingCAP, Inc.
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

//go:build tiforth && cgo

package tiforth

import "github.com/pingcap/tidb/pkg/util/memory"

// reservation is the Go owner of a native fragment's charges. All increases
// happen during a synchronous cgo call. Rust releases its buffers without
// calling Go and reuses the reservation until the fragment closes.
type reservation struct {
	tracker *memory.Tracker
	caught  any
}

func (r *reservation) reserve(bytes int64) (ok bool) {
	before := r.tracker.BytesConsumed()
	defer func() {
		if value := recover(); value != nil {
			// Consume accounts for the increase before invoking the action.
			// Only refund the increase observed on this serial child tracker.
			r.caught = value
			r.tracker.Consume(before - r.tracker.BytesConsumed())
		}
	}()
	r.tracker.Consume(bytes)
	return true
}
