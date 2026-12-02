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

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

const projectPlan = `{"inputs":[[false,false]],"root":{"op":"project","expressions":[{"op":"column","slot":0},{"op":"column","slot":1}],"input":{"op":"source","slot":0}}}`

func newProject(t *testing.T, tracker *memory.Tracker) *Fragment {
	t.Helper()
	f, err := Prepare([]byte(projectPlan), 42)
	require.NoError(t, err)
	require.NotNil(t, f)
	f.Attach(tracker)
	t.Cleanup(func() { require.NoError(t, f.Close()) })
	port, page, done, err := f.Step()
	require.NoError(t, err)
	require.Equal(t, 0, port)
	require.Nil(t, page)
	require.False(t, done)
	return f
}

func inputChunk(n int) *chunk.Chunk {
	ft := types.NewFieldType(mysql.TypeLonglong)
	c := chunk.New([]*types.FieldType{ft, ft}, n, n)
	for i := range n {
		c.AppendInt64(0, int64(i))
		c.AppendInt64(1, -int64(i))
	}
	return c
}

func TestFragmentTrackerAndStreaming(t *testing.T) {
	tracker := memory.NewTracker(0, -1)
	f := newProject(t, tracker)
	next := inputChunk(2)
	next.SetSel([]int{1})
	require.NoError(t, f.Push(0, &Input{}, next))
	require.Positive(t, tracker.BytesConsumed())

	// The BP pipe delivers a page before the Go input reaches EOF.
	_, page, done, err := f.Step()
	require.NoError(t, err)
	require.NotNil(t, page)
	require.False(t, done)
	out := inputChunk(2)
	out.Reset()
	require.True(t, page.Append(out))
	require.Equal(t, int64(1), out.GetRow(0).GetInt64(0))
	require.Equal(t, int64(-1), out.GetRow(0).GetInt64(1))
	page.Close()

	_, page, done, err = f.Step()
	require.NoError(t, err)
	require.Nil(t, page)
	require.False(t, done)
	require.NoError(t, f.FinishInput(0))
	_, page, done, err = f.Step()
	require.NoError(t, err)
	require.Nil(t, page)
	require.True(t, done)
	require.NoError(t, f.Close())
	require.Zero(t, tracker.BytesConsumed())
}

func TestFragmentTrackerPanic(t *testing.T) {
	tracker := memory.NewTracker(0, 3<<20)
	killer := &sqlkiller.SQLKiller{}
	action := &memory.PanicOnExceed{Killer: killer}
	action.SetLogHook(func(uint64) {})
	tracker.SetActionOnExceed(action)
	f := newProject(t, tracker)

	// The first column fits the 2 MiB reservation. The second column
	// must ask Go for another reservation with a live Rust buffer.
	func() {
		defer func() {
			panicValue := recover()
			require.NotNil(t, panicValue)
			require.ErrorContains(t, fmt.Errorf("%v", panicValue), "exceeding the allowed memory limit")
		}()
		_ = f.Push(0, &Input{}, inputChunk(150000))
	}()
	require.GreaterOrEqual(t, tracker.MaxConsumed(), int64(4<<20))
	require.NoError(t, f.Close()) // checks actual Rust live bytes before refund
	require.Zero(t, tracker.BytesConsumed())
}

func TestFragmentRefundsUnusedReservation(t *testing.T) {
	tracker := memory.NewTracker(0, -1)
	f := newProject(t, tracker)
	require.NoError(t, f.Push(0, &Input{}, inputChunk(150000)))
	require.Equal(t, int64(4<<20), tracker.BytesConsumed())

	_, page, done, err := f.Step()
	require.NoError(t, err)
	require.NotNil(t, page)
	require.False(t, done)
	page.Close()

	_, page, done, err = f.Step()
	require.NoError(t, err)
	require.Nil(t, page)
	require.False(t, done)
	require.Equal(t, int64(2<<20), tracker.BytesConsumed())
	require.NoError(t, f.Close())
	require.Zero(t, tracker.BytesConsumed())
}
