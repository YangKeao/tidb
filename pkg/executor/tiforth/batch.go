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

/*
#include "tiforth_go_cabi.h"
*/
import "C"

import (
	"runtime"
	"unsafe"

	"github.com/pingcap/tidb/pkg/util/chunk"
)

// Input marshals a Go chunk as borrowed pointer-free column arrays and
// pins them only during push. The Rust host imports them into owned Arrow.
type Input struct {
	columns []C.TfColumnView
	bitmaps [][]byte
	gather  [][]int64
}

// Push imports one Go chunk into host-owned Arrow storage.
func (f *Fragment) Push(port int, in *Input, ck *chunk.Chunk) error {
	var pin runtime.Pinner
	defer pin.Unpin()
	cols, rows := ck.NumCols(), ck.NumRows()
	if len(in.columns) != cols {
		in.columns = make([]C.TfColumnView, cols)
		in.bitmaps = make([][]byte, cols)
		in.gather = make([][]int64, cols)
	}
	for i := range cols {
		column := ck.Column(i)
		values := column.Int64s()
		sel := ck.Sel()
		if sel != nil {
			if cap(in.gather[i]) < rows {
				in.gather[i] = make([]int64, rows)
			}
			gathered := in.gather[i][:rows]
			for j, row := range sel {
				gathered[j] = values[row]
			}
			values = gathered
		}
		view := &in.columns[i]
		*view = C.TfColumnView{kind: C.TF_I64, data: unsafe.Pointer(unsafe.SliceData(values))}
		pin.Pin(view.data)
		{
			n := (rows + 7) / 8
			if cap(in.bitmaps[i]) < n {
				in.bitmaps[i] = make([]byte, n)
			}
			bitmap := in.bitmaps[i][:n]
			clear(bitmap)
			hasNull := false
			for row := range rows {
				physical := row
				if sel != nil {
					physical = sel[row]
				}
				if !column.IsNull(physical) {
					bitmap[row/8] |= 1 << (row % 8)
				} else {
					hasNull = true
				}
			}
			if hasNull {
				view.validity = (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(bitmap)))
				pin.Pin(view.validity)
			}
		}
	}
	first := unsafe.SliceData(in.columns)
	if first != nil {
		pin.Pin(first)
	}
	batch := C.TfBatch{rows: C.size_t(rows), cols: C.size_t(cols), columns: first}
	status := C.tf_fragment_push_input(f.native.ptr, C.uint32_t(port), &batch)
	// Unpublish transient pointer descriptors before returning to the host.
	clear(in.columns)
	return f.check(status)
}

// Page owns the native backing for its borrowed Arrow views.
type Page struct {
	ptr    *C.TfOwnedBatch
	offset int
}

// Close releases the output batch after its rows have been consumed.
func (p *Page) Close() {
	C.tf_batch_release(p.ptr)
	p.ptr = nil
}

// Append copies at most the current demand, preserving the remainder for Next.
func (p *Page) Append(output *chunk.Chunk) bool {
	view := C.tf_batch_view(p.ptr)
	rows := int(view.rows)
	last := min(rows, p.offset+output.RequiredRows())
	columns := unsafe.Slice(view.columns, int(view.cols))
	for i, column := range columns {
		var validity []byte
		if column.validity != nil {
			validity = unsafe.Slice((*byte)(unsafe.Pointer(column.validity)), (rows+int(column.validity_offset)+7)/8)
		}
		var ints []int64
		var bools []byte
		if column.kind == C.TF_I64 {
			ints = unsafe.Slice((*int64)(column.data), rows)
		} else {
			bools = unsafe.Slice((*byte)(column.data), (rows+int(column.data_offset)+7)/8)
		}
		for row := p.offset; row < last; row++ {
			if valid := row + int(column.validity_offset); validity != nil && validity[valid/8]&(1<<(valid%8)) == 0 {
				output.AppendNull(i)
			} else if ints != nil {
				output.AppendInt64(i, ints[row])
			} else {
				index := row + int(column.data_offset)
				output.AppendInt64(i, int64((bools[index/8]>>(index%8))&1))
			}
		}
	}
	if len(columns) == 0 {
		output.SetNumVirtualRows(last - p.offset)
	}
	p.offset = last
	return last == rows
}
