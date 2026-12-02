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

// Package tiforth implements the experimental cgo bridge to TiForth.
package tiforth

/*
#cgo linux LDFLAGS: -ltiforth_go_cabi -ldl -lpthread -lm
#include "tiforth_go_cabi.h"
extern int32_t tfGoReserveMemory(uintptr_t, int64_t);
*/
import "C"

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/cgo"
	"sync"
	"unsafe"

	"github.com/pingcap/tidb/pkg/util/memory"
)

//export tfGoReserveMemory
func tfGoReserveMemory(handle C.uintptr_t, bytes C.int64_t) C.int32_t {
	reservation := cgo.Handle(handle).Value().(*reservation)
	if reservation.reserve(int64(bytes)) {
		return C.TF_OK
	}
	return C.TF_MEMORY_EXCEEDED
}

type native struct {
	mu       sync.RWMutex // a cancellation may run concurrently with a step
	ptr      *C.TfFragment
	handle   cgo.Handle
	mem      *reservation
	closeErr error
}

// Fragment owns the bound pipeline, the Go reservation, and any parked page.
// Calls are serial with the exception of Cancel.
type Fragment struct {
	native  *native
	cleanup runtime.Cleanup
}

// Prepare binds a plan. An unsupported plan returns a nil fragment.
func Prepare(plan []byte, planID int) (*Fragment, error) {
	mem := &reservation{tracker: memory.NewTracker(planID, -1)}
	state := &native{handle: cgo.NewHandle(mem), mem: mem}
	status := C.tf_fragment_create(
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(plan))), C.size_t(len(plan)),
		C.uintptr_t(state.handle), (C.TfReserve)(C.tfGoReserveMemory), &state.ptr,
	)
	if status != C.TF_OK {
		state.close()
		if mem.caught != nil {
			panic(mem.caught)
		}
		if status == C.TF_UNSUPPORTED {
			return nil, nil
		}
		return nil, fmt.Errorf("TiForth bind failed (%d)", status)
	}
	fragment := &Fragment{native: state}
	fragment.cleanup = runtime.AddCleanup(fragment, func(state *native) { state.close() }, state)
	return fragment, nil
}

// Attach charges native reservations to the statement tracker.
func (f *Fragment) Attach(parent *memory.Tracker) {
	if parent != nil {
		f.native.mem.tracker.AttachTo(parent)
	}
	runtime.KeepAlive(f)
}

// Cancel requests cancellation without waiting for the current native step.
func (f *Fragment) Cancel() {
	f.native.mu.RLock()
	defer f.native.mu.RUnlock()
	if f.native.ptr != nil {
		C.tf_fragment_cancel(f.native.ptr)
	}
	runtime.KeepAlive(f)
}

// Close drops the pipeline and refunds all remaining native reservations.
func (f *Fragment) Close() error {
	f.cleanup.Stop()
	return f.native.close()
}

func (n *native) close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.handle == 0 {
		return n.closeErr
	}
	if n.ptr != nil {
		var refund, live C.int64_t
		if status := C.tf_fragment_destroy(n.ptr, &refund, &live); status != C.TF_OK {
			n.closeErr = fmt.Errorf("TiForth destroy failed (%d)", status)
		} else if live != 0 || int64(refund) != n.mem.tracker.BytesConsumed() {
			n.closeErr = fmt.Errorf("TiForth destroy accounting mismatch: live=%d, refund=%d, tracker=%d",
				live, refund, n.mem.tracker.BytesConsumed())
		}
		n.ptr = nil
	}
	n.mem.tracker.Consume(-n.mem.tracker.BytesConsumed())
	n.mem.tracker.Detach()
	n.handle.Delete()
	n.handle = 0
	return n.closeErr
}

func (f *Fragment) check(status C.int32_t) error {
	defer runtime.KeepAlive(f)
	if status >= 0 {
		return nil
	}
	if caught := f.native.mem.caught; caught != nil {
		f.native.mem.caught = nil
		_ = f.Close() // drop Rust buffers before restoring the Go panic
		panic(caught)
	}
	var buffer [512]byte
	n := C.tf_fragment_error(f.native.ptr, (*C.char)(unsafe.Pointer(&buffer[0])), C.size_t(len(buffer)))
	if n != 0 {
		return fmt.Errorf("TiForth: %s", buffer[:int(n)])
	}
	return fmt.Errorf("TiForth execution failed (%d)", status)
}

// Step reports an input port, a page, or completion.
func (f *Fragment) Step() (input int, page *Page, done bool, err error) {
	var out *C.TfOwnedBatch
	var refund C.int64_t
	status := C.tf_fragment_step(f.native.ptr, &out, &refund)
	f.native.mem.tracker.Consume(-int64(refund))
	if err = f.check(status); err != nil {
		return
	}
	switch status {
	case C.TF_NEED_INPUT_0, C.TF_NEED_INPUT_1:
		return int(status - C.TF_NEED_INPUT_0), nil, false, nil
	case C.TF_HAS_OUTPUT:
		return 0, &Page{ptr: out}, false, nil
	case C.TF_FINISHED:
		return 0, nil, true, nil
	}
	return 0, nil, false, errors.New("invalid TiForth response")
}

// FinishInput marks the requested port as exhausted.
func (f *Fragment) FinishInput(port int) error {
	return f.check(C.tf_fragment_finish_input(f.native.ptr, C.uint32_t(port)))
}
