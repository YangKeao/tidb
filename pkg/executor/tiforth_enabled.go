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

package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/tiforth"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
)

func init() {
	if os.Getenv("TIDB_ENABLE_TIFORTH") == "1" {
		buildTiForthDemo = (*executorBuilder).buildTiForth
	}
}

func (b *executorBuilder) buildTiForth(p base.Plan) exec.Executor {
	if b.inUpdateStmt || b.inInsertStmt || b.inDeleteStmt || b.hasLock || b.forDataReaderBuilder {
		return nil
	}
	vars := b.sctx.GetSessionVars()
	if !vars.StmtCtx.InSelectStmt || !vars.StmtCtx.IsReadOnly {
		return nil
	}
	physical, ok := p.(base.PhysicalPlan)
	if !ok {
		return nil
	}
	plan, sources, operators := tiforth.Lower(physical, b.sctx.GetExprCtx().GetEvalCtx())
	if plan == nil {
		return nil
	}
	fragment, err := tiforth.Prepare(plan, p.ID())
	if err != nil {
		b.err = err
		return nil
	}
	if fragment == nil {
		return nil
	}
	children := make([]exec.Executor, len(sources))
	for i, source := range sources {
		children[i] = b.build(source)
		if b.err != nil {
			_ = fragment.Close()
			return nil
		}
	}
	return &tiForthExec{
		BaseExecutorV2: exec.NewBaseExecutorV2(vars, physical.Schema(), p.ID(), children...),
		fragment:       fragment,
		plan:           plan,
		stmt:           vars.StmtCtx,
		operators:      strings.Join(operators, "+"),
	}
}

type tiForthExec struct {
	exec.BaseExecutorV2
	mu           sync.Mutex
	run          atomic.Pointer[tiForthRun]
	fragment     *tiforth.Fragment
	plan         []byte
	stmt         *stmtctx.StatementContext
	operators    string
	sources      []*chunk.Chunk
	inputs       []tiforth.Input
	pending      *tiforth.Page
	stats        tiForthStats
	childrenOpen bool
}

type tiForthRun struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func (e *tiForthExec) Open(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fragment == nil { // An executor may be opened again under a native parent.
		f, err := tiforth.Prepare(e.plan, e.ID())
		if err != nil {
			return err
		}
		if f == nil {
			return errors.New("previously bound TiForth plan became unsupported")
		}
		e.fragment = f
	}
	ctx, cancel := context.WithCancel(ctx)
	e.run.Store(&tiForthRun{ctx, cancel})
	e.stats = tiForthStats{operators: e.operators}
	e.fragment.Attach(e.stmt.MemTracker)
	e.childrenOpen = true
	if err := e.BaseExecutorV2.Open(ctx); err != nil {
		return err
	}
	children := e.AllChildren()
	e.sources = make([]*chunk.Chunk, len(children))
	e.inputs = make([]tiforth.Input, len(children))
	for i, child := range children {
		e.sources[i] = exec.NewFirstChunk(child)
	}
	return nil
}

func (e *tiForthExec) Next(ctx context.Context, out *chunk.Chunk) error {
	out.Reset()
	e.mu.Lock()
	defer e.mu.Unlock()
	run := e.run.Load()
	if run == nil {
		return context.Canceled
	}
	stopContext := context.AfterFunc(ctx, run.cancel)
	defer stopContext()
	stopNative := context.AfterFunc(run.ctx, e.fragment.Cancel)
	defer stopNative()
	return e.next(run.ctx, out)
}

func (e *tiForthExec) next(ctx context.Context, out *chunk.Chunk) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.pending != nil {
			start := time.Now()
			if e.pending.Append(out) {
				e.pending.Close()
				e.pending = nil
			}
			e.stats.convert += time.Since(start)
			if out.NumRows() != 0 {
				e.stats.rowsOut += int64(out.NumRows())
				return nil
			}
		}
		e.stats.started = true
		start := time.Now()
		port, page, done, err := e.fragment.Step()
		e.stats.native += time.Since(start)
		if err != nil || done {
			return err
		}
		if page != nil {
			e.pending = page
			continue
		}
		input := e.sources[port]
		start = time.Now()
		err = exec.Next(ctx, e.AllChildren()[port], input)
		e.stats.source += time.Since(start)
		if err != nil {
			return err
		}
		if input.NumRows() == 0 {
			if err := e.fragment.FinishInput(port); err != nil {
				return err
			}
			continue
		}
		e.stats.rowsIn += int64(input.NumRows())
		start = time.Now()
		if err := e.fragment.Push(port, &e.inputs[port], input); err != nil {
			return err
		}
		e.stats.convert += time.Since(start)
	}
}

func (e *tiForthExec) Close() error {
	if run := e.run.Load(); run != nil {
		run.cancel()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.run.Store(nil)
	if e.pending != nil {
		e.pending.Close()
		e.pending = nil
	}
	var nativeErr, childErr error
	if e.fragment != nil {
		nativeErr = e.fragment.Close()
		e.fragment = nil
	}
	if e.childrenOpen {
		childErr = e.BaseExecutorV2.Close()
		e.childrenOpen = false
	}
	if e.stats.started && e.stmt.RuntimeStatsColl != nil {
		e.stmt.RuntimeStatsColl.RegisterStats(e.ID(), e.stats.Clone())
	}
	e.stats = tiForthStats{}
	e.sources, e.inputs = nil, nil
	return errors.Join(nativeErr, childErr)
}

type tiForthStats struct {
	operators               string
	started                 bool
	rowsIn, rowsOut         int64
	source, convert, native time.Duration
}

func (s *tiForthStats) String() string {
	return fmt.Sprintf("tiforth:{ops:%s, rows_in:%d, rows_out:%d, source:%s, convert:%s, step:%s}",
		s.operators, s.rowsIn, s.rowsOut, s.source, s.convert, s.native)
}

func (s *tiForthStats) Merge(other execdetails.RuntimeStats) {
	o := other.(*tiForthStats)
	s.rowsIn += o.rowsIn
	s.rowsOut += o.rowsOut
	s.source += o.source
	s.convert += o.convert
	s.native += o.native
}

func (s *tiForthStats) Clone() execdetails.RuntimeStats {
	copy := *s
	return &copy
}

func (*tiForthStats) Tp() int { return 9001 }
