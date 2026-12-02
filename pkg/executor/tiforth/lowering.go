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
	"encoding/json"
	"math/big"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/types"
)

// wireNode describes the physical binding. Rust validates that the selected
// overloads and operators accept it before TiDB delegates any execution.
type wireNode map[string]any

type lowerer struct {
	eval      expression.EvalContext
	sources   []base.PhysicalPlan
	inputs    [][]bool
	operators []string
}

// Lower extracts one physical fragment and the Go plans supplying its input.
func Lower(root base.PhysicalPlan, eval expression.EvalContext) (plan []byte, sources []base.PhysicalPlan, operators []string) {
	lower := lowerer{eval: eval}
	node := lower.node(root)
	if node == nil || node["op"] == "source" || len(lower.sources) > 2 {
		return nil, nil, nil
	}
	plan, err := json.Marshal(map[string]any{"root": node, "inputs": lower.inputs})
	if err != nil {
		return nil, nil, nil
	}
	return plan, lower.sources, lower.operators
}

func (l *lowerer) node(p base.PhysicalPlan) wireNode {
	nodes, inputs, operators := len(l.sources), len(l.inputs), len(l.operators)
	if node := l.operator(p); node != nil {
		l.operators = append(l.operators, node["op"].(string))
		return node
	}
	l.sources, l.inputs, l.operators = l.sources[:nodes], l.inputs[:inputs], l.operators[:operators]
	fields := p.Schema().Columns
	nullable := make([]bool, len(fields))
	for i, field := range fields {
		ft := field.GetType(l.eval)
		if !signedInt(ft) {
			return nil
		}
		nullable[i] = !mysql.HasNotNullFlag(ft.GetFlag())
	}
	l.sources = append(l.sources, p)
	l.inputs = append(l.inputs, nullable)
	return wireNode{"op": "source", "slot": nodes}
}

func signedInt(ft *types.FieldType) bool {
	if mysql.HasUnsignedFlag(ft.GetFlag()) {
		return false
	}
	switch ft.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		return true
	}
	return false
}

func (l *lowerer) operator(p base.PhysicalPlan) wireNode {
	for _, col := range p.Schema().Columns {
		if !signedInt(col.GetType(l.eval)) {
			return nil
		}
	}
	var node wireNode
	switch p := p.(type) {
	case *physicalop.PhysicalSelection:
		tests := l.exprs(p.Conditions)
		if tests != nil && len(tests) > 0 {
			node = wireNode{"op": "filter", "tests": tests}
		}
	case *physicalop.PhysicalProjection:
		exprs := l.exprs(p.Exprs)
		if exprs != nil && !p.CalculateNoDelay {
			node = wireNode{"op": "project", "expressions": exprs}
		}
	case *physicalop.PhysicalTopN:
		if len(p.PartitionBy) == 0 && p.PrefixCol == nil {
			node = order(p.ByItems, p.Offset, &p.Count, p)
		}
	case *physicalop.PhysicalSort:
		if !p.IsPartialSort {
			node = order(p.ByItems, 0, nil, p)
		}
	case *physicalop.PhysicalHashAgg:
		node = l.aggregate(p)
	case *physicalop.PhysicalHashJoin:
		return l.join(p)
	}
	if node != nil && len(p.Children()) == 1 {
		if input := l.node(p.Children()[0]); input != nil {
			node["input"] = input
			return node
		}
	}
	return nil
}

func order(items []*util.ByItems, offset uint64, count *uint64, p base.PhysicalPlan) wireNode {
	keys := make([]wireNode, 0, len(items))
	for _, item := range items {
		col, ok := item.Expr.(*expression.Column)
		if !ok {
			return nil
		}
		keys = append(keys, wireNode{"slot": col.Index, "desc": item.Desc})
	}
	output := make([]int, p.Schema().Len())
	child := p.Children()[0].Schema()
	for i, col := range p.Schema().Columns {
		output[i] = child.ColumnIndex(col)
		if output[i] < 0 {
			return nil
		}
	}
	return wireNode{"op": "order", "keys": keys, "offset": offset, "count": count, "output": output}
}

func (l *lowerer) exprs(exprs []expression.Expression) []wireNode {
	nodes := make([]wireNode, len(exprs))
	for i, expr := range exprs {
		nodes[i] = l.expr(expr)
		if nodes[i] == nil {
			return nil
		}
	}
	return nodes
}

func (l *lowerer) expr(expr expression.Expression) wireNode {
	switch expr := expr.(type) {
	case *expression.Column:
		if signedInt(expr.GetType(l.eval)) {
			return wireNode{"op": "column", "slot": expr.Index}
		}
	case *expression.Constant:
		if expr.ParamMarker != nil || expr.DeferredExpr != nil {
			return nil
		}
		switch expr.Value.Kind() {
		case types.KindInt64:
			if signedInt(expr.GetType(l.eval)) {
				return wireNode{"op": "int", "value": expr.Value.GetInt64()}
			}
		case types.KindNull:
			return wireNode{"op": "null"}
		}
	case *expression.ScalarFunction:
		if expr.FuncName.L == ast.Plus || expr.FuncName.L == ast.Mul {
			if _, _, safe := l.integerRange(expr); !safe {
				return nil
			}
		}
		if signedInt(expr.GetType(l.eval)) {
			args := l.exprs(expr.GetArgs())
			if args != nil {
				return wireNode{"op": "call", "name": expr.FuncName.L, "args": args}
			}
		}
	}
	return nil
}

// The demo lacks a bridge for expression-specific overflow diagnostics.
// Delegate arithmetic only when declared input ranges prove it cannot overflow.
func (l *lowerer) integerRange(expr expression.Expression) (min, max *big.Int, safe bool) {
	if !signedInt(expr.GetType(l.eval)) {
		return nil, nil, false
	}
	switch expr := expr.(type) {
	case *expression.Constant:
		if expr.ParamMarker != nil || expr.DeferredExpr != nil || expr.Value.Kind() != types.KindInt64 {
			return nil, nil, false
		}
		value := big.NewInt(expr.Value.GetInt64())
		return value, value, true
	case *expression.Column:
		var width uint
		switch expr.GetType(l.eval).GetType() {
		case mysql.TypeTiny:
			width = 8
		case mysql.TypeShort:
			width = 16
		case mysql.TypeInt24:
			width = 24
		case mysql.TypeLong:
			width = 32
		case mysql.TypeLonglong:
			width = 64
		}
		limit := new(big.Int).Lsh(big.NewInt(1), width-1)
		return new(big.Int).Neg(limit), new(big.Int).Sub(limit, big.NewInt(1)), true
	case *expression.ScalarFunction:
		args := expr.GetArgs()
		if len(args) != 2 || (expr.FuncName.L != ast.Plus && expr.FuncName.L != ast.Mul) {
			return nil, nil, false
		}
		leftMin, leftMax, leftSafe := l.integerRange(args[0])
		rightMin, rightMax, rightSafe := l.integerRange(args[1])
		if !leftSafe || !rightSafe {
			return nil, nil, false
		}
		if expr.FuncName.L == ast.Plus {
			min = new(big.Int).Add(leftMin, rightMin)
			max = new(big.Int).Add(leftMax, rightMax)
		} else {
			min = new(big.Int).Mul(leftMin, rightMin)
			max = min
			for _, pair := range [][2]*big.Int{{leftMax, rightMin}, {leftMin, rightMax}, {leftMax, rightMax}} {
				value := new(big.Int).Mul(pair[0], pair[1])
				if value.Cmp(min) < 0 {
					min = value
				}
				if value.Cmp(max) > 0 {
					max = value
				}
			}
		}
		return min, max, min.IsInt64() && max.IsInt64()
	}
	return nil, nil, false
}

func (l *lowerer) aggregate(p *physicalop.PhysicalHashAgg) wireNode {
	groups := make([]int, len(p.GroupByItems))
	for i, g := range p.GroupByItems {
		c, ok := g.(*expression.Column)
		if !ok {
			return nil
		}
		groups[i] = c.Index
	}
	calls := make([]wireNode, len(p.AggFuncs))
	for i, call := range p.AggFuncs {
		if len(call.OrderByItems) != 0 || call.GroupingID != 0 {
			return nil
		}
		switch call.Name {
		case ast.AggFuncFirstRow:
			if len(call.Args) != 1 {
				return nil
			}
			c, ok := call.Args[0].(*expression.Column)
			if !ok {
				return nil
			}
			calls[i] = wireNode{"mode": "complete", "group": c.Index}
		case ast.AggFuncCount:
			args := make([]int, 0, len(call.Args))
			null := false
			for _, arg := range call.Args {
				switch arg := arg.(type) {
				case *expression.Column:
					args = append(args, arg.Index)
				case *expression.Constant:
					if arg.DeferredExpr != nil || arg.ParamMarker != nil || call.HasDistinct || len(call.Args) != 1 {
						return nil
					}
					null = arg.Value.IsNull()
				default:
					return nil
				}
			}
			var mode string
			switch call.Mode {
			case aggregation.CompleteMode:
				mode = "complete"
			case aggregation.Partial1Mode:
				mode = "partial"
			case aggregation.FinalMode:
				mode = "final"
			default:
				return nil
			}
			calls[i] = wireNode{"mode": mode, "args": args, "distinct": call.HasDistinct, "null": null}
		default:
			return nil
		}
	}
	return wireNode{"op": "aggregate", "groups": groups, "calls": calls}
}

func (l *lowerer) join(p *physicalop.PhysicalHashJoin) wireNode {
	if len(p.LeftConditions)+len(p.RightConditions)+len(p.NAEqualConditions) != 0 {
		return nil
	}
	for _, value := range p.DefaultValues {
		if !value.IsNull() {
			return nil
		}
	}
	if len(p.LeftJoinKeys) == 0 || len(p.LeftJoinKeys) != len(p.RightJoinKeys) {
		return nil
	}
	keys := make([][2]int, len(p.LeftJoinKeys))
	for i, left := range p.LeftJoinKeys {
		if i < len(p.IsNullEQ) && p.IsNullEQ[i] {
			return nil
		}
		keys[i] = [2]int{left.Index, p.RightJoinKeys[i].Index}
	}
	var mode string
	switch p.JoinType {
	case base.InnerJoin:
		mode = "inner"
	case base.LeftOuterJoin:
		mode = "left"
	default:
		return nil
	}
	tests := l.exprs(p.OtherConditions)
	if tests == nil {
		return nil
	}
	leftPlan, rightPlan := p.Children()[0], p.Children()[1]
	leftSchema, rightSchema := leftPlan.Schema(), rightPlan.Schema()
	output := make([]int, len(p.Schema().Columns))
	for i, col := range p.Schema().Columns {
		slot := leftSchema.ColumnIndex(col)
		if slot < 0 {
			slot = rightSchema.ColumnIndex(col)
			if slot < 0 {
				return nil
			}
			slot += leftSchema.Len()
		}
		output[i] = slot
	}
	left, right := l.node(leftPlan), l.node(rightPlan)
	if left == nil || right == nil {
		return nil
	}
	buildLeft := mode == "inner" && ((p.InnerChildIdx == 0) != p.UseOuterToBuild)
	return wireNode{
		"op": "join", "left": left, "right": right, "keys": keys, "output": output,
		"mode": mode, "build_left": buildLeft, "tests": tests,
	}
}
