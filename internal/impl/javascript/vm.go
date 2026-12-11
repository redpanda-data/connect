// Copyright 2024 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package javascript

import (
	"context"
	"fmt"

	"github.com/dop251/goja"
	"github.com/dop251/goja_nodejs/console"

	"github.com/redpanda-data/benthos/v4/public/service"
)

type vmRunner struct {
	vm *goja.Runtime
	p  *goja.Program

	logger *service.Logger

	runBatch      service.MessageBatch
	targetMessage *service.Message
	targetIndex   int
}

func (j *javascriptProcessor) newVM() (*vmRunner, error) {
	vm := goja.New()

	j.requireRegistry.Enable(vm)
	console.Enable(vm)

	vr := &vmRunner{
		vm:     vm,
		logger: j.logger,
		p:      j.program,
	}

	for name, fc := range vmRunnerFunctionCtors {
		if err := setFunction(vr, name, fc.ctor(vr)); err != nil {
			return nil, err
		}
	}
	return vr, nil
}

// The namespace within all our function definitions
const fnCtxName = "benthos"

func setFunction(vr *vmRunner, name string, function jsFunction) error {
	var targetObj *goja.Object
	if targetObjValue := vr.vm.GlobalObject().Get(fnCtxName); targetObjValue != nil {
		targetObj = targetObjValue.ToObject(vr.vm)
	}
	if targetObj == nil {
		if err := vr.vm.GlobalObject().Set(fnCtxName, map[string]any{}); err != nil {
			return fmt.Errorf("setting global benthos object: %w", err)
		}
		targetObj = vr.vm.GlobalObject().Get(fnCtxName).ToObject(vr.vm)
	}

	if err := targetObj.Set(name, func(call goja.FunctionCall, rt *goja.Runtime) goja.Value {
		l := vr.logger.With("function", name)
		result, err := function(call, rt, l)
		if err != nil {
			panic(rt.ToValue(err.Error()))
		}
		return rt.ToValue(result)
	}); err != nil {
		return fmt.Errorf("setting global function %v: %w", name, err)
	}
	return nil
}

func parseArgs(call goja.FunctionCall, ptrs ...any) error {
	if len(ptrs) < len(call.Arguments) {
		return fmt.Errorf("have %d arguments, but only %d pointers to parse into", len(call.Arguments), len(ptrs))
	}

	for i := range call.Arguments {
		arg, ptr := call.Argument(i), ptrs[i]

		if goja.IsUndefined(arg) {
			return fmt.Errorf("argument at position %d is undefined", i)
		}

		var err error
		switch p := ptr.(type) {
		case *string:
			*p = arg.String()
		case *int:
			*p = int(arg.ToInteger())
		case *int64:
			*p = arg.ToInteger()
		case *float64:
			*p = arg.ToFloat()
		case *map[string]any:
			*p, err = getMapFromValue(arg)
		case *bool:
			*p = arg.ToBoolean()
		case *[]any:
			*p, err = getSliceFromValue(arg)
		case *[]map[string]any:
			*p, err = getMapSliceFromValue(arg)
		case *goja.Value:
			*p = arg
		case *any:
			*p = arg.Export()
		default:
			return fmt.Errorf("encountered unhandled type %s while trying to parse %v into %T", exportTypeName(arg), arg, ptr)
		}
		if err != nil {
			return fmt.Errorf("could not parse %v (%s) into %v (%T): %v", arg, exportTypeName(arg), ptr, ptr, err)
		}
	}

	return nil
}

// exportTypeName returns the name of the Go type a JavaScript value exports
// to. A null or undefined value has no export type, in which case the value's
// own string form is returned instead.
func exportTypeName(arg goja.Value) string {
	if t := arg.ExportType(); t != nil {
		return t.String()
	}
	return arg.String()
}

func (r *vmRunner) reset() {
	r.runBatch = nil
	r.targetMessage = nil
	r.targetIndex = 0
}

func (r *vmRunner) Run(_ context.Context, batch service.MessageBatch) (service.MessageBatch, error) {
	defer r.reset()

	var newBatch service.MessageBatch
	for i := range batch {
		r.reset()
		r.runBatch = batch
		r.targetIndex = i
		r.targetMessage = batch[i]

		_, err := r.vm.RunProgram(r.p)
		if err != nil {
			// TODO: Make this more granular, error could be message specific
			return nil, err
		}
		if newMsg := r.targetMessage; newMsg != nil {
			newBatch = append(newBatch, newMsg)
		}
	}
	return newBatch, nil
}

func (*vmRunner) Close(context.Context) error {
	return nil
}
