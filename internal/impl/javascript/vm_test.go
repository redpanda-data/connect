// Copyright 2026 Redpanda Data, Inc.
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
	"testing"
	"time"

	"github.com/dop251/goja"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestParseArgsNullValue(t *testing.T) {
	call := func(args ...goja.Value) goja.FunctionCall {
		return goja.FunctionCall{Arguments: args}
	}

	tests := []struct {
		name        string
		ptr         any
		errContains string
	}{
		{
			name:        "map",
			ptr:         new(map[string]any),
			errContains: "could not parse null (null) into",
		},
		{
			name:        "slice",
			ptr:         new([]any),
			errContains: "could not parse null (null) into",
		},
		{
			name:        "map slice",
			ptr:         new([]map[string]any),
			errContains: "could not parse null (null) into",
		},
		{
			name:        "unhandled pointer type",
			ptr:         new(uint8),
			errContains: "encountered unhandled type null while trying to parse null into *uint8",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() {
				err = parseArgs(call(goja.Null()), test.ptr)
			})
			require.ErrorContains(t, err, test.errContains)
		})
	}

	t.Run("any", func(t *testing.T) {
		v := any("unset")
		require.NoError(t, parseArgs(call(goja.Null()), &v))
		assert.Nil(t, v)
	})
}

func TestParseArgsUnhandledPointerType(t *testing.T) {
	vm := goja.New()
	var target uint8
	err := parseArgs(goja.FunctionCall{Arguments: []goja.Value{vm.ToValue("foo")}}, &target)
	require.EqualError(t, err, "encountered unhandled type string while trying to parse foo into *uint8")
}

// A message whose body is the JSON value null yields a null JavaScript value,
// which must surface as a catchable script error when handed to a function
// expecting an object rather than taking down the process.
func TestProcessorNullMessageBodyAsArgument(t *testing.T) {
	conf, err := javascriptProcessorConfig().ParseYAML(`
code: |
  (() => {
    try {
      benthos.v0_fetch("http://localhost:1", benthos.v0_msg_as_structured(), "GET", "");
      benthos.v0_msg_set_meta("no_err", true);
    } catch (e) {
      benthos.v0_msg_set_meta("err", e);
    }
  })();
`, nil)
	require.NoError(t, err)

	proc, err := newJavascriptProcessorFromConfig(conf, service.MockResources())
	require.NoError(t, err)

	bCtx, done := context.WithTimeout(t.Context(), time.Second*30)
	defer done()

	var resBatches []service.MessageBatch
	require.NotPanics(t, func() {
		resBatches, err = proc.ProcessBatch(bCtx, service.MessageBatch{
			service.NewMessage([]byte(`null`)),
		})
	})
	require.NoError(t, err)
	require.Len(t, resBatches, 1)
	require.Len(t, resBatches[0], 1)

	errMeta, ok := resBatches[0][0].MetaGetMut("err")
	require.True(t, ok)
	assert.Contains(t, errMeta, "could not parse null (null) into")
	assert.Contains(t, errMeta, "value is not of type map")

	_, ok = resBatches[0][0].MetaGetMut("no_err")
	assert.False(t, ok)

	require.NoError(t, proc.Close(bCtx))
}
