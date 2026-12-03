// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package otlpconv

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "buf.build/gen/go/redpandadata/otel/protocolbuffers/go/redpanda/otel/v1"
)

// A message with no scope hashes to the empty string, which must not be taken
// for "same scope as the previous message" at the start of a resource.
func TestFromRedpandaWithoutScope(t *testing.T) {
	resource := &pb.Resource{Attributes: []*pb.KeyValue{{
		Key:   "service.name",
		Value: &pb.AnyValue{Value: &pb.AnyValue_StringValue{StringValue: "svc"}},
	}}}
	scope := &pb.InstrumentationScope{Name: "scope"}

	tests := []struct {
		name      string
		resources []*pb.Resource
		scopes    []*pb.InstrumentationScope
		// wantScopes is the number of scope groups under each resource group.
		wantScopes []int
	}{
		{
			name:       "no resource and no scope",
			resources:  []*pb.Resource{nil},
			scopes:     []*pb.InstrumentationScope{nil},
			wantScopes: []int{1},
		},
		{
			name:       "resource and no scope",
			resources:  []*pb.Resource{resource},
			scopes:     []*pb.InstrumentationScope{nil},
			wantScopes: []int{1},
		},
		{
			name:       "two messages with no scope share a group",
			resources:  []*pb.Resource{resource, resource},
			scopes:     []*pb.InstrumentationScope{nil, nil},
			wantScopes: []int{1},
		},
		{
			name:       "scope then no scope",
			resources:  []*pb.Resource{resource, resource},
			scopes:     []*pb.InstrumentationScope{scope, nil},
			wantScopes: []int{2},
		},
		{
			name:       "no scope in a second resource",
			resources:  []*pb.Resource{nil, resource},
			scopes:     []*pb.InstrumentationScope{nil, nil},
			wantScopes: []int{1, 1},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			n := len(test.resources)

			t.Run("traces", func(t *testing.T) {
				spans := make([]pb.Span, n)
				for i := range spans {
					spans[i].Name = "span"
					spans[i].Resource = test.resources[i]
					spans[i].Scope = test.scopes[i]
				}
				got := TracesFromRedpanda(spans).Traces()
				require.Equal(t, len(test.wantScopes), got.ResourceSpans().Len())
				for i, want := range test.wantScopes {
					assert.Equal(t, want, got.ResourceSpans().At(i).ScopeSpans().Len())
				}
				assert.Equal(t, n, got.SpanCount())
			})

			t.Run("logs", func(t *testing.T) {
				logs := make([]pb.LogRecord, n)
				for i := range logs {
					logs[i].Resource = test.resources[i]
					logs[i].Scope = test.scopes[i]
				}
				got := LogsFromRedpanda(logs).Logs()
				require.Equal(t, len(test.wantScopes), got.ResourceLogs().Len())
				for i, want := range test.wantScopes {
					assert.Equal(t, want, got.ResourceLogs().At(i).ScopeLogs().Len())
				}
				assert.Equal(t, n, got.LogRecordCount())
			})

			t.Run("metrics", func(t *testing.T) {
				metrics := make([]pb.Metric, n)
				for i := range metrics {
					metrics[i].Name = "metric"
					metrics[i].Resource = test.resources[i]
					metrics[i].Scope = test.scopes[i]
				}
				got := MetricsFromRedpanda(metrics).Metrics()
				require.Equal(t, len(test.wantScopes), got.ResourceMetrics().Len())
				for i, want := range test.wantScopes {
					assert.Equal(t, want, got.ResourceMetrics().At(i).ScopeMetrics().Len())
				}
				assert.Equal(t, n, got.MetricCount())
			})
		})
	}
}
