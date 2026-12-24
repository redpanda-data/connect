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

package exports_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"gopkg.in/yaml.v3"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// rejectAttribute marks a span the test target rejects. Its key has none of
// the internal prefixes, so the pipeline leaves it on the span.
const rejectAttribute = "test.reject"

// targetRequest is one request as a scriptedTarget saw it: its place in the
// order of arrival, from 1, and its spans.
type targetRequest struct {
	n     int
	spans int
	// rejected is set when a span has rejectAttribute.
	rejected bool
}

// targetReply is how a scriptedTarget answers a request. The zero value is
// a 200.
type targetReply struct {
	status int
	// partial is the number of spans a 200 reports as rejected.
	partial int64
	// bare sends the status line without a reason phrase.
	bare bool
}

// scriptedTarget is an OTLP/HTTP trace endpoint that answers as its reply
// function says and records what it took.
type scriptedTarget struct {
	server *httptest.Server
	reply  func(targetRequest) targetReply

	mu         sync.Mutex
	requests   int
	singles    int // requests of one span
	gzipped    int
	statuses   map[int]int
	deliveries map[string]int // span id to the 200s that held it
	rejects    map[string]struct{}
}

func newScriptedTarget(t *testing.T, reply func(targetRequest) targetReply) *scriptedTarget {
	t.Helper()
	st := &scriptedTarget{reply: reply, statuses: map[int]int{}, deliveries: map[string]int{}, rejects: map[string]struct{}{}}
	st.server = httptest.NewServer(http.HandlerFunc(st.handle))
	t.Cleanup(st.server.Close)
	return st
}

func (st *scriptedTarget) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	gzipped := r.Header.Get("Content-Encoding") == "gzip"
	if err == nil && gzipped {
		var zr *gzip.Reader
		if zr, err = gzip.NewReader(bytes.NewReader(body)); err == nil {
			body, err = io.ReadAll(zr)
		}
	}
	req := ptraceotlp.NewExportRequest()
	if err == nil {
		err = req.UnmarshalJSON(body)
	}
	if err != nil {
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	st.requests++
	seen := targetRequest{n: st.requests}
	var ids []string
	for _, rs := range req.Traces().ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, s := range ss.Spans().All() {
				id := hex.EncodeToString(spanIDBytes(s))
				ids = append(ids, id)
				if _, ok := s.Attributes().Get(rejectAttribute); ok {
					seen.rejected = true
					st.rejects[id] = struct{}{}
				}
			}
		}
	}
	seen.spans = len(ids)
	if seen.spans == 1 {
		st.singles++
	}
	if gzipped {
		st.gzipped++
	}

	reply := st.reply(seen)
	if reply.status == 0 {
		reply.status = http.StatusOK
	}
	st.statuses[reply.status]++
	w.Header().Set("Content-Type", "application/json")
	if reply.bare {
		conn, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = fmt.Fprintf(buf, "HTTP/1.1 %d\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", reply.status)
		_ = buf.Flush()
		return
	}
	if reply.status != http.StatusOK {
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(`{"message":"refused by the test target"}`))
		return
	}
	for _, id := range ids {
		st.deliveries[id]++
	}
	resp := ptraceotlp.NewExportResponse()
	if reply.partial > 0 {
		resp.PartialSuccess().SetRejectedSpans(reply.partial)
		resp.PartialSuccess().SetErrorMessage("refused by the test target")
	}
	out, _ := resp.MarshalJSON()
	_, _ = w.Write(out)
}

// rejectMarked answers 400 to a request that holds a marked span.
func rejectMarked(r targetRequest) targetReply {
	if r.rejected {
		return targetReply{status: http.StatusBadRequest}
	}
	return targetReply{}
}

// TestTraceHTTPRejectedSpans runs the OTLP/HTTP config's processors and
// output against a target that rejects requests. A span the target rejects
// for what is in it is dropped alone. Any other failure is retried and
// drops nothing.
func TestTraceHTTPRejectedSpans(t *testing.T) {
	const records = 60

	tests := []struct {
		name string
		// marked is how many records hold a span the target rejects.
		marked int
		extra  map[string]string
		reply  func(targetRequest) targetReply
		// stalls is set when no record may be acknowledged.
		stalls bool
		check  func(t *testing.T, target *scriptedTarget, logs string)
	}{
		{
			name:   "a span answered 400 is dropped alone",
			marked: 2,
			extra:  map[string]string{"secrets.TRACE_EXPORT_HTTP_COMPRESSION": "gzip"},
			reply:  rejectMarked,
			check: func(t *testing.T, target *scriptedTarget, logs string) {
				assert.Equal(t, 2, strings.Count(logs, "Dropped 1 trace messages"), "each rejected span is logged once")
				assert.Equal(t, target.requests, target.gzipped, "every request is compressed when compression is gzip")
			},
		},
		{
			name:   "a span answered 422 is dropped alone",
			marked: 1,
			reply: func(r targetRequest) targetReply {
				if r.rejected {
					return targetReply{status: http.StatusUnprocessableEntity}
				}
				return targetReply{}
			},
			check: func(t *testing.T, target *scriptedTarget, logs string) {
				assert.Equal(t, 1, strings.Count(logs, "Dropped 1 trace messages"))
				assert.Zero(t, target.gzipped, "no request is compressed by default")
			},
		},
		{
			name:   "a 400 without a reason phrase is dropped alone",
			marked: 1,
			reply: func(r targetRequest) targetReply {
				if r.rejected {
					return targetReply{status: http.StatusBadRequest, bare: true}
				}
				return targetReply{}
			},
			check: func(t *testing.T, _ *scriptedTarget, logs string) {
				assert.Equal(t, 1, strings.Count(logs, "Dropped 1 trace messages"))
			},
		},
		{
			name: "a batch answered 413 is sent again span by span",
			reply: func(r targetRequest) targetReply {
				if r.spans > 1 {
					return targetReply{status: http.StatusRequestEntityTooLarge}
				}
				return targetReply{}
			},
			check: func(t *testing.T, _ *scriptedTarget, logs string) {
				assert.NotContains(t, logs, "Dropped")
			},
		},
		{
			name:   "a single span that fails is retried on its own",
			marked: 1,
			reply: func(r targetRequest) targetReply {
				// The first request is the batch. The second is the first
				// single span, which fails once.
				if r.n == 2 {
					return targetReply{status: http.StatusServiceUnavailable}
				}
				return rejectMarked(r)
			},
			check: func(t *testing.T, target *scriptedTarget, _ string) {
				assert.Equal(t, 1, target.statuses[http.StatusServiceUnavailable])
				assert.Equal(t, 1, target.requests-target.singles, "the batch must not be sent again")
			},
		},
		{
			name: "a 503 is retried as a batch",
			reply: func(r targetRequest) targetReply {
				if r.n <= 3 {
					return targetReply{status: http.StatusServiceUnavailable}
				}
				return targetReply{}
			},
			check: func(t *testing.T, target *scriptedTarget, logs string) {
				assert.Zero(t, target.singles, "an outage must not turn into one request per span")
				assert.NotContains(t, logs, "Dropped")
			},
		},
		{
			name:   "a 401 drops nothing",
			stalls: true,
			reply:  func(targetRequest) targetReply { return targetReply{status: http.StatusUnauthorized} },
			check: func(t *testing.T, target *scriptedTarget, logs string) {
				assert.Zero(t, target.singles)
				assert.NotContains(t, logs, "Dropped")
			},
		},
		{
			name:   "a 429 drops nothing",
			stalls: true,
			reply:  func(targetRequest) targetReply { return targetReply{status: http.StatusTooManyRequests} },
			check: func(t *testing.T, target *scriptedTarget, logs string) {
				assert.Zero(t, target.singles)
				assert.NotContains(t, logs, "Dropped")
			},
		},
		{
			name:  "a partial success is not sent again",
			reply: func(targetRequest) targetReply { return targetReply{partial: 2} },
			check: func(t *testing.T, target *scriptedTarget, logs string) {
				assert.Equal(t, 1, target.requests)
				assert.Contains(t, logs, "the collector rejected 2 spans")
			},
		},
	}

	md, schema := compileExportRequest(t)
	srURL := runMockSchemaRegistries(t, map[int]string{1: schema})
	fixtures := loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic)
	require.NotEmpty(t, fixtures)
	encode := exportRequestEncoder(t, md, 1)

	var conf struct {
		Output yaml.Node `yaml:"output"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(exports.TraceExportOTLPHTTPConfig), &conf))
	output, err := yaml.Marshal(&conf.Output)
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := newScriptedTarget(t, tt.reply)

			spans := 0
			values := make([][]byte, records)
			for i := range values {
				fx := withNewSpanIDs(t, fixtures[i%len(fixtures)])
				if i < tt.marked {
					fx = withAttribute(t, fx, rejectAttribute, "1")
				}
				spans += len(expectedSpans(t, md, []traceFixture{fx}))
				values[i] = encode(fx.Value)
			}

			inputs := map[string]string{
				"REDPANDA_SCHEMA_REGISTRY_URL":            srURL,
				"secrets.TRACE_EXPORT_KAFKA_USERNAME":     kafkaUser,
				"secrets.TRACE_EXPORT_KAFKA_PASSWORD":     kafkaPass,
				"secrets.TRACE_EXPORT_HTTP_ENDPOINT":      target.server.URL,
				"secrets.TRACE_EXPORT_HTTP_AUTHORIZATION": traceAuthorization,
				// Long enough for every record to be in one batch.
				"secrets.TRACE_EXPORT_HTTP_BATCH_PERIOD": "500ms",
			}
			maps.Copy(inputs, tt.extra)
			logBuf := &lockedBuffer{}
			sb := service.NewStreamBuilder()
			sb.SetLogger(slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))
			sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
				v, ok := inputs[key]
				return v, ok
			})
			push, err := sb.AddBatchProducerFunc()
			require.NoError(t, err)
			addTraceProcessors(t, sb, exports.TraceExportOTLPHTTPConfig, false)
			require.NoError(t, sb.AddOutputYAML(string(output)))
			stream, err := sb.Build()
			require.NoError(t, err)
			license.InjectTestService(stream.Resources())

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			runErr := make(chan error, 1)
			go func() { runErr <- stream.Run(ctx) }()

			// Each record is its own transaction, as from the input. A
			// stalled pipeline never answers, so its pushes are cut short.
			pushCtx, pushCancel := context.WithTimeout(ctx, 30*time.Second)
			if tt.stalls {
				pushCtx, pushCancel = context.WithTimeout(ctx, 3*time.Second)
			}
			defer pushCancel()
			var wg sync.WaitGroup
			var mu sync.Mutex
			acked := 0
			for i, v := range values {
				wg.Go(func() {
					msg := service.NewMessage(v)
					msg.MetaSetMut("kafka_topic", gatewayTopic)
					msg.MetaSetMut("kafka_partition", 0)
					msg.MetaSetMut("kafka_offset", i)
					if push(pushCtx, service.MessageBatch{msg}) == nil {
						mu.Lock()
						acked++
						mu.Unlock()
					}
				})
			}
			wg.Wait()
			_ = stream.StopWithin(time.Second)
			cancel()
			requireCleanRun(t, <-runErr)

			target.mu.Lock()
			defer target.mu.Unlock()
			if tt.stalls {
				assert.Zero(t, acked, "no record may be acknowledged")
				assert.Empty(t, target.deliveries)
			} else {
				assert.Equal(t, records, acked, "every record must be acknowledged")
				assert.Len(t, target.rejects, tt.marked)
				assert.Len(t, target.deliveries, spans-tt.marked, "every span but the rejected ones must arrive")
				for id, n := range target.deliveries {
					assert.Equal(t, 1, n, "span %s arrived %d times", id, n)
					assert.NotContains(t, target.rejects, id, "a rejected span was accepted")
				}
			}
			tt.check(t, target, logBuf.String())
		})
	}
}

// TestTraceHTTPBothTriesHaveTheSameSettings checks the two otlp_http outputs
// of the OTLP/HTTP config differ only in drop_on_status.
func TestTraceHTTPBothTriesHaveTheSameSettings(t *testing.T) {
	var root any
	require.NoError(t, yaml.Unmarshal([]byte(exports.TraceExportOTLPHTTPConfig), &root))

	var found []map[string]any
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, child := range v {
				if m, ok := child.(map[string]any); ok && k == "otlp_http" {
					found = append(found, m)
				}
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(root)
	require.Len(t, found, 2)

	first, second := found[0], found[1]
	if _, ok := first["drop_on_status"]; ok {
		first, second = second, first
	}
	assert.NotContains(t, first, "drop_on_status", "the batch try must not drop")
	assert.Equal(t, []any{400, 413, 422}, second["drop_on_status"])
	delete(second, "drop_on_status")
	assert.Equal(t, first, second)
}
