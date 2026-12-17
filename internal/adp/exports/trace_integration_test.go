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
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bufbuild/protocompile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
	"github.com/redpanda-data/connect/v4/internal/license"
)

const (
	gatewayTopic = "gateway-traces"
	agentTopic   = "agent-traces"

	traceAuthorization = "Basic cHVibGljLWtleTpzZWNyZXQta2V5"
)

// internalPrefixes are the attribute key prefixes the configs remove by
// default.
var internalPrefixes = []string{"redpanda.", "aigw."}

func isInternal(key string) bool {
	return slices.ContainsFunc(internalPrefixes, func(p string) bool { return strings.HasPrefix(key, p) })
}

// traceContentKeys are the span attributes the configs remove in metadata
// mode.
var traceContentKeys = []string{
	"gen_ai.input.messages", "gen_ai.output.messages", "gen_ai.system_instructions",
	"gen_ai.tool.call.arguments", "gen_ai.tool.call.result",
}

var traceObjectKeyRE = regexp.MustCompile(`^(?P<prefix>[^/]+)/(?P<time>year=\d{4}/month=\d{2}/day=\d{2}/hour=\d{2})/(?P<topic>` +
	regexp.QuoteMeta(gatewayTopic) + `|` + regexp.QuoteMeta(agentTopic) + `)-p\d+-o\d+-n(?P<count>\d+)-[0-9]+\.ndjson\.gz$`)

// TestIntegrationTraceExport runs both trace export configs against a real
// Redpanda (SASL + schema-registry basic auth, as in Cloud), with localstack
// S3 and an in-process OTLP/HTTP server as the destinations. The topics hold
// the fixtures in the producers' wire format: one schema-registry-framed OTLP
// export request per record.
//
//   - s3: every span lands exactly once as a JSON line that matches what the
//     fixtures say it should be, under an hour partition and the config's
//     key scheme. In metadata mode the content attributes and events are gone.
//   - otlp http: every span arrives exactly once as OTLP JSON on /v1/traces
//     with the configured headers, carries the configured resource
//     attributes, and survives a target that fails first.
//   - resume: a pipeline stopped and started again under the same id carries
//     on from where it committed, exporting only what is new.
//   - start from now: with TRACE_EXPORT_START_OFFSET=latest a new
//     pipeline exports only what arrives after it starts.
//   - large record: a record of about 4 MiB, the most the producers allow,
//     goes through both pipelines.
//   - poison: with one undecodable record in a topic, neither pipeline ever
//     exports it, both still export the good records around it, and neither
//     ever commits past it.
func TestIntegrationTraceExport(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	env := startEnv(t)
	// Same partition count and record size limit as the production topics.
	_, err := kadm.NewClient(env.kafka).CreateTopics(t.Context(), 3, 1, map[string]*string{"max.message.bytes": new("6291456")}, gatewayTopic, agentTopic)
	require.NoError(t, err)

	md, schema := compileExportRequest(t)
	fixtures := append(
		loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic),
		loadTraceFixtures(t, "testdata/traces/agent-requests.jsonl", agentTopic)...,
	)
	encoders := map[string]func(json.RawMessage) []byte{}
	for _, topic := range []string{gatewayTopic, agentTopic} {
		// Each producer registers the schema under its own topic's subject.
		ss, err := env.sr.CreateSchema(t.Context(), topic+"-value", sr.Schema{Schema: schema, Type: sr.TypeProtobuf})
		require.NoError(t, err)
		encoders[topic] = exportRequestEncoder(t, md, ss.ID)
	}
	for _, fx := range fixtures {
		require.NoError(t, env.kafka.ProduceSync(t.Context(), fx.record(encoders[fx.topic])).FirstErr())
	}
	expected := expectedSpans(t, md, fixtures)
	t.Logf("produced %d records holding %d spans onto %s and %s (3 partitions each)", len(fixtures), len(expected), gatewayTopic, agentTopic)

	// These subtests read only the records produced above, each with its own
	// pipeline id (so its own consumer group) and its own target or prefix, so
	// they run in parallel. The group returns only when all of them are done:
	// the subtests after it produce more records onto the same topics.
	t.Run("produced records", func(t *testing.T) {
		t.Run("s3", func(t *testing.T) {
			t.Parallel()
			const prefix = "traces-run1"
			logs, stopErr := env.runTraceS3Until(t, "s3-1", prefix, nil, func() bool {
				return env.countRecords(t, prefix) >= len(expected)
			}, 0)
			require.NoError(t, stopErr, "a healthy pipeline must stop cleanly")
			assertNoErrorLogs(t, logs)

			lines := map[string]map[string]any{}
			for _, key := range env.listObjects(t, prefix) {
				records := env.fetchGzipNDJSON(t, key)
				m := traceObjectKeyRE.FindStringSubmatch(key)
				require.NotNil(t, m, "object key %q does not match the config's key scheme", key)
				assert.Equal(t, strconv.Itoa(len(records)), m[traceObjectKeyRE.SubexpIndex("count")], "object %q: record count in key", key)
				for _, rec := range records {
					// Every span in an object belongs under the object's key.
					assert.Equal(t, m[traceObjectKeyRE.SubexpIndex("time")], hourPartition(t, rec), "object %q: span filed under the wrong hour", key)
					assert.Equal(t, m[traceObjectKeyRE.SubexpIndex("topic")], rec["source_topic"], "object %q: span from another topic", key)
					id, _ := rec["span_id"].(string)
					require.NotEmpty(t, id, "object %q: line without span_id: %v", key, rec)
					assert.NotContains(t, lines, id, "span %s exported twice", id)
					lines[id] = rec
				}
			}
			require.Len(t, lines, len(expected))
			for id, want := range expected {
				assert.Equal(t, want.s3Line(false), lines[id], "span %s", id)
			}
		})

		t.Run("s3 metadata mode", func(t *testing.T) {
			t.Parallel()
			// No prefix given, so this also covers the config's default.
			const prefix = "traces"
			_, stopErr := env.runTraceS3Until(t, "s3-2", "", map[string]string{"secrets.TRACE_EXPORT_CONTENT_MODE": "metadata"}, func() bool {
				return env.countRecords(t, prefix) >= len(expected)
			}, 0)
			require.NoError(t, stopErr)

			seen := 0
			for _, key := range env.listObjects(t, prefix) {
				for _, rec := range env.fetchGzipNDJSON(t, key) {
					id, _ := rec["span_id"].(string)
					want, ok := expected[id]
					require.True(t, ok, "unexpected span %q", id)
					assert.Equal(t, want.s3Line(true), rec, "span %s", id)
					seen++
				}
			}
			assert.Equal(t, len(expected), seen)
		})

		t.Run("otlp http", func(t *testing.T) {
			t.Parallel()
			target := newOTLPTarget(t, 0)
			logs, stopErr := env.runTraceHTTPUntil(t, "http-1", target, nil, func() bool {
				return target.spanCount() >= len(expected)
			}, 2*time.Second)
			require.NoError(t, stopErr, "a healthy pipeline must stop cleanly")
			assertNoErrorLogs(t, logs)

			got, deliveries := target.spans()
			require.Len(t, got, len(expected))
			for id, want := range expected {
				assert.Equal(t, want.otlp(false), got[id], "span %s", id)
				assert.Equal(t, 1, deliveries[id], "span %s delivered more than once", id)
			}
			for _, req := range target.requests() {
				assert.Equal(t, "/base/v1/traces", req.path)
				assert.Equal(t, "application/json", req.header.Get("Content-Type"))
				assert.Equal(t, traceAuthorization, req.header.Get("Authorization"))
				assert.Equal(t, "4", req.header.Get("X-Langfuse-Ingestion-Version"))
				assert.Empty(t, req.header.Get("Content-Encoding"), "the request body is not compressed")
			}
		})

		t.Run("otlp http metadata mode", func(t *testing.T) {
			t.Parallel()
			target := newOTLPTarget(t, 0)
			_, stopErr := env.runTraceHTTPUntil(t, "http-2", target, map[string]string{"secrets.TRACE_EXPORT_CONTENT_MODE": "metadata"}, func() bool {
				return target.spanCount() >= len(expected)
			}, 0)
			require.NoError(t, stopErr)

			got, _ := target.spans()
			require.Len(t, got, len(expected))
			for id, want := range expected {
				assert.Equal(t, want.otlp(true), got[id], "span %s", id)
			}
		})

		t.Run("otlp http resource attributes", func(t *testing.T) {
			t.Parallel()
			// Through the real output: the configured attributes are on every
			// span's resource at the target, one replacing what the span had.
			target := newOTLPTarget(t, 0)
			_, stopErr := env.runTraceHTTPUntil(t, "http-attrs", target, map[string]string{
				"secrets.TRACE_EXPORT_RESOURCE_ATTRIBUTES": "openinference.project.name=my project,service.name=replaced",
			}, func() bool {
				return target.spanCount() >= len(expected)
			}, 0)
			require.NoError(t, stopErr)

			got, _ := target.spans()
			require.Len(t, got, len(expected))
			for id, want := range expected {
				wantSpan := want.otlp(false)
				wantSpan.Resource = maps.Clone(wantSpan.Resource)
				wantSpan.Resource["openinference.project.name"] = "my project"
				wantSpan.Resource["service.name"] = "replaced"
				assert.Equal(t, wantSpan, got[id], "span %s", id)
			}
		})

		t.Run("otlp http protobuf", func(t *testing.T) {
			t.Parallel()
			target := newOTLPTarget(t, 0)
			_, stopErr := env.runTraceHTTPUntil(t, "http-proto", target, map[string]string{
				"secrets.TRACE_EXPORT_HTTP_CONTENT_TYPE": "protobuf",
			}, func() bool {
				return target.spanCount() >= len(expected)
			}, 0)
			require.NoError(t, stopErr)

			got, deliveries := target.spans()
			require.Len(t, got, len(expected))
			for id, want := range expected {
				assert.Equal(t, want.otlp(false), got[id], "span %s", id)
				assert.Equal(t, 1, deliveries[id], "span %s delivered more than once", id)
			}
			for _, req := range target.requests() {
				assert.Equal(t, "application/x-protobuf", req.header.Get("Content-Type"))
			}
		})

		t.Run("phoenix routes by resource attribute", func(t *testing.T) {
			t.Parallel()
			// A real OTLP service, and one that files spans by a resource
			// attribute: Phoenix puts a span in the project named by
			// openinference.project.name. It takes protobuf only.
			const project = "routed, by attribute"
			phoenix := startPhoenix(t)
			_, stopErr := env.runTraceHTTPWithEndpointUntil(t, "http-phoenix", phoenix.url, map[string]string{
				"secrets.TRACE_EXPORT_HTTP_CONTENT_TYPE":   "protobuf",
				"secrets.TRACE_EXPORT_RESOURCE_ATTRIBUTES": "openinference.project.name=routed%2C by attribute",
			}, func() bool {
				return len(phoenix.spanIDs(t, project)) >= len(expected)
			}, 0)
			require.NoError(t, stopErr)

			got := phoenix.spanIDs(t, project)
			assert.Len(t, got, len(expected), "spans in the project the attribute names")
			for id := range expected {
				assert.Contains(t, got, id, "span %s is not in the project", id)
			}
			assert.Empty(t, phoenix.spanIDs(t, "default"), "no span may fall back to the default project")
		})

		t.Run("otlp http target failing first", func(t *testing.T) {
			t.Parallel()
			// Nothing may be committed for a request the target rejected, so
			// every span must still arrive once the target recovers.
			const failures = 8
			target := newOTLPTarget(t, failures)
			_, stopErr := env.runTraceHTTPUntil(t, "http-3", target, nil, func() bool {
				return target.spanCount() >= len(expected)
			}, 0)
			require.NoError(t, stopErr)

			got, _ := target.spans()
			assert.Len(t, got, len(expected))
			assert.Equal(t, failures, target.rejected(), "the target must have rejected its first requests")
		})
	})

	// Everything produced so far, added to as the subtests below produce more.
	all := maps.Clone(expected)
	manual, err := kgo.NewClient(env.kafkaOpts(kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchMaxBytes(6<<20))...)
	require.NoError(t, err)
	defer manual.Close()
	// produceCopy writes a copy of a fixture with new span ids to partition 0
	// of its topic and adds its spans to all.
	produceCopy := func(t *testing.T, fx traceFixture) map[string]expectedSpan {
		t.Helper()
		fx = withNewSpanIDs(t, fx)
		rec := fx.record(encoders[fx.topic])
		rec.Partition = 0
		require.NoError(t, manual.ProduceSync(t.Context(), rec).FirstErr())
		spans := expectedSpans(t, md, []traceFixture{fx})
		maps.Copy(all, spans)
		return spans
	}

	t.Run("otlp http rejected span", func(t *testing.T) {
		// One span the target answers 400 to. It must be dropped alone:
		// every other span arrives, and the pipeline commits past it.
		marked := withAttribute(t, withNewSpanIDs(t, fixtures[0]), rejectAttribute, "1")
		rec := marked.record(encoders[marked.topic])
		rec.Partition = 0
		require.NoError(t, manual.ProduceSync(t.Context(), rec).FirstErr())
		maps.Copy(all, expectedSpans(t, md, []traceFixture{marked}))

		target := newScriptedTarget(t, rejectMarked)
		delivered := func() int {
			target.mu.Lock()
			defer target.mu.Unlock()
			return len(target.deliveries)
		}
		// Linger past the commit period so the offsets checked below have
		// been committed.
		logs, stopErr := env.runTraceHTTPWithEndpointUntil(t, "http-reject", target.server.URL, nil, func() bool {
			return delivered() >= len(all)-1
		}, 12*time.Second)
		require.NoError(t, stopErr)

		target.mu.Lock()
		defer target.mu.Unlock()
		require.Len(t, target.rejects, 1)
		for id := range all {
			if _, rejected := target.rejects[id]; rejected {
				assert.NotContains(t, target.deliveries, id, "the rejected span was accepted")
				continue
			}
			assert.Equal(t, 1, target.deliveries[id], "span %s", id)
		}
		assert.Equal(t, 1, strings.Count(logs, "Dropped 1 trace messages"), "the rejected span is logged once")
		env.assertCommittedToEnd(t, "trace-export-http-http-reject")
	})

	t.Run("s3 resume", func(t *testing.T) {
		const prefix = "traces-run3"
		// Linger past the commit period so the first run's offsets are
		// committed before it stops.
		_, stopErr := env.runTraceS3Until(t, "s3-resume", prefix, nil, func() bool {
			return env.countRecords(t, prefix) >= len(all)
		}, 7*time.Second)
		require.NoError(t, stopErr)
		before := len(all)

		added := produceCopy(t, fixtures[0])
		_, stopErr = env.runTraceS3Until(t, "s3-resume", prefix, nil, func() bool {
			return env.countRecords(t, prefix) >= len(all)
		}, 3*time.Second)
		require.NoError(t, stopErr)

		// A replay from the start would have written every earlier span a
		// second time.
		seen := map[string]int{}
		for _, key := range env.listObjects(t, prefix) {
			for _, rec := range env.fetchGzipNDJSON(t, key) {
				id, _ := rec["span_id"].(string)
				seen[id]++
			}
		}
		assert.Len(t, seen, before+len(added))
		for id, n := range seen {
			assert.Equal(t, 1, n, "span %s exported %d times across the restart", id, n)
		}
	})

	t.Run("otlp http resume", func(t *testing.T) {
		target := newOTLPTarget(t, 0)
		_, stopErr := env.runTraceHTTPUntil(t, "http-resume", target, nil, func() bool {
			return target.spanCount() >= len(all)
		}, 7*time.Second)
		require.NoError(t, stopErr)

		added := produceCopy(t, fixtures[len(fixtures)-1])
		_, stopErr = env.runTraceHTTPUntil(t, "http-resume", target, nil, func() bool {
			return target.spanCount() >= len(all)
		}, 3*time.Second)
		require.NoError(t, stopErr)

		got, deliveries := target.spans()
		assert.Len(t, got, len(all))
		for id := range added {
			assert.Contains(t, got, id, "span %s produced after the restart was not delivered", id)
		}
		for id, n := range deliveries {
			assert.Equal(t, 1, n, "span %s delivered %d times across the restart", id, n)
		}
	})

	t.Run("start from now", func(t *testing.T) {
		// With TRACE_EXPORT_START_OFFSET=latest a new pipeline exports
		// only what is produced after it starts, not what the topics hold.
		target := newOTLPTarget(t, 0)
		stream, logBuf := buildTraceStream(t, exports.TraceExportOTLPHTTPConfig, env.traceHTTPInputs("http-from-now", target.server.URL, map[string]string{
			"secrets.TRACE_EXPORT_START_OFFSET": "latest",
		}))
		var added map[string]expectedSpan
		var once sync.Once
		_, stopErr := runStreamUntil(t, stream, logBuf, func() bool {
			// Produce once the pipeline has joined its group, so the record
			// is after the position it starts from.
			if !strings.Contains(logBuf.String(), "Input type redpanda is now active") {
				return false
			}
			once.Do(func() {
				time.Sleep(5 * time.Second)
				added = produceCopy(t, fixtures[1])
			})
			return target.spanCount() >= len(added)
		}, 3*time.Second)
		require.NoError(t, stopErr)

		got, _ := target.spans()
		assert.Len(t, got, len(added), "only the spans produced after the start")
		for id := range added {
			assert.Contains(t, got, id)
		}
	})

	t.Run("large record", func(t *testing.T) {
		// One span carrying 4 MiB of prompt, which makes a record close to
		// the producers' hard limit and well over every batch and fetch size
		// in the configs.
		big := withAttribute(t, fixtures[0], "gen_ai.input.messages", strings.Repeat("x", 4<<20))
		added := produceCopy(t, big)

		const prefix = "traces-run4"
		_, stopErr := env.runTraceS3Until(t, "s3-large", prefix, nil, func() bool {
			return env.countRecords(t, prefix) >= len(all)
		}, 0)
		require.NoError(t, stopErr)
		lines := map[string]map[string]any{}
		for _, key := range env.listObjects(t, prefix) {
			for _, rec := range env.fetchGzipNDJSON(t, key) {
				id, _ := rec["span_id"].(string)
				lines[id] = rec
			}
		}

		target := newOTLPTarget(t, 0)
		_, stopErr = env.runTraceHTTPUntil(t, "http-large", target, nil, func() bool {
			return target.spanCount() >= len(all)
		}, 0)
		require.NoError(t, stopErr)
		got, _ := target.spans()

		for id, want := range added {
			// Compared by equality without a diff: a failure message with two
			// 4 MiB strings in it is no use to anyone.
			assert.True(t, assert.ObjectsAreEqual(want.s3Line(false), lines[id]), "span %s differs in S3", id)
			assert.True(t, assert.ObjectsAreEqual(want.otlp(false), got[id]), "span %s differs at the OTLP target", id)
		}
	})

	// One record that is not schema-registry framed on a gateway partition,
	// followed by a good record on the same partition.
	const poisonValue = "not a framed export request"
	poison := &kgo.Record{Topic: gatewayTopic, Partition: 0, Key: []byte("poison"), Value: []byte(poisonValue)}
	require.NoError(t, manual.ProduceSync(t.Context(), poison).FirstErr())
	produceCopy(t, fixtures[0])
	expectedWithAfter := all
	t.Logf("poison record at %s partition %d offset %d, followed by one good record", gatewayTopic, poison.Partition, poison.Offset)

	t.Run("s3 poison", func(t *testing.T) {
		const prefix = "traces-run5"
		// Linger past the commit period so the offsets checked below have
		// been committed.
		logs, stopErr := env.runTraceS3Until(t, "s3-3", prefix, nil, func() bool {
			return env.countRecords(t, prefix) >= len(expectedWithAfter)
		}, 12*time.Second)
		// The rejected record is still being retried, so the input cannot
		// drain and a graceful stop times out.
		t.Logf("graceful stop of the stalled pipeline returned: %v", stopErr)

		got := map[string]struct{}{}
		for _, key := range env.listObjects(t, prefix) {
			// fetchGzipNDJSON fails on a line that is not JSON, which the
			// poison record would be.
			for _, rec := range env.fetchGzipNDJSON(t, key) {
				id, _ := rec["span_id"].(string)
				require.Contains(t, expectedWithAfter, id, "object %q holds something that is not an expected span: %v", key, rec)
				got[id] = struct{}{}
			}
		}
		assert.Len(t, got, len(expectedWithAfter), "every good span, including the ones behind the poison record, is exported")

		assert.Contains(t, logs, "record could not be exported", "poison record not logged")
		assert.Regexp(t, fmt.Sprintf(`kafka_offset="?%d"?`, poison.Offset), logs, "poison record not logged with its offset")

		env.assertStalledAt(t, "trace-export-s3-s3-3", poison)
	})

	t.Run("otlp http poison", func(t *testing.T) {
		target := newOTLPTarget(t, 0)
		logs, stopErr := env.runTraceHTTPUntil(t, "http-4", target, nil, func() bool {
			return target.spanCount() >= len(expectedWithAfter)
		}, 12*time.Second)
		t.Logf("graceful stop of the stalled pipeline returned: %v", stopErr)

		// The target parses every request as OTLP, so the poison record
		// reaching it in any form would have been recorded as a bad request.
		assert.Zero(t, target.badRequests(), "something that is not an OTLP export request was sent")
		got, _ := target.spans()
		for id := range expectedWithAfter {
			assert.Contains(t, got, id, "span %s was not delivered", id)
		}
		for id := range got {
			assert.Contains(t, expectedWithAfter, id, "unexpected span %s delivered", id)
		}
		assert.Contains(t, logs, "record could not be exported", "poison record not logged")
		assert.Regexp(t, fmt.Sprintf(`kafka_offset="?%d"?`, poison.Offset), logs, "poison record not logged with its offset")
		env.assertStalledAt(t, "trace-export-http-http-4", poison)
	})
}

// assertCommittedToEnd checks a consumer group has committed every partition
// of both topics to the end.
func (e *testEnv) assertCommittedToEnd(t *testing.T, group string) {
	t.Helper()
	admin := kadm.NewClient(e.kafka)
	committed, err := admin.FetchOffsets(t.Context(), group)
	require.NoError(t, err)
	ends, err := admin.ListEndOffsets(t.Context(), gatewayTopic, agentTopic)
	require.NoError(t, err)
	for _, topic := range []string{gatewayTopic, agentTopic} {
		for _, p := range []int32{0, 1, 2} {
			c, ok := committed.Lookup(topic, p)
			end, _ := ends.Lookup(topic, p)
			if assert.True(t, ok, "%s partition %d: no committed offset", topic, p) {
				assert.Equal(t, end.Offset, c.At, "%s partition %d: not committed to the end", topic, p)
			}
		}
	}
}

// assertStalledAt checks a consumer group has not committed past the poison
// record on its partition and has committed every other partition of both
// topics to the end.
func (e *testEnv) assertStalledAt(t *testing.T, group string, poison *kgo.Record) {
	t.Helper()
	admin := kadm.NewClient(e.kafka)
	committed, err := admin.FetchOffsets(t.Context(), group)
	require.NoError(t, err)
	ends, err := admin.ListEndOffsets(t.Context(), gatewayTopic, agentTopic)
	require.NoError(t, err)
	for _, topic := range []string{gatewayTopic, agentTopic} {
		for _, p := range []int32{0, 1, 2} {
			c, ok := committed.Lookup(topic, p)
			end, _ := ends.Lookup(topic, p)
			if topic == poison.Topic && p == poison.Partition {
				// It may not have committed anything for this partition.
				if ok {
					assert.LessOrEqual(t, c.At, poison.Offset, "%s partition %d: committed past the poison record", topic, p)
				}
				continue
			}
			if assert.True(t, ok, "%s partition %d: no committed offset", topic, p) {
				assert.Equal(t, end.Offset, c.At, "%s partition %d: not committed to the end", topic, p)
			}
		}
	}
}

// --- pipelines ----------------------------------------------------------------

// traceInputs is what both trace pipelines see: the variables Cloud injects
// into every pipeline pod, plus the secrets the two configs share.
func (e *testEnv) traceInputs(pipelineID string) map[string]string {
	return map[string]string{
		"REDPANDA_BROKERS":                    e.broker,
		"REDPANDA_SCHEMA_REGISTRY_URL":        e.srURL,
		"REDPANDA_TLS_ENABLED":                "false",
		"REDPANDA_PIPELINE_ID":                pipelineID,
		"secrets.TRACE_EXPORT_GATEWAY_TOPIC":  gatewayTopic,
		"secrets.TRACE_EXPORT_AGENT_TOPIC":    agentTopic,
		"secrets.TRACE_EXPORT_KAFKA_USERNAME": kafkaUser,
		"secrets.TRACE_EXPORT_KAFKA_PASSWORD": kafkaPass,
	}
}

func (e *testEnv) runTraceS3Until(t *testing.T, pipelineID, prefix string, extra map[string]string, done func() bool, linger time.Duration) (string, error) {
	t.Helper()
	inputs := e.traceInputs(pipelineID)
	maps.Copy(inputs, map[string]string{
		"secrets.TRACE_EXPORT_S3_BUCKET":             bucket,
		"secrets.TRACE_EXPORT_S3_REGION":             s3Region,
		"secrets.TRACE_EXPORT_S3_PREFIX":             prefix,
		"secrets.TRACE_EXPORT_S3_ENDPOINT":           "http://localhost:" + e.s3Port,
		"secrets.TRACE_EXPORT_S3_FORCE_PATH_STYLE":   "true",
		"secrets.TRACE_EXPORT_AWS_ACCESS_KEY_ID":     "xxxxx",
		"secrets.TRACE_EXPORT_AWS_SECRET_ACCESS_KEY": "xxxxx",
		"secrets.TRACE_EXPORT_S3_BATCH_PERIOD":       "2s",
	})
	if prefix == "" {
		delete(inputs, "secrets.TRACE_EXPORT_S3_PREFIX")
	}
	maps.Copy(inputs, extra)
	stream, logBuf := buildTraceStream(t, exports.TraceExportS3Config, inputs)
	return runStreamUntil(t, stream, logBuf, done, linger)
}

func (e *testEnv) runTraceHTTPUntil(t *testing.T, pipelineID string, target *otlpTarget, extra map[string]string, done func() bool, linger time.Duration) (string, error) {
	t.Helper()
	// A base path, to check the output appends /v1/traces to it.
	return e.runTraceHTTPWithEndpointUntil(t, pipelineID, target.server.URL+"/base", extra, done, linger)
}

func (e *testEnv) runTraceHTTPWithEndpointUntil(t *testing.T, pipelineID, endpoint string, extra map[string]string, done func() bool, linger time.Duration) (string, error) {
	t.Helper()
	stream, logBuf := buildTraceStream(t, exports.TraceExportOTLPHTTPConfig, e.traceHTTPInputs(pipelineID, endpoint, extra))
	return runStreamUntil(t, stream, logBuf, done, linger)
}

// traceHTTPInputs is what the OTLP/HTTP pipeline is given, with extra on top.
func (e *testEnv) traceHTTPInputs(pipelineID, endpoint string, extra map[string]string) map[string]string {
	inputs := e.traceInputs(pipelineID)
	maps.Copy(inputs, map[string]string{
		"secrets.TRACE_EXPORT_HTTP_ENDPOINT":      endpoint,
		"secrets.TRACE_EXPORT_HTTP_AUTHORIZATION": traceAuthorization,
		"secrets.TRACE_EXPORT_HTTP_BATCH_PERIOD":  "1s",
	})
	maps.Copy(inputs, extra)
	return inputs
}

// buildTraceStream builds a trace export config in-process, resolving ${...}
// references from inputs, with an enterprise license in place for the
// otlp_http output and the pipeline's logs captured in the returned buffer.
func buildTraceStream(t testing.TB, config string, inputs map[string]string) (*service.Stream, *lockedBuffer) {
	t.Helper()
	logBuf := &lockedBuffer{}
	sb := service.NewStreamBuilder()
	sb.SetLogger(slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
		v, ok := inputs[key]
		return v, ok
	})
	require.NoError(t, sb.SetYAML(config))
	stream, err := sb.Build()
	require.NoError(t, err)
	license.InjectTestService(stream.Resources())
	return stream, logBuf
}

func assertNoErrorLogs(t *testing.T, logs string) {
	t.Helper()
	for line := range strings.SplitSeq(logs, "\n") {
		assert.NotContains(t, line, "level=ERROR", "pipeline logged an error during a clean export")
	}
}

// --- fixtures -----------------------------------------------------------------

// traceFixture is one line of a testdata/traces/*.jsonl file: a record as the
// producer wrote it, with its value decoded to protojson.
type traceFixture struct {
	Key     string            `json:"key"`
	Headers map[string]string `json:"headers"`
	Value   json.RawMessage   `json:"value"`

	topic string
}

func loadTraceFixtures(t testing.TB, path, topic string) []traceFixture {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	var out []traceFixture
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 8<<20)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		fx := traceFixture{topic: topic}
		require.NoError(t, json.Unmarshal(sc.Bytes(), &fx))
		out = append(out, fx)
	}
	require.NoError(t, sc.Err())
	return out
}

// record is the fixture as the producer writes it: encoded value, the
// recorded key and headers, default partitioner.
func (f traceFixture) record(encode func(json.RawMessage) []byte) *kgo.Record {
	rec := &kgo.Record{Topic: f.topic, Key: []byte(f.Key), Value: encode(f.Value)}
	for _, k := range slices.Sorted(maps.Keys(f.Headers)) {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(f.Headers[k])})
	}
	return rec
}

// withNewSpanIDs returns a copy of a fixture whose spans have fresh ids, so a
// second copy of a record can be produced and told apart from the original.
func withNewSpanIDs(t *testing.T, fx traceFixture) traceFixture {
	t.Helper()
	var req map[string]any
	require.NoError(t, json.Unmarshal(fx.Value, &req))
	for _, rs := range asSlice(req["resource_spans"]) {
		for _, ss := range asSlice(rs.(map[string]any)["scope_spans"]) {
			for _, s := range asSlice(ss.(map[string]any)["spans"]) {
				id := make([]byte, 8)
				_, err := rand.Read(id)
				require.NoError(t, err)
				s.(map[string]any)["span_id"] = base64.StdEncoding.EncodeToString(id)
			}
		}
	}
	raw, err := json.Marshal(req)
	require.NoError(t, err)
	fx.Value = raw
	return fx
}

// withAttribute returns a copy of a fixture whose first span has the given
// string attribute set, replacing any it already had under that key.
func withAttribute(t *testing.T, fx traceFixture, key, value string) traceFixture {
	t.Helper()
	var req map[string]any
	require.NoError(t, json.Unmarshal(fx.Value, &req))
	rs := asSlice(req["resource_spans"])[0].(map[string]any)
	span := asSlice(asSlice(rs["scope_spans"])[0].(map[string]any)["spans"])[0].(map[string]any)
	attrs := slices.DeleteFunc(asSlice(span["attributes"]), func(a any) bool {
		return a.(map[string]any)["key"] == key
	})
	span["attributes"] = append(attrs, map[string]any{"key": key, "value": map[string]any{"string_value": value}})
	raw, err := json.Marshal(req)
	require.NoError(t, err)
	fx.Value = raw
	return fx
}

// compileExportRequest compiles testdata/traces/rawtraces.proto and returns
// the export request descriptor along with the schema text as registered.
func compileExportRequest(t testing.TB) (protoreflect.MessageDescriptor, string) {
	t.Helper()
	schema, err := os.ReadFile("testdata/traces/rawtraces.proto")
	require.NoError(t, err)
	files, err := (&protocompile.Compiler{
		Resolver: &protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{"rawtraces.proto": string(schema)}),
		},
	}).Compile(t.Context(), "rawtraces.proto")
	require.NoError(t, err)
	md := files[0].Messages().ByName("ExportTraceServiceRequest")
	require.NotNil(t, md, "ExportTraceServiceRequest message not found in schema")
	return md, string(schema)
}

// exportRequestEncoder returns a function producing the Confluent wire format
// for a protojson export request under the given schema id: magic byte,
// schema id, protobuf message index, message.
func exportRequestEncoder(t testing.TB, md protoreflect.MessageDescriptor, schemaID int) func(json.RawMessage) []byte {
	t.Helper()
	serde := sr.NewSerde()
	serde.Register(schemaID, &dynamicpb.Message{},
		sr.EncodeFn(func(v any) ([]byte, error) { return proto.Marshal(v.(proto.Message)) }),
		// ExportTraceServiceRequest is the first top-level message in the schema.
		sr.Index(0),
	)
	return func(value json.RawMessage) []byte {
		msg := dynamicpb.NewMessage(md)
		require.NoError(t, protojson.Unmarshal(value, msg))
		b, err := serde.Encode(msg)
		require.NoError(t, err)
		return b
	}
}

// --- expectations -------------------------------------------------------------

// expectedSpan is one span of the fixtures, in the two forms a pipeline can
// be checked against. Both are derived from the fixtures here, independently
// of the configs' mappings.
type expectedSpan struct {
	// line is the span as protojson with proto field names, with its
	// resource and scope alongside: the shape the S3 pipeline writes before
	// attributes are removed.
	line map[string]any
	// span, resource and scope are the same span parsed as OTLP.
	span     ptrace.Span
	resource pcommon.Resource
	scope    pcommon.InstrumentationScope
}

// expectedSpans flattens the fixtures' export requests into spans, keyed by
// hex span id.
func expectedSpans(t *testing.T, md protoreflect.MessageDescriptor, fixtures []traceFixture) map[string]expectedSpan {
	t.Helper()
	out := map[string]expectedSpan{}
	for _, fx := range fixtures {
		var req map[string]any
		require.NoError(t, json.Unmarshal(fx.Value, &req))

		// The same request as OTLP, by way of its protobuf encoding.
		msg := dynamicpb.NewMessage(md)
		require.NoError(t, protojson.Unmarshal(fx.Value, msg))
		wire, err := proto.Marshal(msg)
		require.NoError(t, err)
		otlpReq := ptraceotlp.NewExportRequest()
		require.NoError(t, otlpReq.UnmarshalProto(wire))

		rss := asSlice(req["resource_spans"])
		require.Equal(t, len(rss), otlpReq.Traces().ResourceSpans().Len())
		for i, rsAny := range rss {
			rs := rsAny.(map[string]any)
			otlpRS := otlpReq.Traces().ResourceSpans().At(i)
			for j, ssAny := range asSlice(rs["scope_spans"]) {
				ss := ssAny.(map[string]any)
				otlpSS := otlpRS.ScopeSpans().At(j)
				for k, sAny := range asSlice(ss["spans"]) {
					line := maps.Clone(sAny.(map[string]any))
					line["resource"] = rs["resource"]
					line["resource_schema_url"] = stringOr(rs["schema_url"], "")
					line["scope"] = ss["scope"]
					line["scope_schema_url"] = stringOr(ss["schema_url"], "")
					line["source_topic"] = fx.topic

					otlpSpan := otlpSS.Spans().At(k)
					id := hex.EncodeToString(spanIDBytes(otlpSpan))
					require.NotContains(t, out, id, "fixtures hold span %s twice", id)
					out[id] = expectedSpan{line: line, span: otlpSpan, resource: otlpRS.Resource(), scope: otlpSS.Scope()}
				}
			}
		}
	}
	return out
}

// s3Line is the JSON line the S3 pipeline must write for the span.
func (e expectedSpan) s3Line(metadataOnly bool) map[string]any {
	line := e.stripped(metadataOnly)
	hexIDs(line, "trace_id", "span_id", "parent_span_id")
	// stripped copied each link, so its ids can be rewritten in place.
	for _, link := range asSlice(line["links"]) {
		hexIDs(link.(map[string]any), "trace_id", "span_id")
	}
	return line
}

// hexIDs rewrites an object's base64 ids as hex.
func hexIDs(obj map[string]any, fields ...string) {
	for _, field := range fields {
		if b64, _ := obj[field].(string); b64 != "" {
			raw, _ := base64.StdEncoding.DecodeString(b64)
			obj[field] = hex.EncodeToString(raw)
		}
	}
}

// stripped is the span's line with internal attributes removed from the
// span, its resource, scope, events and links and, in metadata mode, the
// content attributes and the events removed too.
func (e expectedSpan) stripped(metadataOnly bool) map[string]any {
	line := maps.Clone(e.line)
	line["attributes"] = keptAttributes(line["attributes"], metadataOnly)
	resource := map[string]any{}
	if r, ok := line["resource"].(map[string]any); ok {
		resource = maps.Clone(r)
	}
	resource["attributes"] = keptAttributes(resource["attributes"], metadataOnly)
	line["resource"] = resource
	if scope, ok := line["scope"].(map[string]any); ok {
		line["scope"] = withKeptAttributes(scope, metadataOnly)
	}
	for _, field := range []string{"links", "events"} {
		list, ok := line[field].([]any)
		if !ok {
			continue
		}
		if field == "events" && metadataOnly {
			delete(line, field)
			continue
		}
		kept := make([]any, len(list))
		for i, item := range list {
			kept[i] = withKeptAttributes(item.(map[string]any), metadataOnly)
		}
		line[field] = kept
	}
	return line
}

// withKeptAttributes returns a copy of an object with its attribute list, if
// it has one, filtered.
func withKeptAttributes(obj map[string]any, metadataOnly bool) map[string]any {
	out := maps.Clone(obj)
	if attrs, ok := out["attributes"]; ok {
		out["attributes"] = keptAttributes(attrs, metadataOnly)
	}
	return out
}

// keptAttributes drops internal attributes and, in metadata mode, the content
// attributes from a protojson attribute list.
func keptAttributes(attrs any, metadataOnly bool) []any {
	out := []any{}
	for _, a := range asSlice(attrs) {
		key, _ := a.(map[string]any)["key"].(string)
		if isInternal(key) || (metadataOnly && slices.Contains(traceContentKeys, key)) {
			continue
		}
		out = append(out, a)
	}
	return out
}

// otlpSpan is a span as an OTLP target sees it, in a comparable form.
type otlpSpan struct {
	TraceID, ParentSpanID string
	Name, Kind            string
	Start, End            time.Time
	Status                string
	Attributes            map[string]any
	Events                []string
	Resource              map[string]any
	Scope                 string
}

// otlp is the span the OTLP/HTTP pipeline must deliver.
func (e expectedSpan) otlp(metadataOnly bool) otlpSpan {
	return comparableSpan(e.span, e.resource, e.scope, func(key string) bool {
		return !isInternal(key) && (!metadataOnly || !slices.Contains(traceContentKeys, key))
	}, !metadataOnly)
}

func comparableSpan(s ptrace.Span, r pcommon.Resource, sc pcommon.InstrumentationScope, keep func(key string) bool, events bool) otlpSpan {
	filtered := func(m pcommon.Map) map[string]any {
		out := map[string]any{}
		for k, v := range m.All() {
			if keep(k) {
				out[k] = v.AsRaw()
			}
		}
		return out
	}
	parent := s.ParentSpanID()
	trace := s.TraceID()
	out := otlpSpan{
		TraceID:      hex.EncodeToString(trace[:]),
		ParentSpanID: hex.EncodeToString(parent[:]),
		Name:         s.Name(),
		Kind:         s.Kind().String(),
		Start:        s.StartTimestamp().AsTime(),
		End:          s.EndTimestamp().AsTime(),
		Status:       s.Status().Code().String(),
		Attributes:   filtered(s.Attributes()),
		Resource:     filtered(r.Attributes()),
		Scope:        sc.Name(),
	}
	if events {
		for _, ev := range s.Events().All() {
			out.Events = append(out.Events, ev.Name())
		}
	}
	return out
}

func spanIDBytes(s ptrace.Span) []byte {
	id := s.SpanID()
	return id[:]
}

// hourPartition is the object key's time partition for a line written by the
// S3 pipeline: the UTC hour of the span's end time.
func hourPartition(t *testing.T, line map[string]any) string {
	t.Helper()
	// A span that has not ended is filed by when it started.
	nanos, err := strconv.ParseInt(stringOr(line["end_time_unix_nano"], stringOr(line["start_time_unix_nano"], "")), 10, 64)
	require.NoError(t, err, "line without an end or start time: %v", line)
	return time.Unix(0, nanos).UTC().Format("year=2006/month=01/day=02/hour=15")
}

func asSlice(v any) []any {
	s, _ := v.([]any)
	return s
}

func stringOr(v any, fallback string) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fallback
}

// --- Phoenix ------------------------------------------------------------------

// phoenixServer is an Arize Phoenix instance with authentication off.
type phoenixServer struct {
	url string
}

func startPhoenix(t *testing.T) phoenixServer {
	t.Helper()
	ctr, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		Image:        "arizephoenix/phoenix:version-22.1.0",
		ExposedPorts: []string{"6006/tcp"},
		Env:          map[string]string{"PHOENIX_ENABLE_AUTH": "false"},
		WaitingFor:   wait.ForHTTP("/healthz").WithPort("6006/tcp").WithStartupTimeout(2 * time.Minute),
		Started:      true,
	})
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	host, err := ctr.Host(t.Context())
	require.NoError(t, err)
	port, err := ctr.MappedPort(t.Context(), "6006/tcp")
	require.NoError(t, err)
	return phoenixServer{url: fmt.Sprintf("http://%s:%s", host, port.Port())}
}

// spanIDs returns the hex ids of the spans Phoenix holds in a project, or
// none if the project does not exist yet.
func (p phoenixServer) spanIDs(t *testing.T, project string) map[string]struct{} {
	t.Helper()
	out := map[string]struct{}{}
	cursor := ""
	for {
		u := p.url + "/v1/projects/" + url.PathEscape(project) + "/spans?limit=500"
		if cursor != "" {
			u += "&cursor=" + url.QueryEscape(cursor)
		}
		resp, err := http.Get(u)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.NoError(t, err)
		if resp.StatusCode == http.StatusNotFound {
			return out
		}
		require.Equal(t, http.StatusOK, resp.StatusCode, "listing spans of %q: %s", project, body)
		var page struct {
			Data []struct {
				Context struct {
					SpanID string `json:"span_id"`
				} `json:"context"`
			} `json:"data"`
			NextCursor *string `json:"next_cursor"`
		}
		require.NoError(t, json.Unmarshal(body, &page))
		for _, s := range page.Data {
			out[s.Context.SpanID] = struct{}{}
		}
		if page.NextCursor == nil || *page.NextCursor == "" {
			return out
		}
		cursor = *page.NextCursor
	}
}

// --- OTLP target --------------------------------------------------------------

type otlpRequest struct {
	path   string
	header http.Header
}

// otlpTarget is an OTLP/HTTP trace endpoint that records what it is sent. It
// answers 503 to its first failFirst requests.
type otlpTarget struct {
	server *httptest.Server

	mu         sync.Mutex
	failFirst  int
	failed     int
	bad        int
	reqs       []otlpRequest
	received   map[string]otlpSpan
	deliveries map[string]int
}

func newOTLPTarget(t *testing.T, failFirst int) *otlpTarget {
	t.Helper()
	target := &otlpTarget{failFirst: failFirst, received: map[string]otlpSpan{}, deliveries: map[string]int{}}
	target.server = httptest.NewServer(http.HandlerFunc(target.handle))
	t.Cleanup(target.server.Close)
	return target
}

func (o *otlpTarget) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.failed < o.failFirst {
		o.failed++
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	req := ptraceotlp.NewExportRequest()
	protobuf := r.Header.Get("Content-Type") == "application/x-protobuf"
	if err == nil {
		if protobuf {
			err = req.UnmarshalProto(body)
		} else {
			err = req.UnmarshalJSON(body)
		}
	}
	if err != nil {
		o.bad++
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	o.reqs = append(o.reqs, otlpRequest{path: r.URL.Path, header: r.Header.Clone()})
	for _, rs := range req.Traces().ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, s := range ss.Spans().All() {
				id := hex.EncodeToString(spanIDBytes(s))
				o.received[id] = comparableSpan(s, rs.Resource(), ss.Scope(), func(string) bool { return true }, true)
				o.deliveries[id]++
			}
		}
	}
	// Answer in the encoding of the request, as an OTLP endpoint does.
	if protobuf {
		resp, _ := ptraceotlp.NewExportResponse().MarshalProto()
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(resp)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte("{}"))
}

func (o *otlpTarget) spanCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.received)
}

func (o *otlpTarget) spans() (map[string]otlpSpan, map[string]int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return maps.Clone(o.received), maps.Clone(o.deliveries)
}

func (o *otlpTarget) requests() []otlpRequest {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.reqs)
}

func (o *otlpTarget) rejected() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.failed
}

func (o *otlpTarget) badRequests() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.bad
}
