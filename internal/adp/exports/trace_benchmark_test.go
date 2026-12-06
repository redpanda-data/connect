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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
)

// Throughput benchmarks for the trace export configs. b.N is topic records;
// each holds several spans, so both report spans/s as well as records/s.
//
//   - BenchmarkTraceProcessors needs no Docker. It runs a config's processors
//     in-process (schema_registry_decode against an in-memory registry, the
//     split into spans, the attribute mapping and, for S3, the output's batch
//     processors) and so measures the CPU cost of the config with brokers and
//     destinations taken out of the picture.
//
//   - BenchmarkIntegrationTraceExport runs each whole config against a real
//     Redpanda, with localstack S3 or an in-process OTLP/HTTP target,
//     pre-loading the topics with b.N records and timing the pipeline from
//     start until every span has arrived. It is opt-in like the integration
//     test and wants an explicit record count:
//
//     go test ./internal/adp/exports -bench '^BenchmarkIntegrationTraceExport$' -benchtime 20000x
//
// Both report peak heap (live, and in use including uncollected garbage) for
// the whole test binary, as upper bounds on what the pipeline holds.
//
// traceBenchBatch is how many records the processors benchmark pushes at a
// time, in the range the OTLP/HTTP config's input batches reach.
const traceBenchBatch = 100

// traceBenchRecord is a fixture record ready to produce or push.
type traceBenchRecord struct {
	topic string
	key   []byte
	value []byte
	spans int
}

func loadTraceBenchRecords(b *testing.B, encode func(topic string, value json.RawMessage) []byte) []traceBenchRecord {
	b.Helper()
	fixtures := append(
		loadTraceFixtures(b, "testdata/traces/gateway-requests.jsonl", gatewayTopic),
		loadTraceFixtures(b, "testdata/traces/agent-requests.jsonl", agentTopic)...,
	)
	out := make([]traceBenchRecord, len(fixtures))
	for i, fx := range fixtures {
		out[i] = traceBenchRecord{topic: fx.topic, key: []byte(fx.Key), value: encode(fx.topic, fx.Value), spans: countSpans(b, fx.Value)}
	}
	return out
}

func countSpans(t testing.TB, value json.RawMessage) int {
	t.Helper()
	var req map[string]any
	require.NoError(t, json.Unmarshal(value, &req))
	n := 0
	for _, rs := range asSlice(req["resource_spans"]) {
		for _, ss := range asSlice(rs.(map[string]any)["scope_spans"]) {
			n += len(asSlice(ss.(map[string]any)["spans"]))
		}
	}
	return n
}

func BenchmarkTraceProcessors(b *testing.B) {
	md, schema := compileExportRequest(b)
	const schemaID = 1
	srURL := runMockSchemaRegistry(b, schemaID, schema)
	encode := exportRequestEncoder(b, md, schemaID)
	records := loadTraceBenchRecords(b, func(_ string, value json.RawMessage) []byte { return encode(value) })
	inputs := map[string]string{
		"REDPANDA_SCHEMA_REGISTRY_URL":        srURL,
		"secrets.TRACE_EXPORT_KAFKA_USERNAME": kafkaUser,
		"secrets.TRACE_EXPORT_KAFKA_PASSWORD": kafkaPass,
	}

	for _, tc := range []struct {
		name     string
		config   string
		batching bool
	}{
		// The S3 config's output batch processors are part of its cost: the
		// spans of a batch come out as one gzipped object body.
		{"s3", exports.TraceExportS3Config, true},
		{"otlp_http", exports.TraceExportOTLPHTTPConfig, false},
	} {
		for _, producers := range []int{1, runtime.GOMAXPROCS(0)} {
			// One producer gives the per-record cost on one core; one per core
			// shows how far the pipeline's processor threads scale.
			mode := "serial"
			if producers > 1 {
				mode = "parallel"
			}
			b.Run(tc.name+"/"+mode, func(b *testing.B) {
				var outBytes, outSpans atomic.Int64
				sb := service.NewStreamBuilder()
				sb.SetLogger(slog.New(slog.DiscardHandler))
				sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
					v, ok := inputs[key]
					return v, ok
				})
				push, err := sb.AddBatchProducerFunc()
				require.NoError(b, err)
				addTraceProcessors(b, sb, tc.config, tc.batching)
				require.NoError(b, sb.AddBatchConsumerFunc(func(_ context.Context, batch service.MessageBatch) error {
					for _, m := range batch {
						if err := m.GetError(); err != nil {
							return fmt.Errorf("message failed in the pipeline: %w", err)
						}
						bts, err := m.AsBytes()
						if err != nil {
							return err
						}
						outBytes.Add(int64(len(bts)))
						if !tc.batching {
							outSpans.Add(1)
							continue
						}
						// archive keeps the first message's metadata, and the
						// config stamps batch_count on every message before it.
						n, _ := m.MetaGet("batch_count")
						count, err := strconv.Atoi(n)
						if err != nil {
							return fmt.Errorf("batch_count metadata %q: %w", n, err)
						}
						outSpans.Add(int64(count))
					}
					return nil
				}))
				stream, err := sb.Build()
				require.NoError(b, err)
				ctx, cancel := context.WithCancel(b.Context())
				defer cancel()
				runErr := make(chan error, 1)
				go func() { runErr <- stream.Run(ctx) }()

				// Every batch cycles through the fixtures from the start, so
				// what goes in is the same per batch; tally it the same way.
				var inBytes, inSpans int64
				for sent := 0; sent < b.N; sent += traceBenchBatch {
					for i := range min(traceBenchBatch, b.N-sent) {
						rec := records[i%len(records)]
						inBytes += int64(len(rec.value))
						inSpans += int64(rec.spans)
					}
				}
				batches := make(chan int, producers)
				var wg sync.WaitGroup
				errs := make(chan error, producers)
				peakHeap := sampleHeap()
				b.ResetTimer()
				for range producers {
					wg.Go(func() {
						for n := range batches {
							batch := make(service.MessageBatch, n)
							for i := range n {
								rec := records[i%len(records)]
								batch[i] = service.NewMessage(rec.value)
								batch[i].MetaSetMut("kafka_topic", rec.topic)
								batch[i].MetaSetMut("kafka_partition", 0)
								batch[i].MetaSetMut("kafka_offset", i)
							}
							if err := push(ctx, batch); err != nil {
								errs <- err
								return
							}
						}
					})
				}
				for sent := 0; sent < b.N; sent += traceBenchBatch {
					batches <- min(traceBenchBatch, b.N-sent)
				}
				close(batches)
				wg.Wait()
				b.StopTimer()
				close(errs)
				for err := range errs {
					require.NoError(b, err)
				}
				elapsed := b.Elapsed()
				require.Equal(b, inSpans, outSpans.Load(), "spans out != spans in")
				b.ReportMetric(float64(inSpans)/elapsed.Seconds(), "spans/s")
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "records/s")
				b.ReportMetric(float64(inBytes)/elapsed.Seconds()/1e6, "in_MB/s")
				b.ReportMetric(float64(outBytes.Load())/elapsed.Seconds()/1e6, "out_MB/s")
				live, inuse := peakHeap()
				b.ReportMetric(live, "peak_live_MB")
				b.ReportMetric(inuse, "peak_heap_MB")

				require.NoError(b, stream.StopWithin(30*time.Second))
				cancel()
				requireCleanRun(b, <-runErr)
			})
		}
	}
}

func BenchmarkIntegrationTraceExport(b *testing.B) {
	integration.CheckSkip(b)
	env := startEnv(b)
	md, schema := compileExportRequest(b)
	encoders := map[string]func(json.RawMessage) []byte{}
	for _, topic := range []string{gatewayTopic, agentTopic} {
		ss, err := env.sr.CreateSchema(b.Context(), topic+"-value", sr.Schema{Schema: schema, Type: sr.TypeProtobuf})
		require.NoError(b, err)
		encoders[topic] = exportRequestEncoder(b, md, ss.ID)
	}
	records := loadTraceBenchRecords(b, func(topic string, value json.RawMessage) []byte { return encoders[topic](value) })

	b.Run("s3", func(b *testing.B) {
		spans, inBytes := env.seedTraceRecords(b, records, b.N)
		id := fmt.Sprintf("trace-bench-%d-%d", b.N, time.Now().UnixNano())
		inputs := env.traceInputs(id)
		maps.Copy(inputs, map[string]string{
			"secrets.TRACE_EXPORT_S3_BUCKET":             bucket,
			"secrets.TRACE_EXPORT_S3_REGION":             s3Region,
			"secrets.TRACE_EXPORT_S3_PREFIX":             id,
			"secrets.TRACE_EXPORT_S3_ENDPOINT":           "http://localhost:" + env.s3Port,
			"secrets.TRACE_EXPORT_S3_FORCE_PATH_STYLE":   "true",
			"secrets.TRACE_EXPORT_AWS_ACCESS_KEY_ID":     "xxxxx",
			"secrets.TRACE_EXPORT_AWS_SECRET_ACCESS_KEY": "xxxxx",
			"secrets.TRACE_EXPORT_S3_BATCH_PERIOD":       "1s",
		})
		benchTraceExport(b, exports.TraceExportS3Config, inputs, spans, inBytes, func() int {
			return env.countRecordsInKeysMatching(b, id, traceObjectKeyRE)
		})
		b.ReportMetric(float64(len(env.listObjects(b, id))), "objects")
	})

	b.Run("otlp_http", func(b *testing.B) {
		spans, inBytes := env.seedTraceRecords(b, records, b.N)
		target := newCountingOTLPTarget(b)
		inputs := env.traceInputs(fmt.Sprintf("trace-bench-%d-%d", b.N, time.Now().UnixNano()))
		inputs["secrets.TRACE_EXPORT_HTTP_ENDPOINT"] = target.server.URL
		inputs["secrets.TRACE_EXPORT_HTTP_AUTHORIZATION"] = traceAuthorization
		inputs["secrets.TRACE_EXPORT_HTTP_BATCH_PERIOD"] = "1s"
		benchTraceExport(b, exports.TraceExportOTLPHTTPConfig, inputs, spans, inBytes, func() int {
			return int(target.spans.Load())
		})
		b.ReportMetric(float64(target.requests.Load()), "requests")
		b.ReportMetric(float64(target.bytes.Load())/1e6, "sent_MB")
	})
}

// seedTraceRecords recreates both topics and loads them with n records, cycling
// through the fixtures. Returns the spans and bytes of protobuf loaded.
func (e *testEnv) seedTraceRecords(b *testing.B, records []traceBenchRecord, n int) (spans int, inBytes int64) {
	b.Helper()
	// Fresh topics, so this run's consumer group reads exactly n records.
	admin := kadm.NewClient(e.kafka)
	_, err := admin.DeleteTopics(b.Context(), gatewayTopic, agentTopic)
	require.NoError(b, err)
	require.Eventually(b, func() bool {
		resp, err := admin.CreateTopics(b.Context(), 3, 1, map[string]*string{"max.message.bytes": new("6291456")}, gatewayTopic, agentTopic)
		if err != nil {
			return false
		}
		for _, r := range resp {
			if r.Err != nil {
				return false
			}
		}
		return len(resp) == 2
	}, 30*time.Second, 200*time.Millisecond, "recreating the trace topics")

	producer, err := kgo.NewClient(e.kafkaOpts()...)
	require.NoError(b, err)
	defer producer.Close()
	const chunk = 1000
	for sent := 0; sent < n; sent += chunk {
		recs := make([]*kgo.Record, min(chunk, n-sent))
		for i := range recs {
			src := records[(sent+i)%len(records)]
			recs[i] = &kgo.Record{Topic: src.topic, Key: src.key, Value: src.value}
			spans += src.spans
			inBytes += int64(len(src.value))
		}
		require.NoError(b, producer.ProduceSync(b.Context(), recs...).FirstErr())
	}
	return spans, inBytes
}

// benchTraceExport times a config exporting a pre-loaded backlog until
// exported reports every span has arrived.
func benchTraceExport(b *testing.B, config string, inputs map[string]string, spans int, inBytes int64, exported func() int) {
	b.Helper()
	stream, logs := buildTraceStream(b, config, inputs)
	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()
	runErr := make(chan error, 1)

	peakHeap := sampleHeap()
	b.ResetTimer()
	go func() { runErr <- stream.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Minute)
	for got := 0; got < spans; got = exported() {
		if time.Now().After(deadline) {
			b.Fatalf("only %d of %d spans exported before the deadline; pipeline logs:\n%s", got, spans, logs.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	b.StopTimer()
	elapsed := b.Elapsed()
	b.ReportMetric(float64(spans)/elapsed.Seconds(), "spans/s")
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "records/s")
	b.ReportMetric(float64(inBytes)/elapsed.Seconds()/1e6, "in_MB/s")
	live, inuse := peakHeap()
	b.ReportMetric(live, "peak_live_MB")
	b.ReportMetric(inuse, "peak_heap_MB")
	b.Logf("%d records holding %d spans (%d bytes of protobuf) exported in %s", b.N, spans, inBytes, elapsed)

	require.NoError(b, stream.StopWithin(30*time.Second), "a healthy pipeline must stop cleanly")
	cancel()
	requireCleanRun(b, <-runErr)
}

// countingOTLPTarget is an OTLP/HTTP trace endpoint that counts what it is
// sent without parsing it, so it costs the benchmark as little as possible.
type countingOTLPTarget struct {
	server                 *httptest.Server
	spans, requests, bytes atomic.Int64
}

func newCountingOTLPTarget(t testing.TB) *countingOTLPTarget {
	t.Helper()
	target := &countingOTLPTarget{}
	target.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Counts "spanId" keys, so it needs JSON requests and spans without
		// links, which is what the benchmark sends. A parent is
		// "parentSpanId", which the quoted form does not match.
		target.spans.Add(int64(bytes.Count(body, []byte(`"spanId"`))))
		target.requests.Add(1)
		target.bytes.Add(int64(len(body)))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(target.server.Close)
	return target
}
