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
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
)

// TestTraceProcessors runs each trace config's pipeline processors in-process,
// with an in-memory schema registry and no broker or destination, over the
// fixtures and over records the fixtures do not contain.
func TestTraceProcessors(t *testing.T) {
	md, schema := compileExportRequest(t)
	const (
		schemaID      = 1
		otherSchemaID = 2
		otherSchema   = `syntax = "proto3"; message Other { string name = 1; }`
	)
	srURL := runMockSchemaRegistries(t, map[int]string{schemaID: schema, otherSchemaID: otherSchema})
	encode := exportRequestEncoder(t, md, schemaID)

	fixtures := append(
		loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic),
		loadTraceFixtures(t, "testdata/traces/agent-requests.jsonl", agentTopic)...,
	)
	expected := expectedSpans(t, md, fixtures)

	// A span with nothing optional on it: no resource, scope, attributes,
	// parent, events or status.
	const bare = `{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","span_id":"AAECAwQFBgc=","name":"bare","end_time_unix_nano":"1796026045000000000"}]}]}]}`
	bareFixture := traceFixture{Value: json.RawMessage(bare), topic: gatewayTopic}
	bareExpected := expectedSpans(t, md, []traceFixture{bareFixture})
	require.Len(t, bareExpected, 1)

	for _, tc := range []struct {
		name         string
		config       string
		metadataOnly bool
		want         func(e expectedSpan, metadataOnly bool) map[string]any
		check        func(t *testing.T, got processed, line map[string]any)
	}{
		{
			name:   "s3",
			config: exports.TraceExportS3Config,
			want:   expectedSpan.s3Line,
			check: func(t *testing.T, got processed, line map[string]any) {
				assert.Equal(t, hourPartition(t, line), got.meta["time_partition"])
			},
		},
		{
			name:         "s3 metadata mode",
			config:       exports.TraceExportS3Config,
			metadataOnly: true,
			want:         expectedSpan.s3Line,
		},
		{
			name:   "otlp http",
			config: exports.TraceExportOTLPHTTPConfig,
			want:   expectedSpan.httpMessage,
			check: func(t *testing.T, got processed, _ map[string]any) {
				assert.Equal(t, "trace", got.meta["otel_signal_type"], "the otlp_http output needs the signal type")
			},
		},
		{
			name:         "otlp http metadata mode",
			config:       exports.TraceExportOTLPHTTPConfig,
			metadataOnly: true,
			want:         expectedSpan.httpMessage,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := map[string]string{
				"REDPANDA_SCHEMA_REGISTRY_URL":        srURL,
				"secrets.TRACE_EXPORT_KAFKA_USERNAME": kafkaUser,
				"secrets.TRACE_EXPORT_KAFKA_PASSWORD": kafkaPass,
			}
			if tc.metadataOnly {
				inputs["secrets.TRACE_EXPORT_CONTENT_MODE"] = "metadata"
			}
			run := func(t *testing.T, topic string, values ...[]byte) []processed {
				t.Helper()
				return runTraceProcessors(t, tc.config, inputs, topic, values...)
			}
			// requireSpans checks the messages are exactly the wanted spans.
			requireSpans := func(t *testing.T, got []processed, want map[string]expectedSpan) {
				t.Helper()
				require.Len(t, got, len(want))
				for _, msg := range got {
					require.NoError(t, msg.err)
					var line map[string]any
					require.NoError(t, json.Unmarshal(msg.content, &line))
					id := spanIDOf(t, line)
					require.Contains(t, want, id, "unexpected span %s", id)
					assert.Equal(t, tc.want(want[id], tc.metadataOnly), line, "span %s", id)
					if tc.check != nil {
						tc.check(t, msg, line)
					}
				}
			}

			t.Run("fixtures", func(t *testing.T) {
				for _, topic := range []string{gatewayTopic, agentTopic} {
					var values [][]byte
					want := map[string]expectedSpan{}
					for _, fx := range fixtures {
						if fx.topic == topic {
							values = append(values, encode(fx.Value))
							maps.Copy(want, expectedSpans(t, md, []traceFixture{fx}))
						}
					}
					requireSpans(t, run(t, topic, values...), want)
				}
				assert.NotEmpty(t, expected)
			})

			t.Run("span with nothing optional", func(t *testing.T) {
				requireSpans(t, run(t, gatewayTopic, encode(bareFixture.Value)), bareExpected)
			})

			t.Run("attributes on the scope, events and links", func(t *testing.T) {
				const nested = `{"resource_spans":[{"resource":{"attributes":[{"key":"redpanda.tenant_id","value":{"string_value":"t"}},{"key":"service.name","value":{"string_value":"svc"}}]},"scope_spans":[{"scope":{"name":"lib","attributes":[{"key":"redpanda.scope_internal","value":{"string_value":"s"}},{"key":"lib.kept","value":{"string_value":"k"}}]},"spans":[{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","span_id":"CAkKCwwNDg8=","name":"nested","end_time_unix_nano":"1796026045000000000","attributes":[{"value":{"string_value":"attribute with no key"}}],"events":[{"name":"with","time_unix_nano":"1796026044000000000","attributes":[{"key":"redpanda.event_internal","value":{"string_value":"e"}},{"key":"event.kept","value":{"string_value":"k"}}]},{"name":"without","time_unix_nano":"1796026044000000000"}],"links":[{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","span_id":"AAECAwQFBgc=","attributes":[{"key":"redpanda.link_internal","value":{"string_value":"l"}}]}]}]}]}]}`
				fx := traceFixture{Value: json.RawMessage(nested), topic: gatewayTopic}
				got := run(t, gatewayTopic, encode(fx.Value))
				requireSpans(t, got, expectedSpans(t, md, []traceFixture{fx}))
				// Whatever the expectation code does, nothing internal may
				// be left anywhere in the output.
				assert.NotContains(t, string(got[0].content), "redpanda.")
				assert.Contains(t, string(got[0].content), "lib.kept")
			})

			t.Run("span without an id fails its whole record", func(t *testing.T) {
				// One span the later steps could not handle must fail the
				// record before it is split, so its good spans are not
				// exported on every retry.
				const partial = `{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","span_id":"AAECAwQFBgc=","name":"good","end_time_unix_nano":"1796026045000000000"},{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","name":"no span id","end_time_unix_nano":"1796026045000000000"}]}]}]}`
				got := run(t, gatewayTopic, encode(json.RawMessage(partial)))
				require.Len(t, got, 1, "the record must stay one message")
				assert.ErrorContains(t, got[0].err, "without a trace_id or span_id")
			})

			t.Run("unknown content mode", func(t *testing.T) {
				// Anything but the two known values must export nothing, not
				// fall back to exporting content.
				// An empty value is not in the list: Connect reads it as unset,
				// which gives the default.
				for _, mode := range []string{"Metadata", "metadata ", "metadata-only", "off"} {
					bad := maps.Clone(inputs)
					bad["secrets.TRACE_EXPORT_CONTENT_MODE"] = mode
					got := runTraceProcessors(t, tc.config, bad, gatewayTopic, encode(fixtures[0].Value), encode(json.RawMessage(`{}`)))
					require.Len(t, got, 2, "mode %q", mode)
					for _, msg := range got {
						assert.ErrorContains(t, msg.err, "TRACE_EXPORT_CONTENT_MODE must be full or metadata", "mode %q", mode)
					}
				}
			})

			t.Run("request with no spans", func(t *testing.T) {
				// Nothing to export and nothing to fail on.
				assert.Empty(t, run(t, gatewayTopic, encode(json.RawMessage(`{}`))))
				assert.Empty(t, run(t, gatewayTopic, encode(json.RawMessage(`{"resource_spans":[{"scope_spans":[{}]}]}`))))
			})

			t.Run("undecodable record among good ones", func(t *testing.T) {
				// The bad record must come out flagged and untouched, so the
				// output rejects it; the records either side are unaffected.
				const garbage = "not a framed export request"
				got := run(t, gatewayTopic, encode(bareFixture.Value), []byte(garbage), encode(fixtures[0].Value))
				var failed []processed
				var good []processed
				for _, msg := range got {
					if msg.err != nil {
						failed = append(failed, msg)
					} else {
						good = append(good, msg)
					}
				}
				require.Len(t, failed, 1)
				assert.Equal(t, garbage, string(failed[0].content))
				assert.ErrorContains(t, failed[0].err, "magic byte", "the first error, from the decode step, must be the one kept")
				want := maps.Clone(bareExpected)
				maps.Copy(want, expectedSpans(t, md, []traceFixture{fixtures[0]}))
				requireSpans(t, good, want)
			})

			t.Run("record that is not an export request", func(t *testing.T) {
				// A record that decodes under some other schema must fail
				// loudly, not be taken for a request with no spans.
				other := append([]byte{0, 0, 0, 0, otherSchemaID, 0}, 0x0a, 0x01, 'x') // Other{name: "x"}
				got := run(t, gatewayTopic, other)
				require.Len(t, got, 1)
				assert.ErrorContains(t, got[0].err, "record is not an OTLP export request")
			})
		})
	}
}

// runMockSchemaRegistries serves protobuf schemas by id, which is all
// schema_registry_decode asks of the registry.
func runMockSchemaRegistries(t testing.TB, schemas map[int]string) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/schemas/ids/"))
		schema, ok := schemas[id]
		if err != nil || !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_ = json.NewEncoder(w).Encode(map[string]any{"schema": schema, "schemaType": "PROTOBUF"})
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

// httpMessage is the span as the OTLP/HTTP config's processors leave it for
// the output: the flat span as protojson, ids still base64.
func (e expectedSpan) httpMessage(metadataOnly bool) map[string]any {
	line := e.stripped(metadataOnly)
	delete(line, "source_topic")
	return line
}

// spanIDOf returns a processed span's id as hex, whichever form the config
// left it in.
func spanIDOf(t *testing.T, line map[string]any) string {
	t.Helper()
	id := stringOr(line["span_id"], "")
	require.NotEmpty(t, id, "message without span_id: %v", line)
	// Eight bytes are 16 characters as hex and 12 as base64.
	if len(id) == 16 {
		return id
	}
	raw, err := base64.StdEncoding.DecodeString(id)
	require.NoError(t, err, "span_id %q", id)
	return hex.EncodeToString(raw)
}

// runTraceProcessors pushes values through a config's pipeline processors as
// one batch of records from the given topic and returns what comes out.
func runTraceProcessors(t *testing.T, config string, inputs map[string]string, topic string, values ...[]byte) []processed {
	t.Helper()
	sb := service.NewStreamBuilder()
	sb.SetLogger(slog.New(slog.DiscardHandler))
	sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
		v, ok := inputs[key]
		return v, ok
	})
	push, err := sb.AddBatchProducerFunc()
	require.NoError(t, err)
	for _, p := range traceProcessors(t, config, false) {
		require.NoError(t, sb.AddProcessorYAML(p))
	}
	var mu sync.Mutex
	var out []processed
	require.NoError(t, sb.AddBatchConsumerFunc(func(_ context.Context, batch service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, m := range batch {
			content, err := m.AsBytes()
			if err != nil {
				return err
			}
			meta := map[string]string{}
			_ = m.MetaWalk(func(k, v string) error {
				meta[k] = v
				return nil
			})
			out = append(out, processed{content: content, err: m.GetError(), meta: meta})
		}
		return nil
	}))
	stream, err := sb.Build()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- stream.Run(ctx) }()

	batch := make(service.MessageBatch, len(values))
	for i, v := range values {
		batch[i] = service.NewMessage(v)
		batch[i].MetaSetMut("kafka_topic", topic)
		batch[i].MetaSetMut("kafka_partition", 0)
		batch[i].MetaSetMut("kafka_offset", i)
	}
	require.NoError(t, push(ctx, batch))
	require.NoError(t, stream.StopWithin(30*time.Second))
	cancel()
	requireCleanRun(t, <-runErr)

	mu.Lock()
	defer mu.Unlock()
	return out
}

// traceProcessors returns a trace config's pipeline processors as YAML
// documents in execution order, followed by its output's batch processors
// when withBatching is set.
func traceProcessors(t testing.TB, config string, withBatching bool) []string {
	t.Helper()
	var conf struct {
		Pipeline struct {
			Processors []yaml.Node `yaml:"processors"`
		} `yaml:"pipeline"`
		Output struct {
			RejectErrored map[string]struct {
				Batching struct {
					Processors []yaml.Node `yaml:"processors"`
				} `yaml:"batching"`
			} `yaml:"reject_errored"`
		} `yaml:"output"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(config), &conf))
	nodes := conf.Pipeline.Processors
	require.NotEmpty(t, nodes, "no processors found in the config")
	if withBatching {
		for _, out := range conf.Output.RejectErrored {
			nodes = append(nodes, out.Batching.Processors...)
		}
	}
	docs := make([]string, len(nodes))
	for i, n := range nodes {
		doc, err := yaml.Marshal(&n)
		require.NoError(t, err)
		docs[i] = string(doc)
	}
	return docs
}
