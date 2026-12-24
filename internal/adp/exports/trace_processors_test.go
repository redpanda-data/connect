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
	"io"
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
	"github.com/redpanda-data/connect/v4/internal/license"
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
				if tc.config == exports.TraceExportS3Config {
					// A link's ids are hex in a line, like the span's own.
					assert.Contains(t, string(got[0].content), `"span_id":"0001020304050607","trace_id":"000102030405060708090a0b0c0d0e0f"}]`)
				}
			})

			t.Run("span ending just before the hour", func(t *testing.T) {
				// 50 ns before 09:00:00 UTC. Nanoseconds this large lose
				// that much precision as a float, which would round the
				// span into the next hour.
				const late = `{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","span_id":"GBkaGxwdHh8=","name":"late","end_time_unix_nano":"1796029199999999950"}]}]}]}`
				fx := traceFixture{Value: json.RawMessage(late), topic: gatewayTopic}
				got := run(t, gatewayTopic, encode(fx.Value))
				requireSpans(t, got, expectedSpans(t, md, []traceFixture{fx}))
				if tc.config == exports.TraceExportS3Config {
					assert.Equal(t, "year=2026/month=11/day=30/hour=08", got[0].meta["time_partition"])
				}
			})

			t.Run("span that has not ended", func(t *testing.T) {
				// No end time: the S3 config files it by its start time, not
				// under 1970.
				const open = `{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":"AAECAwQFBgcICQoLDA0ODw==","span_id":"EBESExQVFhc=","name":"open","start_time_unix_nano":"1796026045000000000"}]}]}]}`
				fx := traceFixture{Value: json.RawMessage(open), topic: gatewayTopic}
				got := run(t, gatewayTopic, encode(fx.Value))
				requireSpans(t, got, expectedSpans(t, md, []traceFixture{fx}))
				if tc.config == exports.TraceExportS3Config {
					assert.Equal(t, "year=2026/month=11/day=30/hour=08", got[0].meta["time_partition"])
				}
			})

			t.Run("internal prefixes from the secret", func(t *testing.T) {
				// A list with spaces and an empty entry: the empty entry
				// must not be read as a prefix that matches everything.
				custom := maps.Clone(inputs)
				custom["secrets.TRACE_EXPORT_INTERNAL_ATTRIBUTE_PREFIXES"] = "gen_ai., ,http."
				got := runTraceProcessors(t, tc.config, custom, gatewayTopic, encode(fixtures[0].Value))
				require.NotEmpty(t, got)
				var all strings.Builder
				for _, msg := range got {
					require.NoError(t, msg.err)
					all.Write(msg.content)
				}
				assert.NotContains(t, all.String(), `"key":"gen_ai.`)
				assert.NotContains(t, all.String(), `"key":"http.`)
				assert.Contains(t, all.String(), `"key":"redpanda.`, "the default prefixes are replaced, not added to")
				assert.Contains(t, all.String(), `"key":"url.`, "an empty entry in the list must not match every key")

				// A list with no usable entry removes nothing, and a quote in
				// an entry is part of the prefix, not of the mapping.
				for _, list := range []string{" , ", `no"such.,other\.`} {
					custom["secrets.TRACE_EXPORT_INTERNAL_ATTRIBUTE_PREFIXES"] = list
					all.Reset()
					for _, msg := range runTraceProcessors(t, tc.config, custom, gatewayTopic, encode(fixtures[0].Value)) {
						require.NoError(t, msg.err, "prefixes %q", list)
						all.Write(msg.content)
					}
					assert.Contains(t, all.String(), `"key":"redpanda.`, "prefixes %q", list)
					assert.Contains(t, all.String(), `"key":"gen_ai.`, "prefixes %q", list)
				}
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
				for _, mode := range []string{"Metadata", "metadata ", "metadata-only", "off", `metadata" || "full`, `full\`} {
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

// TestTraceResourceAttributes checks the OTLP/HTTP config sets the configured
// resource attributes on every span, and what it does with a value that is
// malformed or hostile. The value reaches a mapping by text substitution, so
// the cases include ones that would change the mapping if it were not held
// in a raw literal.
func TestTraceResourceAttributes(t *testing.T) {
	md, schema := compileExportRequest(t)
	srURL := runMockSchemaRegistries(t, map[int]string{1: schema})
	encode := exportRequestEncoder(t, md, 1)
	fixtures := loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic)
	var values [][]byte
	for _, fx := range fixtures {
		values = append(values, encode(fx.Value))
	}

	for _, tc := range []struct {
		name   string
		secret string
		mode   string
		// want is every configured key and its value. absent are keys that
		// must not be on the resource.
		want   map[string]string
		absent []string
	}{
		{
			name:   "pairs with spaces, an equals sign in a value and an entry that is not a pair",
			secret: "openinference.project.name=my project, equation=a=b,not a pair",
			want:   map[string]string{"openinference.project.name": "my project", "equation": "a=b"},
			absent: []string{"not a pair"},
		},
		{
			name:   "replaces an attribute the span already has",
			secret: "service.name=replaced",
			want:   map[string]string{"service.name": "replaced"},
		},
		{
			name:   "last pair for a key wins",
			secret: "a=1,b=x,a=2",
			want:   map[string]string{"a": "2", "b": "x"},
		},
		{
			name:   "pair with no key is ignored, empty value is kept",
			secret: "=no key,empty=",
			want:   map[string]string{"empty": ""},
			absent: []string{""},
		},
		{
			name:   "quotes, backslashes, interpolation syntax and mapping code are text",
			secret: `q=say "hi",back=sl\ash,i=${! meta("kafka_topic") },code=x" + "y,raw=b""" + "c" + """`,
			want:   map[string]string{"q": `say "hi"`, "back": `sl\ash`, "i": `${! meta("kafka_topic") }`, "code": `x" + "y`, "raw": `b""" + "c" + """`},
		},
		{
			name:   "keys and values are percent-decoded, and what does not decode is kept",
			secret: "name=Bob%27s project%2C EU,eq=a%3Db,pct=100%,plus=a+b,sp%20ace=v",
			want:   map[string]string{"name": "Bob's project, EU", "eq": "a=b", "pct": "100%", "plus": "a+b", "sp ace": "v"},
		},
		{
			name:   "a comma that is not encoded ends the value",
			secret: "name=one,two",
			want:   map[string]string{"name": "one"},
			absent: []string{"two"},
		},
		{
			name:   "set in metadata mode too",
			secret: "openinference.project.name=p",
			mode:   "metadata",
			want:   map[string]string{"openinference.project.name": "p"},
		},
		{
			name:   "an internal key given on purpose is kept",
			secret: "redpanda.kept=yes",
			want:   map[string]string{"redpanda.kept": "yes"},
		},
		{
			name:   "nothing configured",
			absent: []string{""},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := map[string]string{
				"REDPANDA_SCHEMA_REGISTRY_URL":        srURL,
				"secrets.TRACE_EXPORT_KAFKA_USERNAME": kafkaUser,
				"secrets.TRACE_EXPORT_KAFKA_PASSWORD": kafkaPass,
			}
			if tc.secret != "" {
				inputs["secrets.TRACE_EXPORT_RESOURCE_ATTRIBUTES"] = tc.secret
			}
			if tc.mode != "" {
				inputs["secrets.TRACE_EXPORT_CONTENT_MODE"] = tc.mode
			}
			got := runTraceProcessors(t, exports.TraceExportOTLPHTTPConfig, inputs, gatewayTopic, values...)
			require.NotEmpty(t, got)
			for _, msg := range got {
				require.NoError(t, msg.err)
				var span struct {
					Resource struct {
						Attributes []struct {
							Key   string `json:"key"`
							Value struct {
								String string `json:"string_value"`
							} `json:"value"`
						} `json:"attributes"`
					} `json:"resource"`
				}
				require.NoError(t, json.Unmarshal(msg.content, &span))
				seen := map[string][]string{}
				for _, a := range span.Resource.Attributes {
					seen[a.Key] = append(seen[a.Key], a.Value.String)
				}
				for k, v := range tc.want {
					assert.Equal(t, []string{v}, seen[k], "resource attribute %q", k)
				}
				for _, k := range tc.absent {
					assert.NotContains(t, seen, k)
				}
			}
		})
	}

	t.Run("an apostrophe in the value stops the config from loading", func(t *testing.T) {
		// The value sits in a single-quoted YAML string, which an apostrophe
		// closes. The pipeline must refuse to start, not run with part of
		// the value.
		inputs := maps.Clone(traceRequiredInputs)
		inputs["secrets.TRACE_EXPORT_RESOURCE_ATTRIBUTES"] = `team=o'brien, other: value`
		sb := service.NewStreamBuilder()
		sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
			v, ok := inputs[key]
			return v, ok
		})
		err := sb.SetYAML(exports.TraceExportOTLPHTTPConfig)
		if err == nil {
			_, err = sb.Build()
		}
		require.Error(t, err)
	})

	t.Run("the s3 config does not use it", func(t *testing.T) {
		inputs := map[string]string{
			"REDPANDA_SCHEMA_REGISTRY_URL":             srURL,
			"secrets.TRACE_EXPORT_KAFKA_USERNAME":      kafkaUser,
			"secrets.TRACE_EXPORT_KAFKA_PASSWORD":      kafkaPass,
			"secrets.TRACE_EXPORT_RESOURCE_ATTRIBUTES": "openinference.project.name=p",
		}
		for _, msg := range runTraceProcessors(t, exports.TraceExportS3Config, inputs, gatewayTopic, values[0]) {
			require.NoError(t, msg.err)
			assert.NotContains(t, string(msg.content), "openinference.project.name")
		}
	})
}

// TestTraceHTTPAuthorizationIsSentAsText runs the OTLP/HTTP config's
// processors and output against a local endpoint. The Authorization value is
// text a customer sets, so interpolation syntax in it must arrive as it is.
func TestTraceHTTPAuthorizationIsSentAsText(t *testing.T) {
	const authorization = `Bearer ${! batch_size() }`

	md, schema := compileExportRequest(t)
	srURL := runMockSchemaRegistries(t, map[int]string{1: schema})
	fixtures := loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic)
	require.NotEmpty(t, fixtures)
	value := exportRequestEncoder(t, md, 1)(fixtures[0].Value)

	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case got <- r.Header.Get("Authorization"):
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)

	inputs := map[string]string{
		"REDPANDA_SCHEMA_REGISTRY_URL":            srURL,
		"secrets.TRACE_EXPORT_KAFKA_USERNAME":     kafkaUser,
		"secrets.TRACE_EXPORT_KAFKA_PASSWORD":     kafkaPass,
		"secrets.TRACE_EXPORT_HTTP_ENDPOINT":      srv.URL,
		"secrets.TRACE_EXPORT_HTTP_AUTHORIZATION": authorization,
		"secrets.TRACE_EXPORT_HTTP_BATCH_COUNT":   "1",
	}
	sb := service.NewStreamBuilder()
	sb.SetLogger(slog.New(slog.DiscardHandler))
	sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
		v, ok := inputs[key]
		return v, ok
	})
	push, err := sb.AddBatchProducerFunc()
	require.NoError(t, err)
	addTraceProcessors(t, sb, exports.TraceExportOTLPHTTPConfig, false)
	var conf struct {
		Output yaml.Node `yaml:"output"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(exports.TraceExportOTLPHTTPConfig), &conf))
	output, err := yaml.Marshal(&conf.Output)
	require.NoError(t, err)
	require.NoError(t, sb.AddOutputYAML(string(output)))

	stream, err := sb.Build()
	require.NoError(t, err)
	license.InjectTestService(stream.Resources())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- stream.Run(ctx) }()

	msg := service.NewMessage(value)
	msg.MetaSetMut("kafka_topic", gatewayTopic)
	msg.MetaSetMut("kafka_partition", 0)
	msg.MetaSetMut("kafka_offset", 0)
	require.NoError(t, push(ctx, service.MessageBatch{msg}))
	require.NoError(t, stream.StopWithin(30*time.Second))
	cancel()
	requireCleanRun(t, <-runErr)

	select {
	case header := <-got:
		assert.Equal(t, authorization, header)
	default:
		t.Fatal("the endpoint received no request")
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
	addTraceProcessors(t, sb, config, false)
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

// addTraceProcessors adds a trace config's pipeline processors to a stream
// in execution order, followed by its output's batch processors when
// withBatching is set, along with the cache resources they use.
func addTraceProcessors(t testing.TB, sb *service.StreamBuilder, config string, withBatching bool) {
	t.Helper()
	var conf struct {
		Caches   []yaml.Node `yaml:"cache_resources"`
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
	for _, n := range conf.Caches {
		doc, err := yaml.Marshal(&n)
		require.NoError(t, err)
		require.NoError(t, sb.AddCacheYAML(string(doc)))
	}
	for _, n := range nodes {
		doc, err := yaml.Marshal(&n)
		require.NoError(t, err)
		require.NoError(t, sb.AddProcessorYAML(string(doc)))
	}
}
