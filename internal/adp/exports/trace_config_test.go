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
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
	"github.com/redpanda-data/connect/v4/internal/plugins"

	_ "github.com/redpanda-data/connect/v4/public/components/otlp"
)

// traceRequiredInputs is the minimum both trace export pipelines are given:
// the variables Redpanda Cloud injects into every pipeline pod plus the
// secrets they share.
var traceRequiredInputs = map[string]string{
	"REDPANDA_BROKERS":                        "broker-0.example.com:9092,broker-1.example.com:9092",
	"REDPANDA_SCHEMA_REGISTRY_URL":            "https://schema-registry.example.com",
	"REDPANDA_TLS_ENABLED":                    "true",
	"REDPANDA_PIPELINE_ID":                    "cv8n2k4m6p8r0t2v4x6z",
	"secrets.TRACE_EXPORT_GATEWAY_TOPIC":      "gateway-traces",
	"secrets.TRACE_EXPORT_AGENT_TOPIC":        "agent-traces",
	"secrets.TRACE_EXPORT_KAFKA_USERNAME":     "u",
	"secrets.TRACE_EXPORT_KAFKA_PASSWORD":     "p",
	"secrets.TRACE_EXPORT_S3_BUCKET":          "acme-corp-traces",
	"secrets.TRACE_EXPORT_S3_REGION":          "eu-central-1",
	"secrets.TRACE_EXPORT_HTTP_ENDPOINT":      "https://otlp.example.com/api/public/otel",
	"secrets.TRACE_EXPORT_HTTP_AUTHORIZATION": "Basic cGs6c2s=",
}

// TestTraceConfigsBuildWithRequiredInputsOnly lints and builds each trace
// export pipeline with nothing but its required inputs, so every optional
// ${secrets.X:default} falls back to its default and the resulting config is
// one Connect accepts.
func TestTraceConfigsBuildWithRequiredInputsOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		config string
		extra  map[string]string
	}{
		"otlp http": {config: exports.TraceExportOTLPHTTPConfig},
		"s3 with static keys": {
			config: exports.TraceExportS3Config,
			extra: map[string]string{
				"secrets.TRACE_EXPORT_AWS_ACCESS_KEY_ID":     "AKIA",
				"secrets.TRACE_EXPORT_AWS_SECRET_ACCESS_KEY": "s",
			},
		},
		"s3 with assumed role": {
			config: exports.TraceExportS3Config,
			extra: map[string]string{
				"secrets.TRACE_EXPORT_AWS_ROLE_ARN":         "arn:aws:iam::123456789012:role/redpanda-trace-export",
				"secrets.TRACE_EXPORT_AWS_ROLE_EXTERNAL_ID": "d3k9q0s1f2g3h4j5k6l0",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.NotContains(t, tc.config, "{{", "config must be static, not a template")

			inputs := maps.Clone(traceRequiredInputs)
			maps.Copy(inputs, tc.extra)
			sb := service.NewStreamBuilder()
			sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
				v, ok := inputs[key]
				return v, ok
			})
			require.NoError(t, sb.SetYAML(tc.config))

			_, err := sb.Build()
			require.NoError(t, err)
		})
	}
}

// TestTraceConfigsUseOnlyCloudComponents checks every component the trace
// export configs use is available in the Redpanda Cloud distribution, per
// internal/plugins/info.csv, since that is where they run.
func TestTraceConfigsUseOnlyCloudComponents(t *testing.T) {
	shared := []string{"try", "schema_registry_decode", "mapping", "unarchive", "switch", "log"}
	for name, tc := range map[string]struct {
		config string
		used   map[plugins.TypeName][]string
	}{
		"otlp http": {
			config: exports.TraceExportOTLPHTTPConfig,
			used: map[plugins.TypeName][]string{
				plugins.TypeInput:     {"redpanda"},
				plugins.TypeProcessor: append(slices.Clone(shared), "branch", "cache", "split"),
				plugins.TypeOutput:    {"reject_errored", "broker", "fallback", "switch", "retry", "reject", "otlp_http"},
				plugins.TypeCache:     {"memory"},
			},
		},
		"s3": {
			config: exports.TraceExportS3Config,
			used: map[plugins.TypeName][]string{
				plugins.TypeInput:     {"redpanda"},
				plugins.TypeProcessor: append(slices.Clone(shared), "group_by_value", "archive", "compress"),
				plugins.TypeOutput:    {"reject_errored", "aws_s3"},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			for typ, names := range tc.used {
				cloud := plugins.PluginNamesForCloud(typ)
				for _, component := range names {
					// Keep the list honest: each name must actually appear in
					// the config as a component key.
					assert.Contains(t, tc.config, component+":", "%s %s is listed here but not used by the config", typ, component)
					assert.True(t, slices.Contains(cloud, component), "%s %s is not available in the cloud distribution", typ, component)
				}
			}
			// And the reverse: every key that ends a line is either a
			// component covered above or a known structural key.
			for line := range strings.SplitSeq(tc.config, "\n") {
				trimmed := strings.TrimSpace(line)
				if !strings.HasSuffix(trimmed, ":") || strings.HasPrefix(trimmed, "#") {
					continue
				}
				key := strings.TrimSuffix(strings.TrimPrefix(trimmed, "- "), ":")
				if _, known := traceStructuralKeys[key]; known {
					continue
				}
				found := false
				for _, names := range tc.used {
					found = found || slices.Contains(names, key)
				}
				assert.True(t, found, "component %q in the config is not covered by this test", key)
			}
		})
	}
}

// traceStructuralKeys are the non-component keys in the trace export configs
// that end a line.
var traceStructuralKeys = map[string]struct{}{
	"input": {}, "pipeline": {}, "processors": {}, "output": {}, "tls": {}, "sasl": {},
	"basic_auth": {}, "protobuf": {}, "credentials": {}, "batching": {}, "topics": {},
	"unordered_processing": {}, "headers": {}, "outputs": {}, "cache_resources": {}, "init_values": {},
	"cases": {},
}
