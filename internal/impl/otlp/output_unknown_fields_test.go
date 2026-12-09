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

package otlp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "buf.build/gen/go/redpandadata/otel/protocolbuffers/go/redpanda/otel/v1"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// outputUnderTest describes one of the two OTLP outputs and the input that
// can receive from it.
type outputUnderTest struct {
	name        string
	contentType string
	inputSpec   *service.ConfigSpec
	inputCtor   func(*service.ParsedConfig, *service.Resources) (service.BatchInput, error)
	outputSpec  *service.ConfigSpec
	outputCtor  func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, error)
}

func outputsUnderTest() []outputUnderTest {
	return []outputUnderTest{
		{
			name:       "otlp_grpc",
			inputSpec:  otlp.GRPCInputSpec(),
			inputCtor:  otlp.GRPCInputFromParsed,
			outputSpec: otlp.GRPCOutputSpec(),
			outputCtor: otlp.GRPCOutputFromParsed,
		},
		{
			name:        "otlp_http",
			contentType: "protobuf",
			inputSpec:   otlp.HTTPInputSpec(),
			inputCtor:   otlp.HTTPInputFromParsed,
			outputSpec:  otlp.HTTPOutputSpec(),
			outputCtor:  otlp.HTTPOutputFromParsed,
		},
	}
}

// jsonWithUnknownFields returns msg as JSON with a field the type does not
// have added at the top level and inside the nested resource.
func jsonWithUnknownFields(t *testing.T, msg proto.Message) []byte {
	t.Helper()

	b, err := protojson.Marshal(msg)
	require.NoError(t, err)

	var obj map[string]any
	require.NoError(t, json.Unmarshal(b, &obj))
	obj["fieldFromANewerSchema"] = "top level"

	resource, ok := obj["resource"].(map[string]any)
	require.True(t, ok, "test message has no resource")
	resource["fieldFromANewerSchema"] = map[string]any{"nested": []any{1, "two"}}

	b, err = json.Marshal(obj)
	require.NoError(t, err)
	return b
}

func TestOutputsDropUnknownJSONFields(t *testing.T) {
	span := createTestSpan()
	logRecord := createTestLogRecord()
	metric := createTestMetric()

	tests := []struct {
		signalType otlp.SignalType
		msg        proto.Message
		validateFn func(msgBytes []byte)
	}{
		{
			signalType: otlp.SignalTypeTrace,
			msg:        span,
			validateFn: func(msgBytes []byte) {
				var got pb.Span
				require.NoError(t, proto.Unmarshal(msgBytes, &got))
				assert.EqualExportedValues(t, span, &got)
			},
		},
		{
			signalType: otlp.SignalTypeLog,
			msg:        logRecord,
			validateFn: func(msgBytes []byte) {
				var got pb.LogRecord
				require.NoError(t, proto.Unmarshal(msgBytes, &got))
				assert.EqualExportedValues(t, logRecord, &got)
			},
		},
		{
			signalType: otlp.SignalTypeMetric,
			msg:        metric,
			validateFn: func(msgBytes []byte) {
				var got pb.Metric
				require.NoError(t, proto.Unmarshal(msgBytes, &got))
				assert.EqualExportedValues(t, metric, &got)
			},
		},
	}

	port, err := integration.GetFreePort()
	require.NoError(t, err)
	endpoint := "127.0.0.1:" + strconv.Itoa(port)

	for _, out := range outputsUnderTest() {
		t.Run(out.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.signalType.String(), func(t *testing.T) {
					msg := service.NewMessage(jsonWithUnknownFields(t, test.msg))
					msg.MetaSetMut(otlp.MetadataKeySignalType, test.signalType.String())

					testOutputMessage(t, endpoint, out.contentType, msg, test.signalType, test.validateFn,
						out.inputSpec, out.inputCtor, out.outputSpec, out.outputCtor)
				})
			}
		})
	}
}

// TestOutputsUnknownJSONEnumValues covers an enum value the type does not
// have. A name is dropped, so the field is sent as its zero value. A number
// is kept, as protobuf enums are open.
func TestOutputsUnknownJSONEnumValues(t *testing.T) {
	span := createTestSpan()
	require.Equal(t, pb.Span_SPAN_KIND_UNSPECIFIED, span.GetKind())
	logRecord := createTestLogRecord()
	logRecord.SeverityNumber = 99

	withField := func(msg proto.Message, field string, value any) []byte {
		b, err := protojson.Marshal(msg)
		require.NoError(t, err)
		var obj map[string]any
		require.NoError(t, json.Unmarshal(b, &obj))
		obj[field] = value
		b, err = json.Marshal(obj)
		require.NoError(t, err)
		return b
	}

	tests := []struct {
		name       string
		signalType otlp.SignalType
		body       []byte
		validateFn func(msgBytes []byte)
	}{
		{
			name:       "unknown name is dropped",
			signalType: otlp.SignalTypeTrace,
			body:       withField(span, "kind", "SPAN_KIND_FROM_A_NEWER_SCHEMA"),
			validateFn: func(msgBytes []byte) {
				var got pb.Span
				require.NoError(t, proto.Unmarshal(msgBytes, &got))
				assert.EqualExportedValues(t, span, &got)
			},
		},
		{
			name:       "unknown number is kept",
			signalType: otlp.SignalTypeLog,
			body:       withField(createTestLogRecord(), "severityNumber", 99),
			validateFn: func(msgBytes []byte) {
				var got pb.LogRecord
				require.NoError(t, proto.Unmarshal(msgBytes, &got))
				assert.EqualExportedValues(t, logRecord, &got)
			},
		},
	}

	port, err := integration.GetFreePort()
	require.NoError(t, err)
	endpoint := "127.0.0.1:" + strconv.Itoa(port)

	for _, out := range outputsUnderTest() {
		t.Run(out.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					msg := service.NewMessage(test.body)
					msg.MetaSetMut(otlp.MetadataKeySignalType, test.signalType.String())

					testOutputMessage(t, endpoint, out.contentType, msg, test.signalType, test.validateFn,
						out.inputSpec, out.inputCtor, out.outputSpec, out.outputCtor)
				})
			}
		})
	}
}

func TestOutputsFailUndecodableMessage(t *testing.T) {
	tests := []struct {
		name           string
		body           string
		errContains    string
		errNotContains string
	}{
		{
			name:        "neither json nor protobuf",
			body:        `{"name": "truncated`,
			errContains: "cannot parse invalid wire-format data",
		},
		{
			name:        "json with no known field",
			body:        `{"fieldFromANewerSchema": 1}`,
			errContains: "message has no field of this type",
		},
		{
			name:        "empty json object",
			body:        `{}`,
			errContains: "message has no field of this type",
		},
		{
			name:           "json with a known field of the wrong type",
			body:           `{"resource": "not an object"}`,
			errContains:    "unmarshalling",
			errNotContains: "wire-format",
		},
	}

	signals := []otlp.SignalType{otlp.SignalTypeTrace, otlp.SignalTypeLog, otlp.SignalTypeMetric}

	port, err := integration.GetFreePort()
	require.NoError(t, err)

	for _, out := range outputsUnderTest() {
		t.Run(out.name, func(t *testing.T) {
			// Nothing listens here: the batch must fail before it is sent.
			endpoint := "127.0.0.1:" + strconv.Itoa(port)
			if out.contentType != "" {
				endpoint = "http://" + endpoint
			}
			conf, err := out.outputSpec.ParseYAML(fmt.Sprintf(`endpoint: "%s"`, endpoint), nil)
			require.NoError(t, err)

			res := service.MockResources()
			license.InjectTestService(res)
			output, err := out.outputCtor(conf, res)
			require.NoError(t, err)
			require.NoError(t, output.Connect(t.Context()))
			t.Cleanup(func() {
				_ = output.Close(context.Background())
			})

			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					for _, signalType := range signals {
						msg := service.NewMessage([]byte(test.body))
						msg.MetaSetMut(otlp.MetadataKeySignalType, signalType.String())

						err := output.WriteBatch(t.Context(), service.MessageBatch{msg})
						require.ErrorContains(t, err, "message 0: unmarshalling", signalType)
						require.ErrorContains(t, err, test.errContains, signalType)
						if test.errNotContains != "" {
							require.NotContains(t, err.Error(), test.errNotContains, signalType)
						}
					}
				})
			}
		})
	}
}
