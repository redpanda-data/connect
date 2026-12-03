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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/proto"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
	"github.com/redpanda-data/connect/v4/internal/license"
)

const (
	testPBContentType   = "application/x-protobuf"
	testJSONContentType = "application/json"
)

// exportResponseBody returns an OTLP export response for the signal type with
// the given number of rejected items, encoded as contentType.
func exportResponseBody(t *testing.T, signalType otlp.SignalType, contentType string, rejected int64) []byte {
	t.Helper()
	return exportResponseBodyWithMessage(t, signalType, contentType, rejected, "")
}

// exportResponseBodyWithMessage is exportResponseBody with an error message
// in the partial success.
func exportResponseBodyWithMessage(t *testing.T, signalType otlp.SignalType, contentType string, rejected int64, message string) []byte {
	t.Helper()

	var obj interface {
		MarshalProto() ([]byte, error)
		MarshalJSON() ([]byte, error)
	}
	switch signalType {
	case otlp.SignalTypeTrace:
		r := ptraceotlp.NewExportResponse()
		r.PartialSuccess().SetRejectedSpans(rejected)
		r.PartialSuccess().SetErrorMessage(message)
		obj = r
	case otlp.SignalTypeLog:
		r := plogotlp.NewExportResponse()
		r.PartialSuccess().SetRejectedLogRecords(rejected)
		r.PartialSuccess().SetErrorMessage(message)
		obj = r
	case otlp.SignalTypeMetric:
		r := pmetricotlp.NewExportResponse()
		r.PartialSuccess().SetRejectedDataPoints(rejected)
		r.PartialSuccess().SetErrorMessage(message)
		obj = r
	default:
		t.Fatalf("unknown signal type: %s", signalType)
	}

	var (
		b   []byte
		err error
	)
	if contentType == testPBContentType {
		b, err = obj.MarshalProto()
	} else {
		b, err = obj.MarshalJSON()
	}
	require.NoError(t, err)
	return b
}

func TestHTTPOutputResponseDecoding(t *testing.T) {
	signals := []struct {
		signalType otlp.SignalType
		msg        proto.Message
	}{
		{otlp.SignalTypeTrace, createTestSpan()},
		{otlp.SignalTypeLog, createTestLogRecord()},
		{otlp.SignalTypeMetric, createTestMetric()},
	}

	type response struct {
		status      int
		contentType string
		body        func(t *testing.T, signalType otlp.SignalType, reqContentType string) []byte
	}
	accepted := func(contentType string) func(*testing.T, otlp.SignalType, string) []byte {
		return func(t *testing.T, s otlp.SignalType, _ string) []byte {
			return exportResponseBody(t, s, contentType, 0)
		}
	}
	rejected := func(contentType string) func(*testing.T, otlp.SignalType, string) []byte {
		return func(t *testing.T, s otlp.SignalType, _ string) []byte {
			return exportResponseBody(t, s, contentType, 3)
		}
	}
	raw := func(s string) func(*testing.T, otlp.SignalType, string) []byte {
		return func(*testing.T, otlp.SignalType, string) []byte { return []byte(s) }
	}

	tests := []struct {
		name    string
		resp    response
		wantErr string
		// onlyRequest limits the case to one request content type.
		onlyRequest string
	}{
		{
			name: "json body",
			resp: response{http.StatusOK, "application/json; charset=utf-8", accepted(testJSONContentType)},
		},
		{
			name: "empty json object",
			resp: response{http.StatusOK, "application/json; charset=utf-8", raw("{}")},
		},
		{
			name: "protobuf body",
			resp: response{http.StatusOK, testPBContentType, accepted(testPBContentType)},
		},
		{
			name: "empty body",
			resp: response{http.StatusOK, "", raw("")},
		},
		{
			name: "empty body declared as json",
			resp: response{http.StatusOK, testJSONContentType, raw("")},
		},
		{
			name: "no content status",
			resp: response{http.StatusNoContent, "", raw("")},
		},
		{
			name:    "page declared as html",
			resp:    response{http.StatusOK, "text/html", raw("<html><body>ok</body></html>")},
			wantErr: "not an OTLP response",
		},
		{
			name:    "page without content type header",
			resp:    response{http.StatusOK, "", raw("<html><body>ok</body></html>")},
			wantErr: "not an OTLP response",
		},
		{
			name: "empty json object declared as text",
			resp: response{http.StatusOK, "text/plain; charset=utf-8", raw("{}")},
		},
		{
			name: "body that does not match its declared type",
			resp: response{http.StatusOK, testJSONContentType, raw("<html><body>ok</body></html>")},
		},
		{
			name:    "json partial success",
			resp:    response{http.StatusOK, "application/json; charset=utf-8", rejected(testJSONContentType)},
			wantErr: "3",
		},
		{
			name:    "protobuf partial success",
			resp:    response{http.StatusOK, testPBContentType, rejected(testPBContentType)},
			wantErr: "3",
		},
		{
			name: "partial success without content type header",
			resp: response{http.StatusOK, "", func(t *testing.T, s otlp.SignalType, reqContentType string) []byte {
				return exportResponseBody(t, s, reqContentType, 3)
			}},
			wantErr: "3",
		},
		{
			name: "partial success with unknown content type header",
			resp: response{http.StatusOK, "application/octet-stream", func(t *testing.T, s otlp.SignalType, reqContentType string) []byte {
				return exportResponseBody(t, s, reqContentType, 3)
			}},
			wantErr: "3",
		},
		{
			name:    "json partial success without content type header",
			resp:    response{http.StatusOK, "", rejected(testJSONContentType)},
			wantErr: "3",
		},
		{
			name:    "json partial success declared as text",
			resp:    response{http.StatusOK, "text/plain; charset=utf-8", rejected(testJSONContentType)},
			wantErr: "3",
		},
		{
			name:    "protobuf partial success with malformed content type parameter",
			resp:    response{http.StatusOK, testPBContentType + "; charset", rejected(testPBContentType)},
			wantErr: "3",
		},
		{
			name:    "protobuf partial success declared as application/protobuf",
			resp:    response{http.StatusOK, "application/protobuf", rejected(testPBContentType)},
			wantErr: "3",
		},
		{
			// The encoded partial success is 123 bytes long, so the body
			// starts with a newline and then the byte for "{".
			name: "protobuf partial success that starts like a json object",
			resp: response{http.StatusOK, "", func(t *testing.T, s otlp.SignalType, _ string) []byte {
				b := exportResponseBodyWithMessage(t, s, testPBContentType, 3, strings.Repeat("x", 119))
				require.Equal(t, []byte("\n{"), b[:2])
				return b
			}},
			wantErr:     "3",
			onlyRequest: "protobuf",
		},
		{
			name:    "error status",
			resp:    response{http.StatusInternalServerError, testJSONContentType, raw("{}")},
			wantErr: "unexpected HTTP status: 500",
		},
	}

	requestContentTypes := map[string]string{
		"protobuf": testPBContentType,
		"json":     testJSONContentType,
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for reqName, reqContentType := range requestContentTypes {
				if tt.onlyRequest != "" && tt.onlyRequest != reqName {
					continue
				}
				t.Run(reqName+" request", func(t *testing.T) {
					for _, sig := range signals {
						t.Run(sig.signalType.String(), func(t *testing.T) {
							body := tt.resp.body(t, sig.signalType, reqContentType)
							srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
								_, _ = io.Copy(io.Discard, r.Body)
								if tt.resp.contentType != "" {
									w.Header().Set("Content-Type", tt.resp.contentType)
								} else {
									// Stop net/http from sniffing one.
									w.Header()["Content-Type"] = nil
								}
								w.WriteHeader(tt.resp.status)
								_, _ = w.Write(body)
							}))
							t.Cleanup(srv.Close)

							conf, err := otlp.HTTPOutputSpec().ParseYAML(fmt.Sprintf(`
endpoint: "%s"
content_type: "%s"
`, srv.URL, reqName), nil)
							require.NoError(t, err)

							res := service.MockResources()
							license.InjectTestService(res)
							output, err := otlp.HTTPOutputFromParsed(conf, res)
							require.NoError(t, err)
							require.NoError(t, output.Connect(t.Context()))
							t.Cleanup(func() {
								_ = output.Close(context.Background())
							})

							msg, err := otlp.NewMessageWithSignalType(sig.msg, sig.signalType, otlp.EncodingProtobuf)
							require.NoError(t, err)

							err = output.WriteBatch(t.Context(), service.MessageBatch{msg})
							if tt.wantErr == "" {
								require.NoError(t, err)
								return
							}
							require.ErrorContains(t, err, tt.wantErr)
							if tt.resp.status < 300 && tt.wantErr == "3" {
								require.ErrorContains(t, err, "rejected by the collector")
							}
						})
					}
				})
			}
		})
	}
}
