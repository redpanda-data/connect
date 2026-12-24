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
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestHTTPOutputInterpolateHeaderValues(t *testing.T) {
	tests := []struct {
		name        string
		interpolate string
		header      string
		want        string
		errContains string
		// lintErrContains is set when the config linter rejects the config.
		lintErrContains string
	}{
		{
			name:   "interpolated by default",
			header: `${! "bearer".uppercase() }`,
			want:   "BEARER",
		},
		{
			name:        "interpolated when enabled",
			interpolate: "interpolate_header_values: true",
			header:      `${! "bearer".uppercase() }`,
			want:        "BEARER",
		},
		{
			name:        "sent as it is when disabled",
			interpolate: "interpolate_header_values: false",
			header:      `${! "bearer".uppercase() }`,
			want:        `${! "bearer".uppercase() }`,
		},
		{
			// The linter knows the field as an interpolated one whatever
			// this field says, so a pipeline with such a value does not
			// start. The output itself sends it as it is.
			name:            "invalid interpolation is not evaluated when disabled",
			interpolate:     "interpolate_header_values: false",
			header:          `${! nope( }`,
			want:            `${! nope( }`,
			lintErrContains: "expected function argument",
		},
		{
			name:        "invalid interpolation fails when enabled",
			header:      `${! nope( }`,
			errContains: "headers",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				got <- r.Header.Get("Authorization")
			}))
			t.Cleanup(srv.Close)

			confYAML := fmt.Sprintf(`
endpoint: "%s"
headers:
  Authorization: '%s'
%s
`, srv.URL, test.header, test.interpolate)

			// The whole config goes through the linter too, as it does when
			// a pipeline starts.
			lintErr := service.NewStreamBuilder().SetYAML("output:\n  otlp_http:" + indent(confYAML))

			conf, err := otlp.HTTPOutputSpec().ParseYAML(confYAML, nil)
			require.NoError(t, err)
			res := service.MockResources()
			license.InjectTestService(res)
			output, err := otlp.HTTPOutputFromParsed(conf, res)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			if test.lintErrContains != "" {
				require.ErrorContains(t, lintErr, test.lintErrContains)
			} else {
				require.NoError(t, lintErr)
			}
			require.NoError(t, output.Connect(t.Context()))
			t.Cleanup(func() {
				_ = output.Close(context.Background())
			})

			msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingJSON)
			require.NoError(t, err)
			require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{msg}))

			assert.Equal(t, test.want, <-got)
		})
	}
}

type headerTraceServer struct {
	ptraceotlp.UnimplementedGRPCServer
	got chan []string
}

func (s *headerTraceServer) Export(ctx context.Context, _ ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.got <- md.Get("authorization")
	return ptraceotlp.NewExportResponse(), nil
}

func TestGRPCOutputInterpolateHeaderValues(t *testing.T) {
	tests := []struct {
		name        string
		interpolate string
		want        string
	}{
		{
			name: "interpolated by default",
			want: "BEARER",
		},
		{
			name:        "sent as it is when disabled",
			interpolate: "interpolate_header_values: false",
			want:        `${! "bearer".uppercase() }`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			got := make(chan []string, 1)
			srv := grpc.NewServer()
			ptraceotlp.RegisterGRPCServer(srv, &headerTraceServer{got: got})
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)

			conf, err := otlp.GRPCOutputSpec().ParseYAML(fmt.Sprintf(`
endpoint: "%s"
headers:
  Authorization: '${! "bearer".uppercase() }'
%s
`, lis.Addr(), test.interpolate), nil)
			require.NoError(t, err)
			res := service.MockResources()
			license.InjectTestService(res)
			output, err := otlp.GRPCOutputFromParsed(conf, res)
			require.NoError(t, err)
			require.NoError(t, output.Connect(t.Context()))
			t.Cleanup(func() {
				_ = output.Close(context.Background())
			})

			msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingJSON)
			require.NoError(t, err)
			require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{msg}))

			assert.Equal(t, []string{test.want}, <-got)
		})
	}
}

// indent puts s four spaces in, for use under a key of a YAML document.
func indent(s string) string {
	var out string
	for line := range strings.SplitSeq(s, "\n") {
		if line != "" {
			out += "\n    " + line
		}
	}
	return out + "\n"
}
