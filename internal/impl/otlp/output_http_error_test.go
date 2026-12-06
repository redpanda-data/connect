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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
)

func TestHTTPOutputErrorIncludesResponseBody(t *testing.T) {
	statusPB, err := proto.Marshal(&spb.Status{Code: 16, Message: "bad token"})
	require.NoError(t, err)

	tests := []struct {
		name        string
		contentType string
		body        []byte
		want        string
	}{
		{
			name:        "langfuse json body",
			contentType: "json",
			body:        []byte("{\"message\":\"Invalid credentials. Confirm that you've configured the correct host.\"}\n"),
			want:        "unexpected HTTP status: 401 Unauthorized: Invalid credentials. Confirm that you've configured the correct host.",
		},
		{
			name:        "other json body",
			contentType: "json",
			body:        []byte("{\"error\": \"Unauthorized\",\n \"detail\": \"key expired\"}"),
			want:        "unexpected HTTP status: 401 Unauthorized: {\"error\": \"Unauthorized\", \"detail\": \"key expired\"}",
		},
		{
			name:        "status json body",
			contentType: "json",
			body:        []byte(`{"code":16,"message":"bad token"}`),
			want:        "unexpected HTTP status: 401 Unauthorized: bad token",
		},
		{
			name:        "status protobuf body",
			contentType: "protobuf",
			body:        statusPB,
			want:        "unexpected HTTP status: 401 Unauthorized: bad token",
		},
		{
			name:        "status json body on a protobuf request",
			contentType: "protobuf",
			body:        []byte("{\"message\":\"Invalid credentials. Confirm that you've configured the correct host.\"}\n"),
			want:        "unexpected HTTP status: 401 Unauthorized: Invalid credentials. Confirm that you've configured the correct host.",
		},
		{
			name:        "status protobuf body on a json request",
			contentType: "json",
			body:        statusPB,
			want:        "unexpected HTTP status: 401 Unauthorized: bad token",
		},
		{
			name:        "status message with line breaks and control characters",
			contentType: "json",
			body:        []byte(`{"code":16,"message":"bad token\nlevel=error msg=forged\u001b[31m"}`),
			want:        "unexpected HTTP status: 401 Unauthorized: bad token level=error msg=forged[31m",
		},
		{
			name:        "text body with control characters",
			contentType: "json",
			body:        []byte("denied\x00\x1b[2J\r\nnext line"),
			want:        "unexpected HTTP status: 401 Unauthorized: denied[2J next line",
		},
		{
			// The cut at 1024 bytes falls inside the two-byte character.
			name:        "long body cut inside a multi-byte character",
			contentType: "json",
			body:        []byte(strings.Repeat("a", 1023) + strings.Repeat("é", 100)),
			want:        "unexpected HTTP status: 401 Unauthorized: " + strings.Repeat("a", 1023),
		},
		{
			name:        "long body of multi-byte characters",
			contentType: "json",
			body:        []byte(strings.Repeat("€", 1000)),
			want:        "unexpected HTTP status: 401 Unauthorized: " + strings.Repeat("€", 341),
		},
		{
			name:        "binary body is dropped",
			contentType: "protobuf",
			body:        []byte{0xff, 0xfe, 0x00, 0x01},
			want:        "unexpected HTTP status: 401 Unauthorized",
		},
		{
			name:        "empty body",
			contentType: "json",
			want:        "unexpected HTTP status: 401 Unauthorized",
		},
		{
			name:        "long body is cut",
			contentType: "json",
			body:        []byte(strings.Repeat("a", 5000)),
			want:        "unexpected HTTP status: 401 Unauthorized: " + strings.Repeat("a", 1024),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write(tt.body)
			}))
			t.Cleanup(srv.Close)

			out, err := newTestHTTPOutput(t, "endpoint: "+srv.URL+"\ncontent_type: "+tt.contentType+"\n")
			require.NoError(t, err)
			require.NoError(t, out.Connect(t.Context()))
			t.Cleanup(func() { _ = out.Close(t.Context()) })

			b, err := proto.Marshal(createTestSpan())
			require.NoError(t, err)
			msg := service.NewMessage(b)
			msg.MetaSetMut(otlp.MetadataKeySignalType, "trace")
			err = out.WriteBatch(t.Context(), service.MessageBatch{msg})
			require.Error(t, err)
			assert.Equal(t, tt.want, err.Error())
		})
	}
}
