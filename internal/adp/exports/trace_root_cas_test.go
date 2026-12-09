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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// selfSignedPEM returns the PEM encoded certificate of a new certificate
// authority.
func selfSignedPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "another authority"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// TestTraceHTTPRootCAs runs the OTLP/HTTP config's processors and output
// against a target whose certificate no system authority signed. The target
// is sent spans only when TRACE_EXPORT_HTTP_ROOT_CAS holds its authority.
func TestTraceHTTPRootCAs(t *testing.T) {
	md, schema := compileExportRequest(t)
	srURL := runMockSchemaRegistries(t, map[int]string{1: schema})
	fixtures := loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic)
	require.NotEmpty(t, fixtures)
	value := exportRequestEncoder(t, md, 1)(fixtures[0].Value)

	var requests atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	// The server would otherwise log each handshake the output gives up.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	// The certificate of the test server is its own authority.
	authority := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	require.Greater(t, strings.Count(authority, "\n"), 2, "the secret must have line breaks, as a PEM file does")

	var conf struct {
		Output yaml.Node `yaml:"output"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(exports.TraceExportOTLPHTTPConfig), &conf))
	output, err := yaml.Marshal(&conf.Output)
	require.NoError(t, err)

	tests := []struct {
		name string
		// rootCAs is the secret. It is not set when empty.
		rootCAs string
		// trusted is set when the target must be sent the span.
		trusted bool
		// buildErr is set when the pipeline must not start.
		buildErr string
	}{
		{name: "the authority of the target", rootCAs: authority, trusted: true},
		{name: "with CRLF line breaks", rootCAs: strings.ReplaceAll(authority, "\n", "\r\n"), trusted: true},
		{name: "without a final line break", rootCAs: strings.TrimSpace(authority), trusted: true},
		{name: "with another authority too", rootCAs: selfSignedPEM(t) + authority, trusted: true},
		{name: "no secret"},
		{name: "a blank secret", rootCAs: " \n"},
		{name: "another authority", rootCAs: selfSignedPEM(t)},
		{name: "no certificate", rootCAs: "not a certificate", buildErr: "root_cas has no PEM encoded certificate"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requests.Store(0)
			inputs := map[string]string{
				"REDPANDA_SCHEMA_REGISTRY_URL":            srURL,
				"secrets.TRACE_EXPORT_KAFKA_USERNAME":     kafkaUser,
				"secrets.TRACE_EXPORT_KAFKA_PASSWORD":     kafkaPass,
				"secrets.TRACE_EXPORT_HTTP_ENDPOINT":      srv.URL,
				"secrets.TRACE_EXPORT_HTTP_AUTHORIZATION": traceAuthorization,
				"secrets.TRACE_EXPORT_HTTP_BATCH_COUNT":   "1",
			}
			if tt.rootCAs != "" {
				inputs["secrets.TRACE_EXPORT_HTTP_ROOT_CAS"] = tt.rootCAs
			}
			sb := service.NewStreamBuilder()
			logBuf := &lockedBuffer{}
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

			if tt.buildErr != "" {
				select {
				case err := <-runErr:
					require.ErrorContains(t, err, tt.buildErr)
				case <-time.After(30 * time.Second):
					t.Fatal("the pipeline started")
				}
				return
			}

			// A target that is not trusted is tried without end, so the
			// push is cut short.
			pushCtx, pushCancel := context.WithTimeout(ctx, 30*time.Second)
			if !tt.trusted {
				pushCtx, pushCancel = context.WithTimeout(ctx, 3*time.Second)
			}
			defer pushCancel()
			msg := service.NewMessage(value)
			msg.MetaSetMut("kafka_topic", gatewayTopic)
			msg.MetaSetMut("kafka_partition", 0)
			msg.MetaSetMut("kafka_offset", 0)
			pushErr := push(pushCtx, service.MessageBatch{msg})
			_ = stream.StopWithin(time.Second)
			cancel()
			requireCleanRun(t, <-runErr)

			if tt.trusted {
				require.NoError(t, pushErr)
				assert.EqualValues(t, 1, requests.Load())
			} else {
				require.Error(t, pushErr, "the record must not be acknowledged")
				assert.Zero(t, requests.Load(), "a target that is not trusted is sent nothing")
				assert.Contains(t, logBuf.String(), "failed to verify certificate")
			}
		})
	}
}
