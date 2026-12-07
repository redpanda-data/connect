// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package otlp_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
)

// receivedRequest is what a test collector got in one request.
type receivedRequest struct {
	contentEncoding string
	contentLength   int64
	body            []byte
}

func TestHTTPOutputCompression(t *testing.T) {
	tests := []struct {
		name        string
		conf        string
		contentType string
		wantGzip    bool
	}{
		{name: "default", contentType: "protobuf"},
		{name: "none", conf: "compression: none\n", contentType: "protobuf"},
		{name: "gzip protobuf", conf: "compression: gzip\n", contentType: "protobuf", wantGzip: true},
		{name: "gzip json", conf: "compression: gzip\n", contentType: "json", wantGzip: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				mu       sync.Mutex
				received []receivedRequest
			)
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				received = append(received, receivedRequest{
					contentEncoding: r.Header.Get("Content-Encoding"),
					contentLength:   r.ContentLength,
					body:            body,
				})
				mu.Unlock()
				// The first request is redirected, so the body is sent twice.
				if r.URL.Path == "/first/v1/traces" {
					http.Redirect(w, r, srv.URL+"/second/v1/traces", http.StatusTemporaryRedirect)
				}
			}))
			t.Cleanup(srv.Close)

			out, err := newTestHTTPOutput(t, "endpoint: "+srv.URL+"/first\nfollow_redirects: true\ncontent_type: "+tt.contentType+"\n"+tt.conf)
			require.NoError(t, err)
			require.NoError(t, out.Connect(t.Context()))
			t.Cleanup(func() { _ = out.Close(t.Context()) })

			// Two batches, so a compressor is used a second time.
			for range 2 {
				msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingProtobuf)
				require.NoError(t, err)
				require.NoError(t, out.WriteBatch(t.Context(), service.MessageBatch{msg}))
			}

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, received, 4)
			for _, req := range received {
				assert.Equal(t, int64(len(req.body)), req.contentLength)

				body := req.body
				if tt.wantGzip {
					assert.Equal(t, "gzip", req.contentEncoding)
					r, err := gzip.NewReader(bytes.NewReader(body))
					require.NoError(t, err)
					body, err = io.ReadAll(r)
					require.NoError(t, err)
				} else {
					assert.Empty(t, req.contentEncoding)
				}

				exportReq := ptraceotlp.NewExportRequest()
				if tt.contentType == "json" {
					require.NoError(t, exportReq.UnmarshalJSON(body))
				} else {
					require.NoError(t, exportReq.UnmarshalProto(body))
				}
				require.Equal(t, 1, exportReq.Traces().SpanCount())
				span := exportReq.Traces().ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
				assert.Equal(t, createTestSpan().GetName(), span.Name())
			}
		})
	}
}

func TestHTTPOutputCompressionRejectsUnknownValue(t *testing.T) {
	_, err := newTestHTTPOutput(t, "endpoint: http://localhost:4318\ncompression: zstd\n")
	require.ErrorContains(t, err, "invalid compression: zstd")
}
