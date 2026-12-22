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
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/proto"

	pb "buf.build/gen/go/redpandadata/otel/protocolbuffers/go/redpanda/otel/v1"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
)

func gzipBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write(b)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// readMessages reads from input in the background, acks every batch, and
// sends the messages on the returned channel.
func readMessages(t *testing.T, input service.BatchInput) <-chan *service.Message {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	msgs := make(chan *service.Message, 1000)
	go func() {
		for {
			batch, ack, err := input.ReadBatch(ctx)
			if err != nil {
				return
			}
			for _, msg := range batch {
				msgs <- msg
			}
			_ = ack(ctx, nil)
		}
	}()
	return msgs
}

// traceRequestBody is an OTLP export request of one span that holds an
// attribute of the given size, which compresses to very little.
func traceRequestBody(t *testing.T, attributeBytes int) []byte {
	t.Helper()
	req := ptraceotlp.NewExportRequest()
	span := req.Traces().ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("gzip-test-span")
	span.Attributes().PutStr("padding", strings.Repeat("a", attributeBytes))
	b, err := req.MarshalProto()
	require.NoError(t, err)
	return b
}

func TestHTTPInputContentEncoding(t *testing.T) {
	const maxBodySize = 4096

	port, err := integration.GetFreePort()
	require.NoError(t, err)
	address := "127.0.0.1:" + strconv.Itoa(port)

	input := startInput(t, otlp.HTTPInputSpec(), otlp.HTTPInputFromParsed,
		fmt.Sprintf("address: %q\nencoding: protobuf\nmax_body_size: %d\n", address, maxBodySize))
	msgs := readMessages(t, input)

	small := traceRequestBody(t, 100)
	// Larger than the limit as it is, and far smaller than it when compressed.
	large := traceRequestBody(t, 10*maxBodySize)
	require.Less(t, len(gzipBytes(t, large)), maxBodySize/4)

	tests := []struct {
		name     string
		encoding string
		body     []byte
		want     int
	}{
		{name: "no encoding", body: small, want: http.StatusOK},
		{name: "identity", encoding: "identity", body: small, want: http.StatusOK},
		{name: "gzip", encoding: "gzip", body: gzipBytes(t, small), want: http.StatusOK},
		{name: "gzip in upper case", encoding: "GZIP", body: gzipBytes(t, small), want: http.StatusOK},
		{name: "gzip header on a plain body", encoding: "gzip", body: small, want: http.StatusBadRequest},
		{name: "gzip body cut short", encoding: "gzip", body: gzipBytes(t, small)[:20], want: http.StatusBadRequest},
		{name: "gzip body without the header", body: gzipBytes(t, small), want: http.StatusBadRequest},
		{name: "unknown encoding", encoding: "zstd", body: small, want: http.StatusUnsupportedMediaType},
		{name: "two encodings", encoding: "gzip, gzip", body: gzipBytes(t, gzipBytes(t, small)), want: http.StatusUnsupportedMediaType},
		{name: "gzip larger than the limit when decompressed", encoding: "gzip", body: gzipBytes(t, large), want: http.StatusRequestEntityTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+address+"/v1/traces", bytes.NewReader(tt.body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-protobuf")
			if tt.encoding != "" {
				req.Header.Set("Content-Encoding", tt.encoding)
			}

			resp, err := (&http.Client{Timeout: opTimeout}).Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			assert.Equal(t, tt.want, resp.StatusCode)

			if tt.want != http.StatusOK {
				select {
				case msg := <-msgs:
					b, _ := msg.AsBytes()
					t.Fatalf("a rejected request produced a message: %q", b)
				default:
				}
				return
			}
			select {
			case msg := <-msgs:
				b, err := msg.AsBytes()
				require.NoError(t, err)
				var span pb.Span
				require.NoError(t, proto.Unmarshal(b, &span))
				assert.Equal(t, "gzip-test-span", span.GetName())
			case <-time.After(opTimeout):
				t.Fatal("timeout waiting for the message")
			}
		})
	}
}

// TestHTTPOutputToInputWithGzip sends batches from the otlp_http output to
// the otlp_http input with compression on.
func TestHTTPOutputToInputWithGzip(t *testing.T) {
	const batchSize = 20

	signals := []struct {
		signalType otlp.SignalType
		newProto   func() proto.Message
		empty      func() proto.Message
	}{
		{otlp.SignalTypeTrace, func() proto.Message { return createTestSpan() }, func() proto.Message { return &pb.Span{} }},
		{otlp.SignalTypeLog, func() proto.Message { return createTestLogRecord() }, func() proto.Message { return &pb.LogRecord{} }},
		{otlp.SignalTypeMetric, func() proto.Message { return createTestMetric() }, func() proto.Message { return &pb.Metric{} }},
	}

	for _, contentType := range []string{"protobuf", "json"} {
		t.Run(contentType, func(t *testing.T) {
			port, err := integration.GetFreePort()
			require.NoError(t, err)
			address := "127.0.0.1:" + strconv.Itoa(port)

			input := startInput(t, otlp.HTTPInputSpec(), otlp.HTTPInputFromParsed,
				fmt.Sprintf("address: %q\nencoding: protobuf\n", address))
			msgs := readMessages(t, input)

			output, err := newTestHTTPOutput(t, fmt.Sprintf("endpoint: %q\ncontent_type: %s\ncompression: gzip\n", "http://"+address, contentType))
			require.NoError(t, err)
			require.NoError(t, output.Connect(t.Context()))
			t.Cleanup(func() { _ = output.Close(context.Background()) })

			for _, sig := range signals {
				t.Run(sig.signalType.String(), func(t *testing.T) {
					var batch service.MessageBatch
					for range batchSize {
						msg, err := otlp.NewMessageWithSignalType(sig.newProto(), sig.signalType, otlp.EncodingProtobuf)
						require.NoError(t, err)
						batch = append(batch, msg)
					}
					require.NoError(t, output.WriteBatch(t.Context(), batch))

					for range batchSize {
						select {
						case msg := <-msgs:
							s, ok := msg.MetaGet(otlp.MetadataKeySignalType)
							require.True(t, ok)
							require.Equal(t, sig.signalType.String(), s)

							b, err := msg.AsBytes()
							require.NoError(t, err)
							got := sig.empty()
							require.NoError(t, proto.Unmarshal(b, got))
							assert.EqualExportedValues(t, sig.newProto(), got)
						case <-time.After(opTimeout):
							t.Fatal("timeout waiting for a message")
						}
					}
				})
			}
		})
	}
}

// TestHTTPOutputToInputGzipOverLimit sends a batch that fits the input's
// body limit compressed and does not fit it decompressed.
func TestHTTPOutputToInputGzipOverLimit(t *testing.T) {
	const maxBodySize = 4096

	port, err := integration.GetFreePort()
	require.NoError(t, err)
	address := "127.0.0.1:" + strconv.Itoa(port)

	input := startInput(t, otlp.HTTPInputSpec(), otlp.HTTPInputFromParsed,
		fmt.Sprintf("address: %q\nencoding: protobuf\nmax_body_size: %d\n", address, maxBodySize))
	msgs := readMessages(t, input)

	output, err := newTestHTTPOutput(t, fmt.Sprintf("endpoint: %q\ncompression: gzip\n", "http://"+address))
	require.NoError(t, err)
	require.NoError(t, output.Connect(t.Context()))
	t.Cleanup(func() { _ = output.Close(context.Background()) })

	span := createTestSpan()
	span.Name = strings.Repeat("a", 10*maxBodySize)
	msg, err := otlp.NewMessageWithSignalType(span, otlp.SignalTypeTrace, otlp.EncodingProtobuf)
	require.NoError(t, err)

	err = output.WriteBatch(t.Context(), service.MessageBatch{msg})
	require.ErrorContains(t, err, "unexpected HTTP status: 413")

	select {
	case <-msgs:
		t.Fatal("a rejected request produced a message")
	default:
	}
}
