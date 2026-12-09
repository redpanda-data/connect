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
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// logBuffer collects the log lines of an output.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// newRejectedTestOutput returns a connected output built from conf, and its
// log from the warning level up.
func newRejectedTestOutput(
	t *testing.T,
	spec *service.ConfigSpec,
	ctor func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, error),
	conf string,
) (service.BatchOutput, *logBuffer) {
	t.Helper()

	pConf, err := spec.ParseYAML(conf, nil)
	require.NoError(t, err)

	logs := &logBuffer{}
	res := service.MockResources(service.MockResourcesOptUseLogger(
		service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))))
	license.InjectTestService(res)

	output, err := ctor(pConf, res)
	require.NoError(t, err)
	require.NoError(t, output.Connect(t.Context()))
	t.Cleanup(func() {
		_ = output.Close(context.Background())
	})
	return output, logs
}

var rejectedTestSignals = []struct {
	signalType otlp.SignalType
	msg        func() proto.Message
	// items is what the collector counts for this signal type.
	items string
}{
	{otlp.SignalTypeTrace, func() proto.Message { return createTestSpan() }, "spans"},
	{otlp.SignalTypeLog, func() proto.Message { return createTestLogRecord() }, "log records"},
	{otlp.SignalTypeMetric, func() proto.Message { return createTestMetric() }, "data points"},
}

// partialSuccessTestCases are the answers of a collector and what each
// setting of partial_success makes of them.
var partialSuccessTestCases = []struct {
	name     string
	setting  string
	rejected int64
	message  string
	wantErr  bool
	wantLog  string
}{
	{name: "default rejects", rejected: 3, message: "quota", wantErr: true},
	{name: "reject", setting: "reject", rejected: 3, message: "quota", wantErr: true},
	{name: "accept", setting: "accept", rejected: 3, message: "quota", wantLog: "the collector rejected 3"},
	{name: "warning only", setting: "accept", message: "deprecated field", wantLog: "deprecated field"},
	{name: "warning only with reject", setting: "reject", message: "deprecated field", wantLog: "deprecated field"},
	{name: "full success", setting: "accept"},
}

func assertPartialSuccess(t *testing.T, output service.BatchOutput, logs *logBuffer, msg *service.Message, items string, rejected int64, message string, wantErr bool, wantLog string) {
	t.Helper()

	err := output.WriteBatch(t.Context(), service.MessageBatch{msg})
	if wantErr {
		require.ErrorContains(t, err, fmt.Sprintf("%d %s were rejected by the collector: %s", rejected, items, message))
		assert.Empty(t, logs.String())
		return
	}
	require.NoError(t, err)
	if wantLog == "" {
		assert.Empty(t, logs.String())
		return
	}
	assert.Contains(t, logs.String(), wantLog)
	if rejected > 0 {
		assert.Contains(t, logs.String(), items)
		assert.Contains(t, logs.String(), message)
	}

	// The warning is limited to one a minute.
	require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{msg}))
	assert.Equal(t, 1, strings.Count(logs.String(), "level=WARN"))
}

func TestHTTPOutputPartialSuccess(t *testing.T) {
	for _, tt := range partialSuccessTestCases {
		t.Run(tt.name, func(t *testing.T) {
			for _, sig := range rejectedTestSignals {
				t.Run(sig.signalType.String(), func(t *testing.T) {
					body := exportResponseBodyWithMessage(t, sig.signalType, testPBContentType, tt.rejected, tt.message)
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						_, _ = io.Copy(io.Discard, r.Body)
						w.Header().Set("Content-Type", testPBContentType)
						_, _ = w.Write(body)
					}))
					t.Cleanup(srv.Close)

					conf := fmt.Sprintf("endpoint: %q\n", srv.URL)
					if tt.setting != "" {
						conf += "partial_success: " + tt.setting + "\n"
					}
					output, logs := newRejectedTestOutput(t, otlp.HTTPOutputSpec(), otlp.HTTPOutputFromParsed, conf)

					msg, err := otlp.NewMessageWithSignalType(sig.msg(), sig.signalType, otlp.EncodingProtobuf)
					require.NoError(t, err)
					assertPartialSuccess(t, output, logs, msg, sig.items, tt.rejected, tt.message, tt.wantErr, tt.wantLog)
				})
			}
		})
	}
}

// A warning of the collector must not use up the log line for rejected items.
func TestHTTPOutputPartialSuccessWarningDoesNotHideRejected(t *testing.T) {
	var rejected atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", testPBContentType)
		_, _ = w.Write(exportResponseBodyWithMessage(t, otlp.SignalTypeTrace, testPBContentType, rejected.Load(), "deprecated field"))
	}))
	t.Cleanup(srv.Close)

	output, logs := newRejectedTestOutput(t, otlp.HTTPOutputSpec(), otlp.HTTPOutputFromParsed,
		fmt.Sprintf("endpoint: %q\npartial_success: accept\n", srv.URL))
	msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingProtobuf)
	require.NoError(t, err)

	require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{msg}))
	assert.Contains(t, logs.String(), "with a warning")

	rejected.Store(3)
	require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{msg}))
	assert.Contains(t, logs.String(), "the collector rejected 3 spans")
}

// partialSuccessServer answers every export with the same partial success.
type partialSuccessServer struct {
	ptraceotlp.UnimplementedGRPCServer
	rejected int64
	message  string
}

func (s *partialSuccessServer) Export(context.Context, ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	r := ptraceotlp.NewExportResponse()
	r.PartialSuccess().SetRejectedSpans(s.rejected)
	r.PartialSuccess().SetErrorMessage(s.message)
	return r, nil
}

type partialSuccessLogServer struct {
	plogotlp.UnimplementedGRPCServer
	rejected int64
	message  string
}

func (s *partialSuccessLogServer) Export(context.Context, plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	r := plogotlp.NewExportResponse()
	r.PartialSuccess().SetRejectedLogRecords(s.rejected)
	r.PartialSuccess().SetErrorMessage(s.message)
	return r, nil
}

type partialSuccessMetricServer struct {
	pmetricotlp.UnimplementedGRPCServer
	rejected int64
	message  string
}

func (s *partialSuccessMetricServer) Export(context.Context, pmetricotlp.ExportRequest) (pmetricotlp.ExportResponse, error) {
	r := pmetricotlp.NewExportResponse()
	r.PartialSuccess().SetRejectedDataPoints(s.rejected)
	r.PartialSuccess().SetErrorMessage(s.message)
	return r, nil
}

func TestGRPCOutputPartialSuccess(t *testing.T) {
	for _, tt := range partialSuccessTestCases {
		t.Run(tt.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			srv := grpc.NewServer()
			ptraceotlp.RegisterGRPCServer(srv, &partialSuccessServer{rejected: tt.rejected, message: tt.message})
			plogotlp.RegisterGRPCServer(srv, &partialSuccessLogServer{rejected: tt.rejected, message: tt.message})
			pmetricotlp.RegisterGRPCServer(srv, &partialSuccessMetricServer{rejected: tt.rejected, message: tt.message})
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)

			for _, sig := range rejectedTestSignals {
				t.Run(sig.signalType.String(), func(t *testing.T) {
					conf := fmt.Sprintf("endpoint: %q\n", lis.Addr().String())
					if tt.setting != "" {
						conf += "partial_success: " + tt.setting + "\n"
					}
					output, logs := newRejectedTestOutput(t, otlp.GRPCOutputSpec(), otlp.GRPCOutputFromParsed, conf)

					msg, err := otlp.NewMessageWithSignalType(sig.msg(), sig.signalType, otlp.EncodingProtobuf)
					require.NoError(t, err)
					assertPartialSuccess(t, output, logs, msg, sig.items, tt.rejected, tt.message, tt.wantErr, tt.wantLog)
				})
			}
		})
	}
}

func TestHTTPOutputDropOnStatus(t *testing.T) {
	tests := []struct {
		name    string
		dropOn  string
		status  int
		wantErr string
		wantLog string
	}{
		{name: "listed status is dropped", dropOn: "[ 400, 413 ]", status: 400, wantLog: "Dropped 2 trace messages"},
		{name: "second listed status is dropped", dropOn: "[ 400, 413 ]", status: 413, wantLog: "Dropped 2 trace messages"},
		{name: "other status fails", dropOn: "[ 400, 413 ]", status: 503, wantErr: "unexpected HTTP status: 503"},
		{name: "nothing is dropped by default", status: 400, wantErr: "unexpected HTTP status: 400 Bad Request: bad span"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte("bad span"))
			}))
			t.Cleanup(srv.Close)

			conf := fmt.Sprintf("endpoint: %q\n", srv.URL)
			if tt.dropOn != "" {
				conf += "drop_on_status: " + tt.dropOn + "\n"
			}
			output, logs := newRejectedTestOutput(t, otlp.HTTPOutputSpec(), otlp.HTTPOutputFromParsed, conf)

			var batch service.MessageBatch
			for range 2 {
				msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingProtobuf)
				require.NoError(t, err)
				batch = append(batch, msg)
			}

			err := output.WriteBatch(t.Context(), batch)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Empty(t, logs.String())
				return
			}
			require.NoError(t, err)
			assert.Contains(t, logs.String(), "level=ERROR")
			assert.Contains(t, logs.String(), tt.wantLog)
			// The log says why, with the status and the text of the collector.
			assert.Contains(t, logs.String(), fmt.Sprintf("%d", tt.status))
			assert.Contains(t, logs.String(), "bad span")
		})
	}
}

// TestHTTPOutputDropOnStatusKeepsOtherSignalTypes sends one batch of two
// signal types to a collector that answers each differently.
func TestHTTPOutputDropOnStatusKeepsOtherSignalTypes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path == "/v1/traces" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	output, _ := newRejectedTestOutput(t, otlp.HTTPOutputSpec(), otlp.HTTPOutputFromParsed,
		fmt.Sprintf("endpoint: %q\ndrop_on_status: [ 400 ]\n", srv.URL))

	spanMsg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingProtobuf)
	require.NoError(t, err)
	logMsg, err := otlp.NewMessageWithSignalType(createTestLogRecord(), otlp.SignalTypeLog, otlp.EncodingProtobuf)
	require.NoError(t, err)
	batch := service.MessageBatch{spanMsg, logMsg}
	indexer := batch.Index()

	err = output.WriteBatch(t.Context(), batch)
	require.Error(t, err)
	// The dropped span is done with. Only the log record is sent again.
	assert.Equal(t, []int{1}, failedIndexes(t, batch, indexer, err))
}

func TestHTTPOutputDropOnStatusValidation(t *testing.T) {
	for _, code := range []int{0, 200, 299, 600} {
		conf, err := otlp.HTTPOutputSpec().ParseYAML(fmt.Sprintf("endpoint: http://localhost:4318\ndrop_on_status: [ %d ]\n", code), nil)
		require.NoError(t, err)
		res := service.MockResources()
		license.InjectTestService(res)
		_, err = otlp.HTTPOutputFromParsed(conf, res)
		require.ErrorContains(t, err, "drop_on_status")
	}
}

// TestHTTPOutputUnreadableBodyIsAccepted covers a 2xx whose body cannot be
// used. The status has said the collector took the batch, so it must not be
// sent again.
func TestHTTPOutputUnreadableBodyIsAccepted(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{
			name: "body larger than the limit",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", testPBContentType)
				_, _ = w.Write(bytes.Repeat([]byte{0}, 4<<20+1))
			},
		},
		{
			name: "connection dropped inside the body",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", testPBContentType)
				w.Header().Set("Content-Length", "100")
				_, _ = w.Write([]byte("short"))
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					_ = conn.Close()
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				tt.handler(w, r)
			}))
			t.Cleanup(srv.Close)

			output, logs := newRejectedTestOutput(t, otlp.HTTPOutputSpec(), otlp.HTTPOutputFromParsed,
				fmt.Sprintf("endpoint: %q\n", srv.URL))

			msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingProtobuf)
			require.NoError(t, err)
			require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{msg}))
			assert.Contains(t, logs.String(), "could not be read")
		})
	}
}
