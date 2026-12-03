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
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// failedIndexes returns the indexes of the batch that err marks as failed,
// which is all of them unless err is a batch error. indexer is the index of
// the batch from before the write.
func failedIndexes(t *testing.T, batch service.MessageBatch, indexer *service.Indexer, err error) []int {
	t.Helper()

	var failed []int
	var batchErr *service.BatchError
	if !errors.As(err, &batchErr) {
		for i := range batch {
			failed = append(failed, i)
		}
		return failed
	}
	batchErr.WalkMessagesIndexedBy(indexer, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed = append(failed, i)
		}
		return true
	})
	slices.Sort(failed)
	return failed
}

func TestWriteBySignalType(t *testing.T) {
	type sent struct {
		signalType otlp.SignalType
		messages   []string
	}
	errSend := errors.New("send failed")

	tests := []struct {
		name string
		// signalTypes holds the signal type of each message, and "" leaves
		// the metadata out.
		signalTypes []string
		failSend    otlp.SignalType
		wantSent    []sent
		wantFailed  []int
		errContains string
	}{
		{
			name:        "one signal type",
			signalTypes: []string{"log", "log"},
			wantSent:    []sent{{otlp.SignalTypeLog, []string{"0", "1"}}},
		},
		{
			name:        "one signal type that fails",
			signalTypes: []string{"log", "log"},
			failSend:    otlp.SignalTypeLog,
			wantSent:    []sent{{otlp.SignalTypeLog, []string{"0", "1"}}},
			wantFailed:  []int{0, 1},
			errContains: "send failed",
		},
		{
			name:        "mixed signal types keep their order",
			signalTypes: []string{"metric", "trace", "log", "trace", "metric"},
			wantSent: []sent{
				{otlp.SignalTypeTrace, []string{"1", "3"}},
				{otlp.SignalTypeLog, []string{"2"}},
				{otlp.SignalTypeMetric, []string{"0", "4"}},
			},
		},
		{
			name:        "one failed signal type fails only its messages",
			signalTypes: []string{"metric", "trace", "log", "trace", "metric"},
			failSend:    otlp.SignalTypeTrace,
			wantSent: []sent{
				{otlp.SignalTypeTrace, []string{"1", "3"}},
				{otlp.SignalTypeLog, []string{"2"}},
				{otlp.SignalTypeMetric, []string{"0", "4"}},
			},
			wantFailed:  []int{1, 3},
			errContains: "trace messages of the batch: send failed",
		},
		{
			name:        "message without a signal type",
			signalTypes: []string{"trace", ""},
			wantFailed:  []int{0, 1},
			errContains: "message 1: missing otel_signal_type metadata",
		},
		{
			name:        "unknown signal type",
			signalTypes: []string{"trace", "profile"},
			wantFailed:  []int{0, 1},
			errContains: "message 1: unknown signal_type: profile",
		},
		{
			name:        "empty batch",
			errContains: "empty batch",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var batch service.MessageBatch
			for i, signalType := range test.signalTypes {
				msg := service.NewMessage([]byte(fmt.Sprint(i)))
				if signalType != "" {
					msg.MetaSetMut(otlp.MetadataKeySignalType, signalType)
				}
				batch = append(batch, msg)
			}

			indexer := batch.Index()
			var gotSent []sent
			err := otlp.WriteBySignalType(batch, func(signalType otlp.SignalType, part service.MessageBatch) error {
				s := sent{signalType: signalType}
				for _, msg := range part {
					b, err := msg.AsBytes()
					require.NoError(t, err)
					s.messages = append(s.messages, string(b))
				}
				gotSent = append(gotSent, s)
				if signalType == test.failSend {
					return errSend
				}
				return nil
			})

			assert.Equal(t, test.wantSent, gotSent)
			if test.errContains == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.errContains)
			assert.Equal(t, test.wantFailed, failedIndexes(t, batch, indexer, err))
		})
	}
}

// TestHTTPOutputSplitsBatchBySignalType sends one batch of all three signal
// types and checks that each goes to its own path, and that a signal type
// the collector refuses fails only its own messages.
func TestHTTPOutputSplitsBatchBySignalType(t *testing.T) {
	tests := []struct {
		name       string
		failPath   string
		wantFailed []int
	}{
		{name: "all accepted"},
		{name: "logs refused", failPath: "/v1/logs", wantFailed: []int{1}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var mut sync.Mutex
			requests := map[string]int{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				mut.Lock()
				requests[r.URL.Path]++
				mut.Unlock()
				if r.URL.Path == test.failPath {
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			t.Cleanup(srv.Close)

			conf, err := otlp.HTTPOutputSpec().ParseYAML(fmt.Sprintf(`endpoint: "%s"`, srv.URL), nil)
			require.NoError(t, err)
			res := service.MockResources()
			license.InjectTestService(res)
			output, err := otlp.HTTPOutputFromParsed(conf, res)
			require.NoError(t, err)
			require.NoError(t, output.Connect(t.Context()))
			t.Cleanup(func() {
				_ = output.Close(context.Background())
			})

			spanMsg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingJSON)
			require.NoError(t, err)
			logMsg, err := otlp.NewMessageWithSignalType(createTestLogRecord(), otlp.SignalTypeLog, otlp.EncodingJSON)
			require.NoError(t, err)
			metricMsg, err := otlp.NewMessageWithSignalType(createTestMetric(), otlp.SignalTypeMetric, otlp.EncodingJSON)
			require.NoError(t, err)
			batch := service.MessageBatch{spanMsg, logMsg, metricMsg}
			indexer := batch.Index()

			err = output.WriteBatch(t.Context(), batch)
			if test.wantFailed == nil {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "log messages of the batch")
				assert.Equal(t, test.wantFailed, failedIndexes(t, batch, indexer, err))
			}

			mut.Lock()
			defer mut.Unlock()
			assert.Equal(t, map[string]int{"/v1/traces": 1, "/v1/logs": 1, "/v1/metrics": 1}, requests)
		})
	}
}

// deadlineTraceServer takes a while over each export, and deadlineLogServer
// records how long the deadline of an export still has to run.
type deadlineTraceServer struct {
	ptraceotlp.UnimplementedGRPCServer
	delay time.Duration
}

func (s *deadlineTraceServer) Export(context.Context, ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	time.Sleep(s.delay)
	return ptraceotlp.NewExportResponse(), nil
}

type deadlineLogServer struct {
	plogotlp.UnimplementedGRPCServer
	remaining chan time.Duration
}

func (s *deadlineLogServer) Export(ctx context.Context, _ plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	deadline, _ := ctx.Deadline()
	s.remaining <- time.Until(deadline)
	return plogotlp.NewExportResponse(), nil
}

// TestGRPCOutputTimeoutIsPerRequest sends one batch of two signal types. The
// timeout is for one request, so the time the first request takes must not
// come off the deadline of the second.
func TestGRPCOutputTimeoutIsPerRequest(t *testing.T) {
	const (
		timeout    = 30 * time.Second
		traceDelay = time.Second
	)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	remaining := make(chan time.Duration, 1)
	srv := grpc.NewServer()
	ptraceotlp.RegisterGRPCServer(srv, &deadlineTraceServer{delay: traceDelay})
	plogotlp.RegisterGRPCServer(srv, &deadlineLogServer{remaining: remaining})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conf, err := otlp.GRPCOutputSpec().ParseYAML(fmt.Sprintf(`
endpoint: "%s"
timeout: %s
`, lis.Addr(), timeout), nil)
	require.NoError(t, err)
	res := service.MockResources()
	license.InjectTestService(res)
	output, err := otlp.GRPCOutputFromParsed(conf, res)
	require.NoError(t, err)
	require.NoError(t, output.Connect(t.Context()))
	t.Cleanup(func() {
		_ = output.Close(context.Background())
	})

	spanMsg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingJSON)
	require.NoError(t, err)
	logMsg, err := otlp.NewMessageWithSignalType(createTestLogRecord(), otlp.SignalTypeLog, otlp.EncodingJSON)
	require.NoError(t, err)

	require.NoError(t, output.WriteBatch(t.Context(), service.MessageBatch{spanMsg, logMsg}))

	// With one deadline for the batch, the log request has at most the
	// timeout less the trace delay left.
	assert.Greater(t, <-remaining, timeout-traceDelay/2)
}
