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

package spicedb

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvWatchServer sends one update on each Watch call and then ends the stream.
type fvWatchServer struct {
	v1.UnimplementedWatchServiceServer
	calls atomic.Int32
}

func (s *fvWatchServer) Watch(_ *v1.WatchRequest, stream grpc.ServerStreamingServer[v1.WatchResponse]) error {
	n := s.calls.Add(1)
	return stream.Send(&v1.WatchResponse{ChangesThrough: &v1.ZedToken{Token: strconv.Itoa(int(n))}})
}

// TestFV_Finding_C20: when the watch stream ends, Read must report a lost
// connection, so that the input connects again. Before the fix, Read waited
// for ever.
func TestFV_Finding_C20(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	fake := &fvWatchServer{}
	v1.RegisterWatchServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	wi, _ := watchInputFromConf(t, "endpoint: "+lis.Addr().String()+"\ncache: test_cache\n")
	for want := 1; want <= 2; want++ {
		require.NoError(t, wi.Connect(t.Context()))
		_, ack, err := wi.Read(t.Context())
		require.NoError(t, err)
		require.NoError(t, ack(t.Context(), nil))

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, _, err = wi.Read(ctx)
		cancel()
		require.ErrorIs(t, err, service.ErrNotConnected, "connection %d", want)
		require.Equal(t, int32(want), fake.calls.Load())
	}
	require.NoError(t, wi.Close(t.Context()))
}

// fvCountListener counts the server side connections that are open.
type fvCountListener struct {
	net.Listener
	open atomic.Int32
}

type fvCountConn struct {
	net.Conn
	l    *fvCountListener
	once atomic.Bool
}

func (l *fvCountListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.open.Add(1)
	return &fvCountConn{Conn: c, l: l}, nil
}

func (c *fvCountConn) Close() error {
	if c.once.CompareAndSwap(false, true) {
		c.l.open.Add(-1)
	}
	return c.Conn.Close()
}

// TestFV_Finding_C20ClientClosed: each Connect after the end of the watch
// stream makes a new client; the client of the ended stream must be closed,
// else each reconnect leaks a gRPC connection.
func TestFV_Finding_C20ClientClosed(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	lis := &fvCountListener{Listener: inner}
	srv := grpc.NewServer()
	v1.RegisterWatchServiceServer(srv, &fvWatchServer{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	wi, _ := watchInputFromConf(t, "endpoint: "+inner.Addr().String()+"\ncache: test_cache\n")
	for range 3 {
		require.NoError(t, wi.Connect(t.Context()))
		_, ack, err := wi.Read(t.Context())
		require.NoError(t, err)
		require.NoError(t, ack(t.Context(), nil))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, _, err = wi.Read(ctx)
		cancel()
		require.ErrorIs(t, err, service.ErrNotConnected)
	}
	require.Eventually(t, func() bool { return lis.open.Load() <= 1 }, 5*time.Second, 20*time.Millisecond,
		"%d gRPC connections stay open after 3 ended streams", lis.open.Load())
	require.NoError(t, wi.Close(t.Context()))
}

// fvServe serves srv as the SpiceDB watch service and returns its address.
func fvServe(t *testing.T, srv v1.WatchServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	v1.RegisterWatchServiceServer(s, srv)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return lis.Addr().String()
}

// fvReadWithin calls Read with a deadline of 5 seconds.
func fvReadWithin(t *testing.T, wi *watchInput) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, err := wi.Read(ctx)
	return err
}

// fvCloseWithin calls Close with a deadline of 5 seconds.
func fvCloseWithin(t *testing.T, wi *watchInput) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return wi.Close(ctx)
}

// fvFailServer fails each Watch call with the code Internal.
type fvFailServer struct {
	v1.UnimplementedWatchServiceServer
	calls atomic.Int32
}

func (s *fvFailServer) Watch(*v1.WatchRequest, grpc.ServerStreamingServer[v1.WatchResponse]) error {
	s.calls.Add(1)
	return status.Error(codes.Internal, "watch failed")
}

// TestC20_RecvErrorThenReconnect: after a stream error, Read returns the
// error once and then reports a lost connection, and the next Connect starts
// a new watch.
func TestC20_RecvErrorThenReconnect(t *testing.T) {
	fake := &fvFailServer{}
	wi, _ := watchInputFromConf(t, "endpoint: "+fvServe(t, fake)+"\ncache: test_cache\n")
	for want := 1; want <= 2; want++ {
		require.NoError(t, wi.Connect(t.Context()))
		err := fvReadWithin(t, wi)
		require.Equal(t, codes.Internal, status.Code(err), "connection %d: %v", want, err)
		require.ErrorIs(t, fvReadWithin(t, wi), service.ErrNotConnected, "connection %d", want)
		require.Equal(t, int32(want), fake.calls.Load())
	}
	require.NoError(t, fvCloseWithin(t, wi))
}

// TestC20_WatchCallFails: when the Watch call itself fails, here because the
// context of Connect is done, Read reports a lost connection.
func TestC20_WatchCallFails(t *testing.T) {
	wi, _ := watchInputFromConf(t, "endpoint: "+fvServe(t, &fvWatchServer{})+"\ncache: test_cache\n")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, wi.Connect(ctx))
	require.ErrorIs(t, fvReadWithin(t, wi), service.ErrNotConnected)
	require.NoError(t, fvCloseWithin(t, wi))
}

// TestC20_ServerDown: with no server at the endpoint, Connect succeeds, Read
// reports a lost connection, and Close leaves no watch goroutine.
func TestC20_ServerDown(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	wi, _ := watchInputFromConf(t, "endpoint: "+addr+"\ncache: test_cache\n")
	require.NoError(t, wi.Connect(t.Context()))
	// The failure is on the Watch call or on the first Recv: only the
	// second gives Read an error before the lost connection.
	err = fvReadWithin(t, wi)
	if !errors.Is(err, service.ErrNotConnected) {
		require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
		err = fvReadWithin(t, wi)
	}
	require.ErrorIs(t, err, service.ErrNotConnected)
	require.NoError(t, fvCloseWithin(t, wi))
	select {
	case <-wi.watchDone:
	default:
		t.Fatal("the watch goroutine runs after Close")
	}
}

// TestC20_CloseNeverConnected: Close of an input with no Connect returns.
func TestC20_CloseNeverConnected(t *testing.T) {
	wi, _ := watchInputFromConf(t, "endpoint: localhost:50051\ncache: test_cache\n")
	require.NoError(t, fvCloseWithin(t, wi))
}

// fvTwoUpdatesServer sends two updates on each Watch call and keeps the
// stream open.
type fvTwoUpdatesServer struct {
	v1.UnimplementedWatchServiceServer
	sent atomic.Bool
}

func (s *fvTwoUpdatesServer) Watch(_ *v1.WatchRequest, stream grpc.ServerStreamingServer[v1.WatchResponse]) error {
	for i := 1; i <= 2; i++ {
		if err := stream.Send(&v1.WatchResponse{ChangesThrough: &v1.ZedToken{Token: strconv.Itoa(i)}}); err != nil {
			return err
		}
	}
	s.sent.Store(true)
	<-stream.Context().Done()
	return nil
}

// TestC20_CloseWhileSendBlocked: Close returns while the watch goroutine
// waits to hand an update to Read, and the goroutine stops.
func TestC20_CloseWhileSendBlocked(t *testing.T) {
	fake := &fvTwoUpdatesServer{}
	wi, _ := watchInputFromConf(t, "endpoint: "+fvServe(t, fake)+"\ncache: test_cache\n")
	require.NoError(t, wi.Connect(t.Context()))
	require.Eventually(t, fake.sent.Load, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, fvCloseWithin(t, wi))
	select {
	case <-wi.watchDone:
	default:
		t.Fatal("the watch goroutine runs after Close")
	}
}
