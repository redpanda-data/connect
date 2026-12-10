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

//go:build linux

package rpcplugin

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/rpcplugin/runtimepb"
	"github.com/redpanda-data/connect/v4/internal/rpcplugin/subprocess"
)

// fvProcClient is a plugin whose Init succeeds and whose ProcessBatch and
// Close fail, as for a plugin that exited.
type fvProcClient struct{ inits int }

func (c *fvProcClient) Init(context.Context, *runtimepb.BatchProcessorInitRequest, ...grpc.CallOption) (*runtimepb.BatchProcessorInitResponse, error) {
	c.inits++
	return &runtimepb.BatchProcessorInitResponse{}, nil
}

func (*fvProcClient) ProcessBatch(context.Context, *runtimepb.BatchProcessorProcessBatchRequest, ...grpc.CallOption) (*runtimepb.BatchProcessorProcessBatchResponse, error) {
	return nil, errors.New("connection refused")
}

func (*fvProcClient) Close(context.Context, *runtimepb.BatchProcessorCloseRequest, ...grpc.CallOption) (*runtimepb.BatchProcessorCloseResponse, error) {
	return nil, errors.New("connection refused")
}

// fvProc starts cmd as the plugin process of a processor with fvProcClient.
func fvProc(t *testing.T, cmd ...string) (*processor, *fvProcClient) {
	proc, err := subprocess.New(cmd, nil)
	require.NoError(t, err)
	require.NoError(t, proc.Start())
	t.Cleanup(func() { _ = proc.Close(context.Background()) })
	client := &fvProcClient{}
	return &processor{cfgValue: map[string]any{}, proc: proc, client: client}, client
}

// TestFV_Finding_K892: Close ends the plugin process also when the Close
// call to the plugin fails.
func TestFV_Finding_K892(t *testing.T) {
	p, _ := fvProc(t, "sleep", "60")
	require.True(t, p.proc.IsRunning())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.Error(t, p.Close(ctx))
	assert.False(t, p.proc.IsRunning(), "the plugin process runs after Close")
}

// errFVClose is the error of the Close call of the fake input and output.
var errFVClose = errors.New("connection refused")

// fvInputClient is a plugin input whose Close call fails.
type fvInputClient struct {
	runtimepb.BatchInputServiceClient
}

func (fvInputClient) Close(context.Context, *runtimepb.BatchInputCloseRequest, ...grpc.CallOption) (*runtimepb.BatchInputCloseResponse, error) {
	return nil, errFVClose
}

// fvOutputClient is a plugin output whose Close call fails.
type fvOutputClient struct {
	runtimepb.BatchOutputServiceClient
}

func (fvOutputClient) Close(context.Context, *runtimepb.BatchOutputCloseRequest, ...grpc.CallOption) (*runtimepb.BatchOutputCloseResponse, error) {
	return nil, errFVClose
}

// fvPluginErrClient is a plugin processor that answers Close with an error.
type fvPluginErrClient struct {
	runtimepb.BatchProcessorServiceClient
}

func (fvPluginErrClient) Close(context.Context, *runtimepb.BatchProcessorCloseRequest, ...grpc.CallOption) (*runtimepb.BatchProcessorCloseResponse, error) {
	return &runtimepb.BatchProcessorCloseResponse{Error: &runtimepb.Error{Message: "flush failed"}}, nil
}

// TestK892_InputCloseEndsProcessOnRPCError: Close of a plugin input ends the
// plugin process also when the Close call to the plugin fails.
func TestK892_InputCloseEndsProcessOnRPCError(t *testing.T) {
	p, _ := fvProc(t, "sleep", "60")
	i := &input{proc: p.proc, client: fvInputClient{}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.ErrorIs(t, i.Close(ctx), errFVClose)
	assert.False(t, i.proc.IsRunning(), "the plugin process runs after Close")
}

// TestK892_OutputCloseEndsProcessOnRPCError: Close of a plugin output ends
// the plugin process also when the Close call to the plugin fails.
func TestK892_OutputCloseEndsProcessOnRPCError(t *testing.T) {
	p, _ := fvProc(t, "sleep", "60")
	o := &output{proc: p.proc, client: fvOutputClient{}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.ErrorIs(t, o.Close(ctx), errFVClose)
	assert.False(t, o.proc.IsRunning(), "the plugin process runs after Close")
}

// TestK892_CloseEndsProcessOnPluginError: Close ends the plugin process also
// when the plugin answers the Close call with an error, and returns that
// error.
func TestK892_CloseEndsProcessOnPluginError(t *testing.T) {
	p, _ := fvProc(t, "sleep", "60")
	p.client = fvPluginErrClient{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.EqualError(t, p.Close(ctx), "plugin close error: flush failed")
	assert.False(t, p.proc.IsRunning(), "the plugin process runs after Close")
}

// TestK892_CloseRemovesSocketDir: Close removes the temp dir of the plugin
// socket, also when the Close call to the plugin fails.
func TestK892_CloseRemovesSocketDir(t *testing.T) {
	p, _ := fvProc(t, "sleep", "60")
	p.sockDir = filepath.Join(t.TempDir(), "rpcn_plugin_x")
	require.NoError(t, os.Mkdir(p.sockDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(p.sockDir, "plugin.sock"), nil, 0o600))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.Error(t, p.Close(ctx))
	assert.NoDirExists(t, p.sockDir)
}

// TestK892_FailedConstructorRemovesSocketDir: a plugin processor whose
// process does not start leaves no socket dir in the temp dir.
func TestK892_FailedConstructorRemovesSocketDir(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	env := service.NewEnvironment()
	require.NoError(t, RegisterProcessorPlugin(env, ProcessorConfig{
		Name: "fv_k892_missing",
		Cmd:  []string{filepath.Join(tmp, "no-such-plugin")},
		Spec: service.NewConfigSpec(),
	}))
	b := env.NewResourceBuilder()
	require.NoError(t, b.AddProcessorYAML("label: foo\nfv_k892_missing: {}"))
	res, done, err := b.Build()
	require.NoError(t, err)
	t.Cleanup(func() { _ = done(context.Background()) })
	// The resource is made at its first use.
	require.ErrorContains(t, res.AccessProcessor(t.Context(), "foo", func(*service.ResourceProcessor) {}), "starting command")
	entries, err := os.ReadDir(tmp)
	require.NoError(t, err)
	assert.Empty(t, entries, "the socket dir of the failed plugin is left")
}

// TestK892_CloseJoinsProcessCloseError: when the Close call and the close of
// the process both fail, the error of Close holds both.
func TestK892_CloseJoinsProcessCloseError(t *testing.T) {
	ready := make(chan struct{})
	// The process ignores the stop signal, so its close waits for the
	// context, which is done.
	proc, err := subprocess.New(
		[]string{"/bin/sh", "-c", `trap "" TERM INT; echo ready; exec sleep 60`}, nil,
		subprocess.WithStdoutHook(func(string) { close(ready) }),
	)
	require.NoError(t, err)
	require.NoError(t, proc.Start())
	t.Cleanup(func() { _ = proc.Close(context.Background()) })
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("the process did not start")
	}

	p := &processor{cfgValue: map[string]any{}, proc: proc, client: &fvProcClient{}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = p.Close(ctx)
	require.ErrorContains(t, err, "unable to close plugin: connection refused")
	require.ErrorContains(t, err, "unable to close plugin process")
	require.ErrorIs(t, err, context.Canceled)
}
