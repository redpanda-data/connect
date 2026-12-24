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

package parquet

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvOpenFDs counts the open file descriptors of the process.
func fvOpenFDs(t *testing.T) int {
	t.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skip("no /proc/self/fd")
	}
	return len(fds)
}

// TestFV_Finding_K46: a path that is not a parquet file does not leak its
// file handle. Before the fix, getOpenFile returned the error of
// parquet.OpenFile and left the handle open.
func TestFV_Finding_K46(t *testing.T) {
	dir := t.TempDir()
	const files = 20
	for i := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%02d.parquet", i)), []byte("not a parquet file"), 0o644))
	}
	conf, err := parquetInputConfig().ParseYAML("paths: ["+filepath.Join(dir, "*.parquet")+"]", nil)
	require.NoError(t, err)
	in, err := newParquetInputFromConfig(conf, service.MockResources())
	require.NoError(t, err)
	before := fvOpenFDs(t)
	for range files {
		_, _, err := in.ReadBatch(t.Context())
		require.Error(t, err)
	}
	_, _, err = in.ReadBatch(t.Context())
	require.ErrorIs(t, err, service.ErrEndOfInput)
	require.Less(t, fvOpenFDs(t)-before, files/2, "file handles left open")
}

// k46File is a file with no ReadAt whose Read fails. It counts its Close
// calls.
type k46File struct {
	closed *atomic.Int32
}

func (*k46File) Stat() (fs.FileInfo, error) { return nil, errors.New("no stat") }

func (*k46File) Read([]byte) (int, error) { return 0, errors.New("read refused") }

func (f *k46File) Close() error {
	f.closed.Add(1)
	return nil
}

// k46FS serves the same k46File for each path.
type k46FS struct {
	opened atomic.Int32
	closed atomic.Int32
}

func (f *k46FS) Open(string) (fs.File, error) {
	f.opened.Add(1)
	return &k46File{closed: &f.closed}, nil
}

// TestK46_ClosesOnReadAllError: on a filesystem without ReadAt the input
// reads the whole file into memory. When that read fails, the input closes
// the file handle.
func TestK46_ClosesOnReadAllError(t *testing.T) {
	files := &k46FS{}
	env := service.GlobalEnvironment().Clone()
	env.UseFS(service.NewFS(files))

	b := env.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML(`level: NONE`))
	require.NoError(t, b.AddInputYAML(`
parquet:
  paths: [ "k46-a.parquet" ]
`))
	require.NoError(t, b.AddBatchConsumerFunc(func(context.Context, service.MessageBatch) error {
		return nil
	}))
	stream, err := b.Build()
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- stream.Run(t.Context()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the stream did not end")
	}

	require.Equal(t, int32(1), files.opened.Load(), "files opened")
	require.Equal(t, int32(1), files.closed.Load(), "files closed")
}
