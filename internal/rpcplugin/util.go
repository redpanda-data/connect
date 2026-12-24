// Copyright 2025 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rpcplugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/redpanda-data/connect/v4/internal/rpcplugin/runtimepb"
	"github.com/redpanda-data/connect/v4/internal/rpcplugin/subprocess"
)

var (
	retryCount     = 3
	maxStartupTime = 30 * time.Second
)

func exponentialBackoffOpts() []backoff.ExponentialBackOffOpts {
	mst := maxStartupTime
	if os.Getenv("CI") != "" {
		mst = 120 * time.Second
	}

	return []backoff.ExponentialBackOffOpts{
		backoff.WithInitialInterval(100 * time.Millisecond),
		backoff.WithMaxInterval(5 * time.Second),
		backoff.WithMaxElapsedTime(mst),
	}
}

// newUnixSocketAddr returns the address of a socket in a new temp dir, and
// the dir.
func newUnixSocketAddr() (addr, dir string, err error) {
	dir, err = os.MkdirTemp(os.TempDir(), "rpcn_plugin_*")
	if err != nil {
		return "", "", fmt.Errorf("unable to create temp dir: %w", err)
	}
	return "unix:" + filepath.Join(dir, "plugin.sock"), dir, nil
}

// closePlugin closes proc and removes the socket dir after the Close call of
// a plugin, which gave callErr or the plugin error of respErr, and joins the
// errors.
func closePlugin(ctx context.Context, proc *subprocess.Subprocess, sockDir string, callErr error, respErr func() *runtimepb.Error) error {
	var err error
	if callErr != nil {
		err = fmt.Errorf("unable to close plugin: %w", callErr)
	} else if perr := runtimepb.ProtoToError(respErr()); perr != nil {
		err = fmt.Errorf("plugin close error: %w", perr)
	}
	if perr := proc.Close(ctx); perr != nil {
		err = errors.Join(err, fmt.Errorf("unable to close plugin process: %w", perr))
	}
	if rerr := os.RemoveAll(sockDir); rerr != nil {
		err = errors.Join(err, fmt.Errorf("unable to remove plugin socket dir: %w", rerr))
	}
	return err
}
