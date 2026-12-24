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

package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// presentEnv is a host where every tool, variable and port is available.
func presentEnv() preflightEnv {
	return preflightEnv{
		lookPath: func(name string) (string, error) { return "/usr/bin/" + name, nil },
		getenv:   func(string) string { return "set" },
		goarch:   "arm64",
		portFree: func(int) bool { return true },
		dockerUp: func(context.Context) error { return nil },
	}
}

func TestPreflightAllPresent(t *testing.T) {
	req := Requires{
		Tools: []string{"docker", "go", "psql"},
		Env:   []string{"PG_DSN", "LICENSE_FILEPATH|LICENSE"},
		Ports: []int{5432},
		Arch:  []string{"arm64", "amd64"},
	}
	assert.Nil(t, preflight(t.Context(), req, false, presentEnv()))
}

func TestPreflightMissingTool(t *testing.T) {
	env := presentEnv()
	env.lookPath = func(name string) (string, error) {
		if name == "psql" {
			return "", errors.New("not found")
		}
		return "/usr/bin/" + name, nil
	}
	got := preflight(t.Context(), Requires{Tools: []string{"go", "psql"}}, false, env)
	assert.Equal(t, []string{"tool not found on PATH: psql"}, got)
}

func TestPreflightDockerDown(t *testing.T) {
	env := presentEnv()
	env.dockerUp = func(context.Context) error { return errors.New("cannot connect") }
	got := preflight(t.Context(), Requires{Tools: []string{"docker"}}, false, env)
	assert.Equal(t, []string{"docker daemon is not answering"}, got)

	// The daemon is only asked about when the suite needs docker.
	assert.Nil(t, preflight(t.Context(), Requires{Tools: []string{"go"}}, false, env))
}

func TestPreflightEnvEitherOr(t *testing.T) {
	env := presentEnv()
	env.getenv = func(string) string { return "" }
	got := preflight(t.Context(), Requires{Env: []string{"A|B"}}, false, env)
	assert.Equal(t, []string{"environment variable not set: A or B"}, got)

	got = preflight(t.Context(), Requires{Env: []string{"A"}}, false, env)
	assert.Equal(t, []string{"environment variable not set: A"}, got)

	env.getenv = func(name string) string {
		if name == "B" {
			return "/path/to/licence"
		}
		return ""
	}
	assert.Nil(t, preflight(t.Context(), Requires{Env: []string{"A|B"}}, false, env))
}

func TestPreflightPortBusy(t *testing.T) {
	env := presentEnv()
	env.portFree = func(port int) bool { return port != 5432 }
	req := Requires{Ports: []int{8000, 5432}}
	assert.Equal(t, []string{"port in use: 5432"}, preflight(t.Context(), req, false, env))
	// A suite that is already up holds its own ports.
	assert.Nil(t, preflight(t.Context(), req, true, env))
}

func TestPreflightArch(t *testing.T) {
	got := preflight(t.Context(), Requires{Arch: []string{"amd64"}}, false, presentEnv())
	assert.Equal(t, []string{"host architecture arm64 is not supported by this suite (needs: amd64)"}, got)
}

func TestPreflightReportsEverything(t *testing.T) {
	env := presentEnv()
	env.lookPath = func(string) (string, error) { return "", errors.New("not found") }
	env.getenv = func(string) string { return "" }
	got := preflight(t.Context(), Requires{Tools: []string{"psql"}, Env: []string{"PG_DSN"}}, false, env)
	assert.Equal(t, []string{
		"tool not found on PATH: psql",
		"environment variable not set: PG_DSN",
	}, got)
}

func TestTCPPortFree(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	// A listener on the loopback address only is still a busy port.
	assert.False(t, tcpPortFree(port))
	require.NoError(t, l.Close())
	assert.True(t, tcpPortFree(port))
}

func TestRunPreflight(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	writeSuite(t, root, "internal/impl/gadget/bench", strings.Replace(validManifest, "widget_cdc", "Gadget", 1), validTaskfile)
	writeSuite(t, root, "internal/impl/widget/bench/kafka-connect", "name: widget_kc\nkind: comparison\nsummary: Kafka Connect\n", "")
	suites, err := discover(root)
	require.NoError(t, err)

	run := func(ref, scenario string, env preflightEnv) (string, error) {
		var buf bytes.Buffer
		err := runPreflight(t.Context(), &buf, root, suites, ref, scenario, false, env)
		return buf.String(), err
	}

	out, err := run("widget_cdc", "streaming", presentEnv())
	require.NoError(t, err)
	assert.Empty(t, out)

	// An empty scenario is the default one.
	_, err = run("widget_cdc", "", presentEnv())
	require.NoError(t, err)

	_, err = run("widget_cdc", "nope", presentEnv())
	require.ErrorContains(t, err, "snapshot, streaming")

	_, err = run("internal/impl/gadget/bench", "", presentEnv())
	require.ErrorContains(t, err, "does not honour the benchmark contract")
	require.ErrorContains(t, err, `name "Gadget"`)

	_, err = run("widget_kc", "", presentEnv())
	require.ErrorContains(t, err, "comparison suite")

	env := presentEnv()
	env.getenv = func(string) string { return "" }
	env.dockerUp = func(context.Context) error { return errors.New("down") }
	out, err = run("widget_cdc", "", env)
	require.ErrorContains(t, err, "2 prerequisites missing")
	assert.Equal(t, "missing: docker daemon is not answering\nmissing: environment variable not set: WIDGET_DSN\n", out)
}
