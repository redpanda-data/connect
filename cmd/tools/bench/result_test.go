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
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gitIn returns a function that runs git in root.
func gitIn(t *testing.T, root string) func(args ...string) {
	t.Helper()
	return func(args ...string) {
		t.Helper()
		args = append([]string{
			"-C", root, "-c", "user.name=bench", "-c", "user.email=bench@example.com",
			"-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false",
		}, args...)
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
}

func TestGitInfo(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	root := t.TempDir()
	git := gitIn(t, root)
	tracked := filepath.Join(root, "tracked.txt")

	// Outside a checkout there is nothing to say.
	assert.Equal(t, treeInfo{}, gitInfo(root))

	git("init", "--quiet")
	require.NoError(t, os.WriteFile(tracked, []byte("one\n"), 0o644))
	git("add", "tracked.txt")
	git("commit", "--quiet", "-m", "one")
	git("tag", "v1.2.3")
	require.NoError(t, os.WriteFile(tracked, []byte("two\n"), 0o644))
	git("commit", "--quiet", "-am", "two")
	// The repository also tags its Go submodules. Those are not releases of
	// Connect, even when they are the nearest tag.
	git("tag", "public/bundle/enterprise/v1.2.4")

	info := gitInfo(root)
	assert.Regexp(t, `^v1\.2\.3-1-g[0-9a-f]+$`, info.version)
	assert.Regexp(t, `^[0-9a-f]{40}$`, info.sha)
	assert.False(t, info.dirty)

	// An untracked file does not change what was built from tracked ones.
	require.NoError(t, os.WriteFile(filepath.Join(root, "scratch.txt"), []byte("x\n"), 0o644))
	assert.False(t, gitInfo(root).dirty)

	require.NoError(t, os.WriteFile(tracked, []byte("three\n"), 0o644))
	assert.True(t, gitInfo(root).dirty)
}

func TestBinaryInfoOfALocalBuild(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	root := t.TempDir()
	git := gitIn(t, root)
	bin := filepath.Join(t.TempDir(), "connect")
	build := func() {
		t.Helper()
		cmd := exec.Command("go", "build", "-buildvcs=true", "-o", bin, ".")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
	source := filepath.Join(root, "main.go")
	require.NoError(t, os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/connect\n\ngo 1.24\n"), 0o644))
	require.NoError(t, os.WriteFile(source, []byte("package main\n\nfunc main() {}\n"), 0o644))
	git("init", "--quiet")
	git("add", ".")
	git("commit", "--quiet", "-m", "one")
	git("tag", "v1.2.3")

	build()
	got := binaryInfo(t.Context(), bin)
	assert.Equal(t, "v1.2.3", got.version)
	assert.Regexp(t, `^[0-9a-f]{40}$`, got.sha)
	assert.False(t, got.dirty)

	require.NoError(t, os.WriteFile(source, []byte("package main\n\nfunc main() { println() }\n"), 0o644))
	build()
	assert.True(t, binaryInfo(t.Context(), bin).dirty)
}

// A released binary has no commit in its build information, only the version
// that the release set at link time.
func TestBinaryInfoOfARelease(t *testing.T) {
	bin := writeScript(t, `echo "Version: 4.115.7"; echo "Date: 2026-12-15T11:05:59Z"`)
	assert.Equal(t, treeInfo{version: "v4.115.7"}, binaryInfo(t.Context(), bin))
}

func TestBinaryInfoUnknown(t *testing.T) {
	assert.Equal(t, treeInfo{}, binaryInfo(t.Context(), writeScript(t, `echo "Version: "`)))
}

// writeScript returns the path of an executable shell script.
func writeScript(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "connect")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755))
	return path
}
