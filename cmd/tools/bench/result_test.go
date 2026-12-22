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

func TestGitInfo(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	root := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		args = append([]string{
			"-C", root, "-c", "user.name=bench", "-c", "user.email=bench@example.com",
			"-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false",
		}, args...)
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	tracked := filepath.Join(root, "tracked.txt")

	// Outside a checkout there is nothing to say.
	version, sha, dirty := gitInfo(root)
	assert.Empty(t, version)
	assert.Empty(t, sha)
	assert.False(t, dirty)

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

	version, sha, dirty = gitInfo(root)
	assert.Regexp(t, `^v1\.2\.3-1-g[0-9a-f]+$`, version)
	assert.Regexp(t, `^[0-9a-f]{40}$`, sha)
	assert.False(t, dirty)

	// An untracked file does not change what was built from tracked ones.
	require.NoError(t, os.WriteFile(filepath.Join(root, "scratch.txt"), []byte("x\n"), 0o644))
	_, _, dirty = gitInfo(root)
	assert.False(t, dirty)

	require.NoError(t, os.WriteFile(tracked, []byte("three\n"), 0o644))
	_, _, dirty = gitInfo(root)
	assert.True(t, dirty)
}
