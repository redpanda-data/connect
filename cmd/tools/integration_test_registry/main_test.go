// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLoadExistingRejectsUnknownKeys checks that a key in packages.json that
// testPackage does not know makes loading fail. Otherwise a misspelled key is
// ignored, and generate drops the key from packages.json without an error.
func TestLoadExistingRejectsUnknownKeys(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{
			name:    "known keys",
			data:    `[{"path":"./internal/impl/tigerbeetle","cgo":true}]`,
			wantErr: false,
		},
		{
			name:    "misspelled key",
			data:    `[{"path":"./internal/impl/tigerbeetle","gco":true}]`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, packagesJSONPath)
			require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
			require.NoError(t, os.WriteFile(p, []byte(tt.data), 0o644))
			t.Chdir(dir)

			_, err := loadExisting()
			if tt.wantErr {
				assert.ErrorContains(t, err, `unknown field "gco"`)
				return
			}
			assert.NoError(t, err)
		})
	}
}
