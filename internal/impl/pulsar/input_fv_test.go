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

package pulsar

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_FK167 shows that the auth.token.token field of the pulsar
// input and output is a secret, so that a printed config hides it.
func TestFV_Finding_FK167(t *testing.T) {
	check := func(name string, view *service.ConfigView) {
		if name != "pulsar" {
			return
		}
		td, err := view.TemplateData()
		require.NoError(t, err)
		found := false
		for _, f := range td.Fields {
			if f.FullName == "auth.token.token" {
				found = true
				assert.True(t, f.IsSecret, "%s auth.token.token is not a secret", name)
			}
		}
		assert.True(t, found)
	}
	service.GlobalEnvironment().WalkInputs(check)
	service.GlobalEnvironment().WalkOutputs(check)
}
