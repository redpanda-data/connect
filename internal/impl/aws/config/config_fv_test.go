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

package config

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvSecretFields gives the is_secret flag of each field of fields at the
// path, as the config schema shows it.
func fvSecretFields(t *testing.T, fields []*service.ConfigField, path ...string) map[string]bool {
	t.Helper()
	env := service.NewEmptyEnvironment()
	require.NoError(t, env.RegisterInput("fv_secret", service.NewConfigSpec().Fields(fields...),
		func(*service.ParsedConfig, *service.Resources) (service.Input, error) { return nil, context.Canceled }))
	raw, err := env.FullConfigSchema("", "").MarshalJSONV0()
	require.NoError(t, err)

	type field struct {
		Name     string  `json:"name"`
		IsSecret bool    `json:"is_secret"`
		Children []field `json:"children"`
	}
	var schema struct {
		Inputs []struct {
			Config field `json:"config"`
		} `json:"inputs"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	require.Len(t, schema.Inputs, 1)
	children := schema.Inputs[0].Config.Children
	for _, p := range path {
		for _, c := range children {
			if c.Name == p {
				children = c.Children
			}
		}
	}
	out := map[string]bool{}
	for _, c := range children {
		out[c.Name] = c.IsSecret
	}
	return out
}

// TestFV_Finding_K122 reads the is_secret flag of the AWS credential fields.
// The session token is a credential, as the secret is.
func TestFV_Finding_K122(t *testing.T) {
	session := fvSecretFields(t, SessionFields(), "credentials")
	assert.True(t, session["secret"])
	assert.True(t, session["token"], "credentials.token")

	iam := fvSecretFields(t, IAMAuthStaticCredentialFields())
	assert.True(t, iam["secret"])
	assert.True(t, iam["token"], "token")
}
