// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package secrets

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestForConfig(t *testing.T) {
	lookup := ForConfig(func(_ context.Context, key string) (string, bool) {
		if key == "missing" {
			return "", false
		}
		return key, true
	})

	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "plain value", value: "Basic abc123==", want: "Basic abc123=="},
		{name: "line feed is left to the config reader", value: "a\nb", want: "a\nb"},
		{name: "carriage return", value: "a\rb", want: `a\rb`},
		{name: "carriage return and line feed", value: "a\r\nb", want: `a\r` + "\nb"},
		{name: "next line", value: "a\u0085b", want: `a\Nb`},
		{name: "line separator", value: "a\u2028b", want: `a\Lb`},
		{name: "paragraph separator", value: "a\u2029b", want: `a\Pb`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := lookup(t.Context(), test.value)
			assert.True(t, ok)
			assert.Equal(t, test.want, got)
		})
	}

	_, ok := lookup(t.Context(), "missing")
	assert.False(t, ok)
}

const configWithSecret = `
input:
  generate:
    count: 1
    mapping: 'root = "a"'
pipeline:
  processors:
    - log:
        message: "${SECRET}"
output:
  drop: {}
`

var lineBreaks = map[string]string{
	"carriage return":     "\r",
	"next line":           "\u0085",
	"line separator":      "\u2028",
	"paragraph separator": "\u2029",
}

// buildWithSecret builds configWithSecret with the given value for its
// secret, and returns the config that was built.
func buildWithSecret(t *testing.T, secret string) (string, error) {
	t.Helper()

	lookup := ForConfig(func(context.Context, string) (string, bool) {
		return secret, true
	})
	b := service.NewStreamBuilder()
	b.SetEnvVarLookupFunc(func(key string) (string, bool) {
		return lookup(t.Context(), key)
	})
	if err := b.SetYAML(configWithSecret); err != nil {
		return "", err
	}
	return b.AsYAML()
}

// TestForConfigValueCannotAddConfig substitutes a value that closes its
// quoted string and carries on with config of its own, which replaces the
// output. With the line breaks escaped the config does not parse.
func TestForConfigValueCannotAddConfig(t *testing.T) {
	lines := []string{
		`x"`,
		`output:`,
		`  reject: injected`,
		`logger:`,
		`  static_fields:`,
		`    a: "y`,
	}

	for name, lineBreak := range lineBreaks {
		t.Run(name, func(t *testing.T) {
			_, err := buildWithSecret(t, strings.Join(lines, lineBreak))
			require.Error(t, err)
		})
	}
}

// TestForConfigKeepsValue checks that a value with line breaks is read back
// from a double quoted string as it was.
func TestForConfigKeepsValue(t *testing.T) {
	for name, lineBreak := range lineBreaks {
		t.Run(name, func(t *testing.T) {
			secret := "first line" + lineBreak + "second: line" + lineBreak + "\nthird"

			built, err := buildWithSecret(t, secret)
			require.NoError(t, err)

			var got struct {
				Pipeline struct {
					Processors []struct {
						Log struct {
							Message string `yaml:"message"`
						} `yaml:"log"`
					} `yaml:"processors"`
				} `yaml:"pipeline"`
				Output map[string]any `yaml:"output"`
			}
			require.NoError(t, yaml.Unmarshal([]byte(built), &got))

			assert.Contains(t, got.Output, "drop")
			require.Len(t, got.Pipeline.Processors, 1)
			assert.Equal(t, secret, got.Pipeline.Processors[0].Log.Message)
		})
	}
}
