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
)

// lineBreakEscaper replaces each character that YAML reads as a line break
// with its escape in a double quoted YAML string. The line feed is left out,
// as the config reader escapes it itself.
var lineBreakEscaper = strings.NewReplacer(
	"\r", `\r`,
	"\u0085", `\N`,
	"\u2028", `\L`,
	"\u2029", `\P`,
)

// ForConfig returns a lookup for values that are substituted into the text
// of a config before it is parsed as YAML. A value with a line break could
// otherwise end the line it is on and add config of its own, so line breaks
// are escaped. In a double quoted string the value is then read back as it
// was, and anywhere else the escape stays as text, as it does for a line feed.
func ForConfig(fn LookupFn) LookupFn {
	return func(ctx context.Context, key string) (string, bool) {
		v, ok := fn(ctx, key)
		return lineBreakEscaper.Replace(v), ok
	}
}
