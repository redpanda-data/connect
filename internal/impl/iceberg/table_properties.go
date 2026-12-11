// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// parseTableProperties reads the table_properties field: the Iceberg table
// properties that the output sets on the tables it writes. It returns nil
// when the field is absent.
//
// Any key is allowed except these, which fail at startup:
//   - keys with reservedTablePropertyPrefix, which carry connector semantics.
//   - the keys iceberg-go reserves (table.ReservedProperties). SetProperties
//     refuses them, and at creation format-version selects the table version
//     instead of a property.
//
// There is no list of known keys: engines read their own keys, so a key
// that Connect does not know can still be valid.
func parseTableProperties(conf *service.ParsedConfig) (iceberg.Properties, error) {
	props, err := conf.FieldStringMap(ioFieldTableProperties)
	if err != nil {
		return nil, err
	}
	// An absent field reads as an empty map.
	if len(props) == 0 {
		return nil, nil
	}
	// Sorted, so the error names the same key on every start.
	for _, k := range slices.Sorted(maps.Keys(props)) {
		switch {
		case hasReservedPrefix(k):
			return nil, fmt.Errorf("%s: key %q is reserved for the connector", ioFieldTableProperties, k)
		case slices.Contains(table.ReservedProperties[:], k):
			return nil, fmt.Errorf("%s: key %q is reserved by Iceberg", ioFieldTableProperties, k)
		}
	}
	return props, nil
}

// diffTableProperties compares the table_properties config (want) with the
// properties of an existing table (have). missing holds the keys the table
// does not have, which the maintenance pass stages. mismatched holds the
// sorted keys whose table value differs from the configured value; the table
// keeps those values, because another tool or engine may have set them on
// purpose.
//
// A key for which skip is true is in neither result. The committer passes the
// keys its prohibited-key stripper learned: the stripper would remove such a
// key below iceberg-go's empty-commit check and send a commit with no updates.
func diffTableProperties(want, have iceberg.Properties, skip func(string) bool) (missing iceberg.Properties, mismatched []string) {
	missing = iceberg.Properties{}
	for k, v := range want {
		if skip(k) {
			continue
		}
		cur, exists := have[k]
		switch {
		case !exists:
			missing[k] = v
		// Case is ignored, so "TRUE" written by another engine matches a
		// configured "true".
		case !strings.EqualFold(cur, v):
			mismatched = append(mismatched, k)
		}
	}
	// Sorted, so the warning lists the keys in a stable order.
	slices.Sort(mismatched)
	return missing, mismatched
}
