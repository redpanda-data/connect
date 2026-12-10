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
	"unicode"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// parseTableProperties reads the table_properties field: the Iceberg table
// properties that the output sets on the tables it creates. It returns nil
// when the field is absent.
//
// Any key is allowed except these, which fail at startup:
//   - keys with reservedTablePropertyPrefix, which carry connector semantics.
//   - the keys iceberg-go reserves (table.ReservedProperties). SetProperties
//     refuses them, and at creation format-version selects the table version
//     instead of a property.
//   - commit.manifest-merge.enabled when commit.manifest_merge_enabled is
//     true, which sets the same key.
//
// There is no list of known keys: engines read their own keys, so a key
// that Connect does not know can still be valid.
func parseTableProperties(conf *service.ParsedConfig, commitCfg CommitConfig) (iceberg.Properties, error) {
	if !conf.Contains(ioFieldTableProperties) {
		return nil, nil
	}
	props, err := conf.FieldStringMap(ioFieldTableProperties)
	if err != nil {
		return nil, err
	}
	// Sorted, so the error names the same key on every start.
	for _, k := range slices.Sorted(maps.Keys(props)) {
		switch {
		case k == "":
			return nil, fmt.Errorf("%s: empty key", ioFieldTableProperties)
		case hasReservedPrefix(k):
			return nil, fmt.Errorf("%s: key %q is reserved for the connector", ioFieldTableProperties, k)
		case slices.Contains(table.ReservedProperties[:], k):
			return nil, fmt.Errorf("%s: key %q is reserved by Iceberg", ioFieldTableProperties, k)
		case k == table.ManifestMergeEnabledKey && commitCfg.ManifestMergeEnabled:
			return nil, fmt.Errorf("%s: key %q conflicts with %s.%s: true, set only one of them", ioFieldTableProperties, k, ioFieldCommit, ioFieldManifestMergeEnabled)
		}
	}
	if len(props) == 0 {
		return nil, nil
	}
	return props, nil
}

// createTableProperties returns the properties for a new table: the
// configured table properties without the keys in prohibited, plus pin.
// pin holds the connector's own keys and is never filtered, so a catalog
// that refuses one of them fails the create.
func createTableProperties(configured iceberg.Properties, prohibited *prohibitedKeySet, pin iceberg.Properties) iceberg.Properties {
	out := make(iceberg.Properties, len(configured)+len(pin))
	for k, v := range configured {
		if !prohibited.has(k) {
			out[k] = v
		}
	}
	maps.Copy(out, pin)
	return out
}

// learnProhibitedCreateKeys records in prohibited the configured keys that a
// rejected CreateTable names as prohibited, and returns them in the order
// the rejection names them. It returns nil when there are none.
//
// The keys are matched against configured, not parsed with
// parseProhibitedPropertyKeys: a configured key can have any shape, for
// example "owner" with no dot. configured is the allow-list, so a rejection
// that names a connector key fails the create.
func learnProhibitedCreateKeys(err error, configured iceberg.Properties, prohibited *prohibitedKeySet) []string {
	m := prohibitedKeysRe.FindStringSubmatch(err.Error())
	if m == nil {
		return nil
	}
	var learned []string
	for tok := range strings.FieldsFuncSeq(m[1], func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
		tok = strings.Trim(tok, "\"'`[]()")
		// A trailing dot ends the sentence that lists the keys ("... keys:
		// owner. Remove them."), so the words after it are prose.
		key, endOfList := strings.CutSuffix(tok, ".")
		if _, exists := configured[key]; exists && prohibited.add(key) {
			learned = append(learned, key)
		}
		if endOfList {
			break
		}
	}
	return learned
}
