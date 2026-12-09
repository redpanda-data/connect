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

// learnProhibitedCreateKeys records in prohibited the keys that a rejected
// CreateTable names as prohibited, when they are keys of configured. It
// returns the keys it learned, nil when there are none.
//
// Only configured keys are learned: a create sends no other key that may be
// stripped, and a rejection that names a connector key must fail the create.
// The commit path learns keys through propertyStrippingCatalog instead,
// which a create does not go through.
func learnProhibitedCreateKeys(err error, configured iceberg.Properties, prohibited *prohibitedKeySet) []string {
	var learned []string
	for _, k := range parseProhibitedPropertyKeys(err) {
		if _, ok := configured[k]; !ok || hasReservedPrefix(k) {
			continue
		}
		if prohibited.add(k) {
			learned = append(learned, k)
		}
	}
	return learned
}
