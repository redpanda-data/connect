// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package dynamodb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/license"
)

// licensedMockResources returns mock resources carrying a valid test
// Enterprise licence, as aws_dynamodb_cdc refuses to start without one.
func licensedMockResources() *service.Resources {
	res := service.MockResources()
	license.InjectTestService(res)
	return res
}

func TestDynamoDBCDCInputRequiresEnterpriseLicense(t *testing.T) {
	pConf, err := dynamoDBCDCInputConfig().ParseYAML(`
tables: [a]
checkpoint_table: ckpt
region: us-east-1
`, nil)
	require.NoError(t, err)

	_, err = newDynamoDBCDCInputFromConfig(pConf, service.MockResources())
	require.ErrorContains(t, err, "Redpanda Enterprise Edition license")

	_, err = newDynamoDBCDCInputFromConfig(pConf, licensedMockResources())
	require.NoError(t, err)
}
