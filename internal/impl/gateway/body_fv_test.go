// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package gateway

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/common-go/authz"

	"github.com/redpanda-data/connect/v4/internal/gateway"
)

// fvGateway is a gateway input with the config yamlConf and no JWT
// validation, and its handler.
func fvGateway(t *testing.T, yamlConf string) (*Input, http.Handler) {
	t.Helper()
	t.Setenv("REDPANDA_CLOUD_GATEWAY_ADDRESS", "127.0.0.1:0")
	pConf, err := InputSpec().ParseYAML(yamlConf, nil)
	require.NoError(t, err)
	in, err := InputFromParsed(pConf, service.MockResources())
	require.NoError(t, err)
	m := mux.NewRouter()
	require.NoError(t, in.RegisterCustomMux(m))
	return in, m
}

// TestFV_FindingS32 closes a gateway input that never connected (the
// address is in use, then the pipeline stops). Close must not panic; before
// the fix it calls Shutdown on a nil server.
func TestFV_FindingS32(t *testing.T) {
	in, _ := fvGateway(t, `path: /in`)
	assert.NotPanics(t, func() { _ = in.Close(t.Context()) })
}

// TestGatewayCloseAfterFailedConnect: the address of the gateway is in use,
// so Connect fails. Close then returns with no error and no panic.
func TestGatewayCloseAfterFailedConnect(t *testing.T) {
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	t.Setenv("REDPANDA_CLOUD_GATEWAY_ADDRESS", l.Addr().String())
	pConf, err := InputSpec().ParseYAML(`path: /in`, nil)
	require.NoError(t, err)
	in, err := InputFromParsed(pConf, service.MockResources())
	require.NoError(t, err)

	require.Error(t, in.Connect(t.Context()))
	assert.NotPanics(t, func() {
		assert.NoError(t, in.Close(t.Context()))
	})
}

// TestGatewayCloseNeverConnectedClosesAuthz: Close of an input that never
// connected still closes its authorization policy, so a later change of the
// policy file is not loaded.
func TestGatewayCloseNeverConnectedClosesAuthz(t *testing.T) {
	const (
		resource  authz.ResourceName = "organizations/test-org/resourcegroups/default/dataplanes/test-service"
		principal authz.PrincipalID  = "User:test@example.com"
	)
	policy := func(permission string) []byte {
		return []byte(`roles:
  - id: test.admin
    permissions:
      - ` + permission + `

bindings:
  - role: test.admin
    principal: ` + string(principal) + `
    scope: ` + string(resource) + `
`)
	}
	policyFile := filepath.Join(t.TempDir(), "policy.yaml")
	require.NoError(t, os.WriteFile(policyFile, policy(string(gatewayPermission)), 0o644))

	t.Setenv("REDPANDA_CLOUD_GATEWAY_ADDRESS", "127.0.0.1:0")
	pConf, err := InputSpec().ParseYAML(`path: /in`, nil)
	require.NoError(t, err)
	mgr := service.MockResources()
	gateway.SetManagerAuthzConfig(mgr, gateway.AuthzConfig{ResourceName: resource, PolicyFile: policyFile})
	in, err := InputFromParsed(pConf, mgr)
	require.NoError(t, err)
	require.NotNil(t, in.authzPolicy)
	allowed := func() bool { return in.authzPolicy.Authorizer(gatewayPermission).Check(principal) }
	require.True(t, allowed())

	// The watcher is live before Close: a change of the file is loaded.
	require.NoError(t, os.WriteFile(policyFile, policy("other_permission"), 0o644))
	require.Eventually(t, func() bool { return !allowed() }, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, in.Close(t.Context()))

	require.NoError(t, os.WriteFile(policyFile, policy(string(gatewayPermission)), 0o644))
	assert.Never(t, allowed, time.Second, 10*time.Millisecond, "the policy was loaded after Close")
}
