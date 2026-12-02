// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"fmt"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/sijms/go-ora/v2/configurations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/xstream"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestBuildConnectionURL(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		overrides   map[string]string
		wantHost    string
		wantUser    string
		wantPass    string
		wantPath    string
		wantQuery   url.Values
		errContains string
	}{
		{
			name:     "standard URL round-trips correctly",
			input:    "oracle://user:pass@localhost:1521/myservice",
			wantHost: "localhost:1521",
			wantUser: "user",
			wantPass: "pass",
			wantPath: "/myservice",
		},
		{
			name:     "default port 1521 when port is omitted",
			input:    "oracle://user:pass@localhost/myservice",
			wantHost: "localhost:1521",
			wantUser: "user",
			wantPass: "pass",
			wantPath: "/myservice",
		},
		{
			name:     "special characters in credentials are preserved",
			input:    "oracle://us%40er:p%40ss%3Aword@localhost:1521/myservice",
			wantHost: "localhost:1521",
			wantUser: "us@er",
			wantPass: "p@ss:word",
			wantPath: "/myservice",
		},
		{
			name:      "existing query params are carried through",
			input:     "oracle://user:pass@localhost:1521/myservice?ssl=true&timeout=30",
			wantHost:  "localhost:1521",
			wantUser:  "user",
			wantPass:  "pass",
			wantPath:  "/myservice",
			wantQuery: url.Values{"ssl": {"true"}, "timeout": {"30"}},
		},
		{
			name:     "no credentials does not panic",
			input:    "oracle://localhost:1521/myservice",
			wantHost: "localhost:1521",
			wantPath: "/myservice",
		},
		{
			name:        "invalid port returns error",
			input:       "oracle://user:pass@host:notaport/svc",
			errContains: "invalid port",
		},
		{
			name:        "JDBC scheme is rejected",
			input:       "jdbc:oracle:thin:@//localhost:1521/myservice",
			errContains: `unsupported connection string scheme "jdbc"`,
		},
		// override tests
		{
			name:      "ssl override is injected",
			input:     "oracle://user:pass@localhost:1521/myservice",
			overrides: map[string]string{"SSL": "true"},
			wantHost:  "localhost:1521",
			wantUser:  "user",
			wantPass:  "pass",
			wantPath:  "/myservice",
			wantQuery: url.Values{"SSL": {"true"}},
		},
		{
			name:      "ssl_verify override is injected",
			input:     "oracle://user:pass@localhost:1521/myservice",
			overrides: map[string]string{"SSL VERIFY": "false"},
			wantHost:  "localhost:1521",
			wantUser:  "user",
			wantPass:  "pass",
			wantPath:  "/myservice",
			wantQuery: url.Values{"SSL VERIFY": {"false"}},
		},
		{
			name:      "override wins over matching param in connection string",
			input:     "oracle://user:pass@localhost:1521/myservice?SSL=false",
			overrides: map[string]string{"SSL": "true"},
			wantHost:  "localhost:1521",
			wantUser:  "user",
			wantPass:  "pass",
			wantPath:  "/myservice",
			wantQuery: url.Values{"SSL": {"true"}},
		},
		// wallet tests
		{
			name:      "wallet path injects WALLET and SSL params",
			input:     "oracle://user:pass@localhost:1521/myservice",
			overrides: map[string]string{"WALLET": "/opt/oracle/wallet", "SSL": "true"},
			wantHost:  "localhost:1521",
			wantUser:  "user",
			wantPass:  "pass",
			wantPath:  "/myservice",
			wantQuery: url.Values{"WALLET": {"/opt/oracle/wallet"}, "SSL": {"true"}},
		},
		{
			name:      "wallet path with password injects WALLET, WALLET PASSWORD and SSL params",
			input:     "oracle://user:pass@localhost:1521/myservice",
			overrides: map[string]string{"WALLET": "/opt/oracle/wallet", "WALLET PASSWORD": "s3cr3t", "SSL": "true"},
			wantHost:  "localhost:1521",
			wantUser:  "user",
			wantPass:  "pass",
			wantPath:  "/myservice",
			wantQuery: url.Values{"WALLET": {"/opt/oracle/wallet"}, "WALLET PASSWORD": {"s3cr3t"}, "SSL": {"true"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := buildConnectionString(tt.input, tt.overrides, service.MockResources().Logger())
			if tt.errContains != "" {
				require.ErrorContains(t, err, tt.errContains)
				return
			}
			require.NoError(t, err)

			parsed, err := url.Parse(result)
			require.NoError(t, err)

			assert.Equal(t, tt.wantHost, parsed.Host)
			assert.Equal(t, tt.wantPath, parsed.Path)

			if tt.wantUser != "" || tt.wantPass != "" {
				require.NotNil(t, parsed.User)
				assert.Equal(t, tt.wantUser, parsed.User.Username())
				gotPass, _ := parsed.User.Password()
				assert.Equal(t, tt.wantPass, gotPass)
			} else if parsed.User != nil {
				assert.Empty(t, parsed.User.Username())
			}

			gotQuery := parsed.Query()
			for key, wantVals := range tt.wantQuery {
				assert.Equal(t, wantVals, gotQuery[key], "query param %q", key)
			}
		})
	}
}

func TestParseSnapshotMode(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer: {}
`
	tests := []struct {
		name string
		yaml string
		want SnapshotMode
	}{
		{
			name: "omitted defaults to none",
			yaml: minimalOracleCDCYAML,
			want: SnapshotModeNone,
		},
		{
			name: "explicit none",
			yaml: minimalOracleCDCYAML + "snapshot_mode: none\n",
			want: SnapshotModeNone,
		},
		{
			name: "snapshot_only",
			yaml: minimalOracleCDCYAML + "snapshot_mode: snapshot_only\n",
			want: SnapshotModeSnapshotOnly,
		},
		{
			name: "snapshot_and_stream",
			yaml: minimalOracleCDCYAML + "snapshot_mode: snapshot_and_stream\n",
			want: SnapshotModeSnapshotAndStream,
		},
		{
			// backward compat: stream_snapshot: true with no snapshot_mode set
			name: "stream_snapshot true upgrades to snapshot_and_stream",
			yaml: minimalOracleCDCYAML + "stream_snapshot: true\n",
			want: SnapshotModeSnapshotAndStream,
		},
		{
			// explicit snapshot_mode: none must win over stream_snapshot: true
			name: "explicit snapshot_mode none overrides stream_snapshot true",
			yaml: minimalOracleCDCYAML + "snapshot_mode: none\nstream_snapshot: true\n",
			want: SnapshotModeNone,
		},
		{
			// explicit snapshot_mode wins over stream_snapshot: true
			name: "explicit snapshot_mode snapshot_only overrides stream_snapshot true",
			yaml: minimalOracleCDCYAML + "snapshot_mode: snapshot_only\nstream_snapshot: true\n",
			want: SnapshotModeSnapshotOnly,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(tt.yaml, nil)
			require.NoError(t, err)
			got, err := parseSnapshotMode(conf)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParsePrefetchRowsConfig(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer: {}
`
	t.Run("unset defaults to 500", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML, nil)
		require.NoError(t, err)

		overrides := map[string]string{}
		got, err := parsePrefetchRowsConfig(conf, overrides, service.MockResources().Logger())
		require.NoError(t, err)
		assert.Equal(t, 500, got)
		assert.Equal(t, map[string]string{"PREFETCH_ROWS": "500"}, overrides)
	})

	t.Run("set value becomes a PREFETCH_ROWS override", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML+"prefetch_rows: 5000\n", nil)
		require.NoError(t, err)

		overrides := map[string]string{}
		got, err := parsePrefetchRowsConfig(conf, overrides, service.MockResources().Logger())
		require.NoError(t, err)
		assert.Equal(t, 5000, got)
		assert.Equal(t, map[string]string{"PREFETCH_ROWS": "5000"}, overrides)
	})

	t.Run("non-positive values are rejected", func(t *testing.T) {
		for _, tt := range []struct {
			name  string
			value int
		}{
			{"zero", 0},
			{"negative", -1},
		} {
			t.Run(tt.name, func(t *testing.T) {
				conf, err := oracleDBStreamConfigSpec.ParseYAML(
					fmt.Sprintf(minimalOracleCDCYAML+"prefetch_rows: %d\n", tt.value), nil)
				require.NoError(t, err)

				overrides := map[string]string{}
				_, err = parsePrefetchRowsConfig(conf, overrides, service.MockResources().Logger())
				assert.Error(t, err)
				assert.Empty(t, overrides)
			})
		}
	})

	t.Run("connection_string PREFETCH_ROWS takes precedence", func(t *testing.T) {
		for _, tt := range []struct {
			name         string
			prefetchRows string
		}{
			{"over the default", ""},
			{"over the field", "prefetch_rows: 5000\n"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				for _, key := range []string{"PREFETCH_ROWS", "prefetch_rows"} {
					conf, err := oracleDBStreamConfigSpec.ParseYAML(`connection_string: "oracle://user:pass@host:1521/svc?`+key+`=100"
include:
  - SCHEMA.TABLE
logminer: {}
`+tt.prefetchRows, nil)
					require.NoError(t, err)

					connStr, err := conf.FieldString(ociFieldConnectionString)
					require.NoError(t, err)

					overrides := map[string]string{}
					got, err := parsePrefetchRowsConfig(conf, overrides, service.MockResources().Logger())
					require.NoError(t, err)
					assert.Equal(t, 100, got)
					assert.Empty(t, overrides, "no override must be added when connection_string sets %s", key)

					built, err := buildConnectionString(connStr, overrides, service.MockResources().Logger())
					require.NoError(t, err)

					parsed, err := url.Parse(built)
					require.NoError(t, err)
					assert.Equal(t, "100", parsed.Query().Get(key))
				}
			})
		}
	})

	t.Run("non-positive-integer connection_string PREFETCH_ROWS yields no override", func(t *testing.T) {
		for _, value := range []string{"abc", "0", "-5"} {
			t.Run(value, func(t *testing.T) {
				conf, err := oracleDBStreamConfigSpec.ParseYAML(`connection_string: "oracle://user:pass@host:1521/svc?PREFETCH_ROWS=`+value+`"
include:
  - SCHEMA.TABLE
logminer: {}
`, nil)
				require.NoError(t, err)

				overrides := map[string]string{}
				got, err := parsePrefetchRowsConfig(conf, overrides, service.MockResources().Logger())
				require.NoError(t, err)
				assert.Zero(t, got)
				assert.Empty(t, overrides)
			})
		}
	})

	// go-ora upper-cases option names, so a PREFETCH_ROWS in connection_string
	// applies whatever its case. Parsing the built URL with go-ora checks the
	// value the driver will actually use.
	t.Run("connection_string PREFETCH_ROWS is matched case-insensitively", func(t *testing.T) {
		for _, key := range []string{"PREFETCH_ROWS", "prefetch_rows", "Prefetch_Rows"} {
			t.Run(key, func(t *testing.T) {
				conf, err := oracleDBStreamConfigSpec.ParseYAML(`connection_string: "oracle://user:pass@host:1521/svc?`+key+`=100"
include:
  - SCHEMA.TABLE
logminer: {}
prefetch_rows: 5000
`, nil)
				require.NoError(t, err)

				connStr, err := conf.FieldString(ociFieldConnectionString)
				require.NoError(t, err)

				overrides := map[string]string{}
				got, err := parsePrefetchRowsConfig(conf, overrides, service.MockResources().Logger())
				require.NoError(t, err)
				assert.Equal(t, 100, got)

				built, err := buildConnectionString(connStr, overrides, service.MockResources().Logger())
				require.NoError(t, err)

				driverConf, err := configurations.ParseConfig(built)
				require.NoError(t, err)
				assert.Equal(t, 100, driverConf.PrefetchRows,
					"the driver must use the connection_string value, not prefetch_rows")
			})
		}
	})
}

func TestPrefetchRowsConfigLinting(t *testing.T) {
	const minimalOracleCDCYAML = `
oracledb_cdc:
  connection_string: oracle://user:pass@host:1521/svc
  include:
    - SCHEMA.TABLE
  logminer: {}
`
	linter := service.NewEnvironment().NewComponentConfigLinter()

	tests := []struct {
		name    string
		conf    string
		lintErr string
	}{
		{
			name:    "unset",
			conf:    minimalOracleCDCYAML,
			lintErr: "",
		},
		{
			name:    "positive value",
			conf:    minimalOracleCDCYAML + "  prefetch_rows: 1000\n",
			lintErr: "",
		},
		{
			name:    "zero",
			conf:    minimalOracleCDCYAML + "  prefetch_rows: 0\n",
			lintErr: "(7,1) prefetch_rows must be greater than 0",
		},
		{
			name:    "negative",
			conf:    minimalOracleCDCYAML + "  prefetch_rows: -1\n",
			lintErr: "(7,1) prefetch_rows must be greater than 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lints, err := linter.LintInputYAML([]byte(tt.conf))
			require.NoError(t, err)
			if tt.lintErr != "" {
				require.Len(t, lints, 1)
				assert.Equal(t, tt.lintErr, lints[0].Error())
			} else {
				assert.Empty(t, lints)
			}
		})
	}
}

func TestParseSocketTimeoutConfig(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer: {}
`
	tests := []struct {
		name          string
		yaml          string
		wantOverrides map[string]string
		errContains   string
	}{
		{
			name:          "unset uses the default",
			yaml:          minimalOracleCDCYAML,
			wantOverrides: map[string]string{"TIMEOUT": strconv.Itoa(defaultSocketTimeout)},
		},
		{
			name:          "explicit 30 becomes a TIMEOUT override",
			yaml:          minimalOracleCDCYAML + "socket_timeout: 30\n",
			wantOverrides: map[string]string{"TIMEOUT": "30"},
		},
		{
			name:          "explicit 3600 becomes a TIMEOUT override",
			yaml:          minimalOracleCDCYAML + "socket_timeout: 3600\n",
			wantOverrides: map[string]string{"TIMEOUT": "3600"},
		},
		{
			name:          "0 disables the timeout but is still set explicitly",
			yaml:          minimalOracleCDCYAML + "socket_timeout: 0\n",
			wantOverrides: map[string]string{"TIMEOUT": "0"},
		},
		{
			name:        "negative value is rejected",
			yaml:        minimalOracleCDCYAML + "socket_timeout: -5\n",
			errContains: "socket_timeout must be greater than or equal to 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(tt.yaml, nil)
			require.NoError(t, err)

			overrides := map[string]string{}
			err = parseSocketTimeoutConfig(conf, overrides, service.MockResources().Logger())
			if tt.errContains != "" {
				require.ErrorContains(t, err, tt.errContains)
				assert.Empty(t, overrides)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantOverrides, overrides)
		})
	}

	t.Run("duration strings are rejected as the value is in seconds", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML+"socket_timeout: 5m\n", nil)
		if err == nil {
			err = parseSocketTimeoutConfig(conf, map[string]string{}, service.MockResources().Logger())
		}
		require.Error(t, err)
	})

	t.Run("existing overrides are left untouched", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML+"socket_timeout: 30\n", nil)
		require.NoError(t, err)

		overrides := map[string]string{"PREFETCH_ROWS": "500"}
		require.NoError(t, parseSocketTimeoutConfig(conf, overrides, service.MockResources().Logger()))
		assert.Equal(t, map[string]string{"PREFETCH_ROWS": "500", "TIMEOUT": "30"}, overrides)
	})

	t.Run("connection_string timeout keys take precedence", func(t *testing.T) {
		for _, tt := range []struct {
			name        string
			queryParam  string
			wantNoOverr bool
		}{
			{name: "TIMEOUT", queryParam: "TIMEOUT=120", wantNoOverr: true},
			{name: "lowercase timeout is matched case-insensitively", queryParam: "timeout=120", wantNoOverr: true},
			{name: "READ TIMEOUT", queryParam: "READ%20TIMEOUT=120", wantNoOverr: true},
			{name: "SOCKET TIMEOUT", queryParam: "SOCKET%20TIMEOUT=120", wantNoOverr: true},
			{name: "unrelated CONNECT TIMEOUT does not take precedence", queryParam: "CONNECT%20TIMEOUT=5", wantNoOverr: false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				conf, err := oracleDBStreamConfigSpec.ParseYAML(`connection_string: "oracle://user:pass@host:1521/svc?`+tt.queryParam+`"
include:
  - SCHEMA.TABLE
logminer: {}
`, nil)
				require.NoError(t, err)

				overrides := map[string]string{}
				require.NoError(t, parseSocketTimeoutConfig(conf, overrides, service.MockResources().Logger()))
				if tt.wantNoOverr {
					assert.Empty(t, overrides, "no TIMEOUT override must be added when connection_string already sets a socket timeout")
				} else {
					assert.Equal(t, map[string]string{"TIMEOUT": strconv.Itoa(defaultSocketTimeout)}, overrides,
						"CONNECT TIMEOUT is not a socket timeout, so the default TIMEOUT override must still be added")
				}
			})
		}
	})

	t.Run("default override produces a TIMEOUT query param with the default in the final connection string", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML, nil)
		require.NoError(t, err)

		connStr, err := conf.FieldString(ociFieldConnectionString)
		require.NoError(t, err)

		overrides := map[string]string{}
		require.NoError(t, parseSocketTimeoutConfig(conf, overrides, service.MockResources().Logger()))

		built, err := buildConnectionString(connStr, overrides, service.MockResources().Logger())
		require.NoError(t, err)
		assert.Contains(t, built, "TIMEOUT="+strconv.Itoa(defaultSocketTimeout))
	})
}

func TestSocketTimeoutConfigLinting(t *testing.T) {
	const minimalOracleCDCYAML = `
oracledb_cdc:
  connection_string: oracle://user:pass@host:1521/svc
  include:
    - SCHEMA.TABLE
  logminer: {}
`
	linter := service.NewEnvironment().NewComponentConfigLinter()

	tests := []struct {
		name    string
		conf    string
		lintErr string
	}{
		{
			name:    "unset",
			conf:    minimalOracleCDCYAML,
			lintErr: "",
		},
		{
			name:    "zero",
			conf:    minimalOracleCDCYAML + "  socket_timeout: 0\n",
			lintErr: "",
		},
		{
			name:    "positive value",
			conf:    minimalOracleCDCYAML + "  socket_timeout: 600\n",
			lintErr: "",
		},
		{
			name:    "negative",
			conf:    minimalOracleCDCYAML + "  socket_timeout: -5\n",
			lintErr: "(7,1) socket_timeout must be greater than or equal to 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lints, err := linter.LintInputYAML([]byte(tt.conf))
			require.NoError(t, err)
			if tt.lintErr != "" {
				require.Len(t, lints, 1)
				assert.Equal(t, tt.lintErr, lints[0].Error())
			} else {
				assert.Empty(t, lints)
			}
		})
	}
}

func TestParseLogMinerConfigWindowStrategyCrossFields(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer:
`
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "redo_volume with scn_window fields left unset does not false-positive",
			yaml: minimalOracleCDCYAML + `  window_strategy: redo_volume
  redo_volume_min: 2
  redo_volume_growth_max: 4
`,
		},
		{
			name: "scn_window with redo_volume fields left unset does not false-positive",
			yaml: minimalOracleCDCYAML + `  window_strategy: scn_window
  scn_window_size: 20000
  max_scn_window_size: 100000
`,
		},
		{
			name:    "redo_volume with scn_window_size overridden is rejected",
			yaml:    minimalOracleCDCYAML + "  window_strategy: redo_volume\n  scn_window_size: 5000\n",
			wantErr: "scn_window_size has no effect when logminer.window_strategy is \"redo_volume\"",
		},
		{
			name:    "redo_volume with max_scn_window_size overridden is rejected",
			yaml:    minimalOracleCDCYAML + "  window_strategy: redo_volume\n  max_scn_window_size: 200000\n",
			wantErr: "max_scn_window_size has no effect when logminer.window_strategy is \"redo_volume\"",
		},
		{
			name:    "window_strategy left unset (defaults to scn_window) with redo_volume_min overridden is rejected",
			yaml:    minimalOracleCDCYAML + "  redo_volume_min: 99\n",
			wantErr: "redo_volume_min has no effect when logminer.window_strategy is \"scn_window\"",
		},
		{
			name:    "scn_window with redo_volume_growth_max overridden is rejected",
			yaml:    minimalOracleCDCYAML + "  window_strategy: scn_window\n  redo_volume_growth_max: 8\n",
			wantErr: "redo_volume_growth_max has no effect when logminer.window_strategy is \"scn_window\"",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(tt.yaml, nil)
			require.NoError(t, err)

			_, err = parseLogMinerConfig(conf)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestParseLogMinerConfigMinSCNWindowSize(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer:
`
	tests := []struct {
		name    string
		yaml    string
		want    int
		wantErr string
	}{
		{
			name: "honored under scn_window (the default strategy)",
			yaml: minimalOracleCDCYAML + "  min_scn_window_size: 500\n",
			want: 500,
		},
		{
			name: "honored under redo_volume too, not just scn_window",
			yaml: minimalOracleCDCYAML + "  window_strategy: redo_volume\n  min_scn_window_size: 500\n",
			want: 500,
		},
		{
			name:    "negative value rejected regardless of strategy",
			yaml:    minimalOracleCDCYAML + "  window_strategy: redo_volume\n  min_scn_window_size: -1\n",
			wantErr: "min_scn_window_size must be 0 or greater",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(tt.yaml, nil)
			require.NoError(t, err)

			cfg, err := parseLogMinerConfig(conf)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.MinSCNWindowSize)
		})
	}
}

func TestParseLogMinerConfigRedoVolumeGrowthMax(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer:
  window_strategy: redo_volume
`
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "min 1, growth_max 1 is rejected: it can never grow past a single reselected file",
			yaml:    minimalOracleCDCYAML + "  redo_volume_min: 1\n  redo_volume_growth_max: 1\n",
			wantErr: "must be at least 2",
		},
		{
			name: "min 1, growth_max 2 is accepted",
			yaml: minimalOracleCDCYAML + "  redo_volume_min: 1\n  redo_volume_growth_max: 2\n",
		},
		{
			name: "min 2, growth_max 4 (the defaults) is accepted",
			yaml: minimalOracleCDCYAML + "  redo_volume_min: 2\n  redo_volume_growth_max: 4\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(tt.yaml, nil)
			require.NoError(t, err)

			_, err = parseLogMinerConfig(conf)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestParseLogMinerConfigMaxTransactionAge(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer:
`
	tests := []struct {
		name    string
		yaml    string
		want    time.Duration
		wantErr string
	}{
		{
			name: "unset is disabled",
			yaml: minimalOracleCDCYAML + "  scn_window_size: 20000\n",
			want: 0,
		},
		{
			name: "minutes",
			yaml: minimalOracleCDCYAML + "  max_transaction_age: 30m\n",
			want: 30 * time.Minute,
		},
		{
			name:    "negative is rejected",
			yaml:    minimalOracleCDCYAML + "  max_transaction_age: -1s\n",
			wantErr: "max_transaction_age must be greater than or equal to 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(tt.yaml, nil)
			require.NoError(t, err)

			cfg, err := parseLogMinerConfig(conf)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.MaxTransactionAge)
		})
	}

	assert.Zero(t, logminer.NewDefaultConfig().MaxTransactionAge, "the default is disabled")
}

func TestMaxTransactionAgeConfigLinting(t *testing.T) {
	const minimalOracleCDCYAML = `
oracledb_cdc:
  connection_string: oracle://user:pass@host:1521/svc
  include:
    - SCHEMA.TABLE
  logminer:
`
	linter := service.NewEnvironment().NewComponentConfigLinter()

	tests := []struct {
		name    string
		conf    string
		lintErr string
	}{
		{name: "unset", conf: minimalOracleCDCYAML + "    scn_window_size: 20000\n"},
		{name: "positive", conf: minimalOracleCDCYAML + "    max_transaction_age: 30m\n"},
		{
			name:    "negative",
			conf:    minimalOracleCDCYAML + "    max_transaction_age: -1s\n",
			lintErr: "(7,1) max_transaction_age must be 0 or greater",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lints, err := linter.LintInputYAML([]byte(tt.conf))
			require.NoError(t, err)
			if tt.lintErr != "" {
				require.Len(t, lints, 1)
				assert.Equal(t, tt.lintErr, lints[0].Error())
			} else {
				assert.Empty(t, lints)
			}
		})
	}
}

func TestParseSnapshotConnBackoffConfig(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer: {}
`
	t.Run("unset uses the replication defaults", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML, nil)
		require.NoError(t, err)

		got, err := conf.FieldBackOff(ociFieldSnapshotConnBackoff)
		require.NoError(t, err)
		want := replication.DefaultSnapshotConnBackoff()
		assert.Equal(t, want.InitialInterval, got.InitialInterval)
		assert.Equal(t, want.MaxInterval, got.MaxInterval)
		assert.Equal(t, want.MaxElapsedTime, got.MaxElapsedTime)
	})

	t.Run("set values override the defaults", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(minimalOracleCDCYAML+`snapshot_connection_backoff:
  initial_interval: 250ms
  max_interval: 2s
  max_elapsed_time: 30s
`, nil)
		require.NoError(t, err)

		got, err := conf.FieldBackOff(ociFieldSnapshotConnBackoff)
		require.NoError(t, err)
		assert.Equal(t, 250*time.Millisecond, got.InitialInterval)
		assert.Equal(t, 2*time.Second, got.MaxInterval)
		assert.Equal(t, 30*time.Second, got.MaxElapsedTime)
	})
}

func TestParseUnboundedNumberMode(t *testing.T) {
	const minimalOracleCDCYAML = `connection_string: oracle://user:pass@host:1521/svc
include:
  - SCHEMA.TABLE
logminer: {}
`
	tests := []struct {
		name        string
		yaml        string
		want        replication.UnboundedNumberMode
		errContains string
	}{
		{name: "omitted defaults to precise", yaml: minimalOracleCDCYAML, want: replication.UnboundedNumberPrecise},
		{name: "explicit precise", yaml: minimalOracleCDCYAML + "unbounded_number_handling: precise\n", want: replication.UnboundedNumberPrecise},
		{name: "float64", yaml: minimalOracleCDCYAML + "unbounded_number_handling: float64\n", want: replication.UnboundedNumberFloat64},
		{name: "invalid value", yaml: minimalOracleCDCYAML + "unbounded_number_handling: double\n", errContains: "invalid unbounded_number_handling"},
		{name: "wrong case", yaml: minimalOracleCDCYAML + "unbounded_number_handling: Float64\n", errContains: "invalid unbounded_number_handling"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conf, err := oracleDBStreamConfigSpec.ParseYAML(test.yaml, nil)
			require.NoError(t, err)
			got, err := parseUnboundedNumberMode(conf)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestUnboundedNumberModeConfigLinting(t *testing.T) {
	linter := service.NewEnvironment().NewComponentConfigLinter()

	tests := []struct {
		name    string
		value   string
		lintErr string
	}{
		{name: "precise", value: "precise"},
		{name: "float64", value: "float64"},
		{name: "invalid", value: "double", lintErr: "value double is not a valid option for this field"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lints, err := linter.LintInputYAML([]byte(`
oracledb_cdc:
  connection_string: oracle://user:pass@host:1521/svc
  include:
    - SCHEMA.TABLE
  unbounded_number_handling: ` + test.value + `
`))
			require.NoError(t, err)
			if test.lintErr == "" {
				assert.Empty(t, lints)
				return
			}
			require.NotEmpty(t, lints)
			assert.Contains(t, lints[0].Error(), test.lintErr)
		})
	}
}

func TestParseXStreamConfig(t *testing.T) {
	const base = `connection_string: oracle://user:pass@host:1522/svc?prefetch_rows=10
include:
  - SCHEMA.TABLE
`
	t.Run("not set", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(base, nil)
		require.NoError(t, err)
		cfg, err := parseXStreamConfig(conf, "oracle://user:pass@host:1522/svc")
		require.NoError(t, err)
		assert.Nil(t, cfg)
	})

	t.Run("defaults", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(base+"xstream:\n  outbound_server_name: rpcn_xout\n", nil)
		require.NoError(t, err)
		cfg, err := parseXStreamConfig(conf, "oracle://user:pass@host:1522/svc?prefetch_rows=10")
		require.NoError(t, err)
		require.NotNil(t, cfg)
		assert.Equal(t, "RPCN_XOUT", cfg.ServerName())
		assert.False(t, cfg.CreateOutboundServer)
		assert.True(t, cfg.LOBEnabled)
		assert.Empty(t, cfg.ClientLibraryPath)
		assert.Equal(t, xstream.Target{Username: "user", Password: "pass", ConnectString: "//host:1522/svc"}, cfg.Target)
	})

	t.Run("all fields", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(base+`xstream:
  outbound_server_name: XOUT
  create_outbound_server: true
  client_library_path: /opt/oracle/libclntsh.so
  lob_enabled: false
`, nil)
		require.NoError(t, err)
		cfg, err := parseXStreamConfig(conf, "oracle://user:pass@host:1522/svc")
		require.NoError(t, err)
		assert.True(t, cfg.CreateOutboundServer)
		assert.False(t, cfg.LOBEnabled)
		assert.Equal(t, "/opt/oracle/libclntsh.so", cfg.ClientLibraryPath)
	})

	t.Run("invalid server name", func(t *testing.T) {
		conf, err := oracleDBStreamConfigSpec.ParseYAML(base+"xstream:\n  outbound_server_name: \"bad name\"\n", nil)
		require.NoError(t, err)
		_, err = parseXStreamConfig(conf, "oracle://user:pass@host:1522/svc")
		require.ErrorContains(t, err, "xstream.outbound_server_name")
	})
}

func TestXStreamAndLogMinerAreMutuallyExclusive(t *testing.T) {
	build := func(t *testing.T, yaml string) error {
		t.Helper()
		conf, err := oracleDBStreamConfigSpec.ParseYAML(yaml, nil)
		require.NoError(t, err)
		res := service.MockResources()
		license.InjectTestService(res)
		in, err := newOracleDBCDCInput(conf, res)
		if in != nil {
			require.NoError(t, in.Close(t.Context()))
		}
		return err
	}

	t.Run("xstream alone builds", func(t *testing.T) {
		require.NoError(t, build(t, `connection_string: oracle://user:pass@host:1521/svc
include: [ SCHEMA.TABLE ]
xstream:
  outbound_server_name: XOUT
`))
	})
	t.Run("xstream with an untouched logminer block builds", func(t *testing.T) {
		require.NoError(t, build(t, `connection_string: oracle://user:pass@host:1521/svc
include: [ SCHEMA.TABLE ]
logminer: {}
xstream:
  outbound_server_name: XOUT
`))
	})
	t.Run("both fails to build", func(t *testing.T) {
		err := build(t, `connection_string: oracle://user:pass@host:1521/svc
include: [ SCHEMA.TABLE ]
xstream:
  outbound_server_name: XOUT
logminer:
  scn_window_size: 100
`)
		require.ErrorContains(t, err, "logminer and xstream cannot both be set")
	})
	t.Run("wallet is rejected with xstream", func(t *testing.T) {
		err := build(t, `connection_string: oracle://user:pass@host:1521/svc
include: [ SCHEMA.TABLE ]
wallet_path: /opt/oracle/wallet
xstream:
  outbound_server_name: XOUT
`)
		require.ErrorContains(t, err, "wallet_path is not supported with xstream")
	})
}
