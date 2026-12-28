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

package mongodb

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestIsConnPoolError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "handshake auth failure",
			err:  errors.New(`connection(cluster0-shard-00-01.mongodb.net:27017[-12]) error occurred during connection handshake: auth error: sasl conversation error: unable to authenticate using mechanism "MONGODB-AWS": (AuthenticationFailed) Authentication failed.`),
			want: true,
		},
		{
			name: "pool cleared",
			err:  errors.New("connection pool for cluster0-shard-00-01.mongodb.net:27017 was cleared because another operation failed with: connection() error occurred during connection handshake: auth error"),
			want: true,
		},
		{
			name: "server selection",
			err:  errors.New("server selection error: context deadline exceeded, current topology: { ... }"),
			want: true,
		},
		{
			name: "network error label",
			err:  mongo.CommandError{Labels: []string{"NetworkError"}, Message: "socket was unexpectedly closed"},
			want: true,
		},
		{
			name: "nil",
			err:  nil,
			want: false,
		},
		{
			name: "duplicate key",
			err:  mongo.CommandError{Code: 11000, Message: "E11000 duplicate key error collection: foo.bar"},
			want: false,
		},
		{
			name: "validation failure",
			err:  errors.New("document validation failure"),
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isConnPoolError(test.err))
		})
	}
}

func parseInputConf(t *testing.T, conf string) *service.ParsedConfig {
	t.Helper()
	parsed, err := mongoConfigSpec().ParseYAML(conf, service.NewEnvironment())
	require.NoError(t, err)
	return parsed
}

const inputConfBoilerplate = `
url: "mongodb://localhost:27017"
database: "foo"
collection: "bar"
query: |
  root.from = {"$lte": timestamp_unix()}
  root.to = {"$gte": timestamp_unix()}
`

func TestAWSAuthRejectsStaticCredentials(t *testing.T) {
	parsed := parseInputConf(t, inputConfBoilerplate+`
username: foouser
password: foopass
aws:
  enabled: true
`)
	_, err := newMongoInput(parsed, service.MockResources().Logger())
	require.ErrorContains(t, err, "username and password cannot be set when aws.enabled is true")
}

func TestAWSAuthNotImportedError(t *testing.T) {
	parsed := parseInputConf(t, inputConfBoilerplate+`
aws:
  enabled: true
`)
	_, err := newMongoInput(parsed, service.MockResources().Logger())
	require.ErrorContains(t, err, "does not import components/aws")
}

func TestAWSAuthRejectsURLCredentials(t *testing.T) {
	parsed := parseInputConf(t, `
url: "mongodb://foouser:foopass@localhost:27017"
database: "foo"
collection: "bar"
query: |
  root.from = {"$lte": timestamp_unix()}
  root.to = {"$gte": timestamp_unix()}
aws:
  enabled: true
`)
	_, err := newMongoInput(parsed, service.MockResources().Logger())
	require.ErrorContains(t, err, "credentials embedded in the url cannot be combined with aws.enabled")
}

func TestAWSAuthAllowsAuthMechanismInURL(t *testing.T) {
	// A url which only names the mechanism - the shape Atlas suggests for IAM
	// users - carries no credentials and must be accepted. Stand in for the aws
	// bundle so construction can complete without importing it here.
	prevOptFn := AWSOptFn
	t.Cleanup(func() { AWSOptFn = prevOptFn })
	AWSOptFn = func(*service.ParsedConfig, *service.Logger) (CredentialBuilder, error) {
		return func(context.Context) (*options.Credential, error) {
			return &options.Credential{AuthMechanism: "MONGODB-AWS"}, nil
		}, nil
	}

	parsed := parseInputConf(t, `
url: "mongodb://localhost:27017/?authSource=%24external&authMechanism=MONGODB-AWS"
database: "foo"
collection: "bar"
query: |
  root.from = {"$lte": timestamp_unix()}
  root.to = {"$gte": timestamp_unix()}
aws:
  enabled: true
`)
	input, err := newMongoInput(parsed, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, input.Close(t.Context()))
}

func TestURIHasUserInfo(t *testing.T) {
	tests := []struct {
		name string
		uri  string
		want bool
	}{
		{
			name: "plain with credentials",
			uri:  "mongodb://foouser:foopass@localhost:27017",
			want: true,
		},
		{
			name: "plain without credentials",
			uri:  "mongodb://localhost:27017",
			want: false,
		},
		{
			name: "srv with credentials",
			uri:  "mongodb+srv://foouser:foopass@cluster0.example.invalid/",
			want: true,
		},
		{
			name: "srv naming the mechanism only",
			uri:  "mongodb+srv://cluster0.example.invalid/?authSource=%24external&authMechanism=MONGODB-AWS",
			want: false,
		},
		{
			name: "multi host with credentials",
			uri:  "mongodb://u:p@h1:27017,h2:27018/db",
			want: true,
		},
		{
			name: "multi host without credentials",
			uri:  "mongodb://h1:27017,h2:27018/db",
			want: false,
		},
		{
			name: "escaped at sign in password",
			uri:  "mongodb://foouser:foo%40pass@localhost:27017",
			want: true,
		},
		{
			name: "at sign only in the query string",
			uri:  "mongodb://localhost:27017/db?appName=a@b",
			want: false,
		},
		{
			name: "not a uri",
			uri:  "not-a-mongo-uri",
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, uriHasUserInfo(test.uri))
		})
	}
}

func TestAWSAuthRejectsSRVURLCredentials(t *testing.T) {
	stubAWSOptFn(t)
	// The host is deliberately unresolvable (`.invalid` is a reserved TLD), so
	// this only passes if the rejection is textual rather than driver-parsed.
	parsed := parseInputConf(t, `
url: "mongodb+srv://foouser:foopass@cluster0.example.invalid/"
database: "foo"
collection: "bar"
query: |
  root.from = {"$lte": timestamp_unix()}
  root.to = {"$gte": timestamp_unix()}
aws:
  enabled: true
`)
	_, err := newMongoInput(parsed, service.MockResources().Logger())
	require.ErrorContains(t, err, "credentials embedded in the url cannot be combined with aws.enabled")
}

func TestAWSAuthSRVURLConstructsWithoutDNS(t *testing.T) {
	stubAWSOptFn(t)
	// `cluster0.example.invalid` cannot resolve, so construction can only
	// succeed if no SRV/TXT lookup is attempted: the driver's URI parser
	// resolves those eagerly, so the probe must be skipped for +srv URLs and
	// parse/DNS errors deferred to Connect, which is retried.
	parsed := parseInputConf(t, `
url: "mongodb+srv://cluster0.example.invalid/?authSource=%24external&authMechanism=MONGODB-AWS"
database: "foo"
collection: "bar"
query: |
  root.from = {"$lte": timestamp_unix()}
  root.to = {"$gte": timestamp_unix()}
aws:
  enabled: true
`)
	input, err := newMongoInput(parsed, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, input.Close(t.Context()))
}

func TestInvalidURLRejected(t *testing.T) {
	parsed := parseInputConf(t, `
url: "not-a-mongo-uri"
database: "foo"
collection: "bar"
query: |
  root.from = {"$lte": timestamp_unix()}
  root.to = {"$gte": timestamp_unix()}
`)
	_, err := newMongoInput(parsed, service.MockResources().Logger())
	require.ErrorContains(t, err, "invalid url")
}

func TestAWSAuthDisabledKeepsStaticCredentials(t *testing.T) {
	parsed := parseInputConf(t, inputConfBoilerplate+`
username: foouser
password: foopass
aws:
  enabled: false
`)
	input, err := newMongoInput(parsed, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, input.Close(t.Context()))
}

// stubAWSOptFn swaps in a no-op AWSOptFn for the duration of the test, since
// the mongodb package does not import the aws subpackage and would otherwise
// hit the "does not import components/aws" stub error before the checks under
// test get a chance to run.
func stubAWSOptFn(t *testing.T) {
	t.Helper()
	prev := AWSOptFn
	t.Cleanup(func() { AWSOptFn = prev })
	AWSOptFn = func(*service.ParsedConfig, *service.Logger) (CredentialBuilder, error) {
		return func(context.Context) (*options.Credential, error) {
			return &options.Credential{AuthMechanism: "MONGODB-AWS"}, nil
		}, nil
	}
}

const processorConfBoilerplate = `
url: "mongodb://localhost:27017"
database: "foo"
collection: "bar"
operation: find-one
filter_map: |
  root.a = this.a
`

func TestAWSAuthProcessorRejectsRoleAssumption(t *testing.T) {
	stubAWSOptFn(t)
	conf, err := ProcessorSpec().ParseYAML(processorConfBoilerplate+`
aws:
  enabled: true
  role: arn:aws:iam::123456789012:role/foo
`, service.NewEnvironment())
	require.NoError(t, err)

	_, err = ProcessorFromParsed(conf, service.MockResources())
	require.ErrorContains(t, err, "cannot be used with the mongodb processor")
}

func TestAWSAuthCacheRejectsRoleAssumption(t *testing.T) {
	stubAWSOptFn(t)
	conf, err := mongodbCacheConfig().ParseYAML(`
url: "mongodb://localhost:27017"
database: "foo"
collection: "bar"
key_field: "k"
value_field: "v"
aws:
  enabled: true
  role: arn:aws:iam::123456789012:role/foo
`, service.NewEnvironment())
	require.NoError(t, err)

	_, err = newMongodbCacheFromConfig(conf, service.MockResources().Logger())
	require.ErrorContains(t, err, "cannot be used with the mongodb cache")
}

func TestAWSAuthCacheAcceptsAmbientCredentials(t *testing.T) {
	stubAWSOptFn(t)
	conf, err := mongodbCacheConfig().ParseYAML(`
url: "mongodb://localhost:27017"
database: "foo"
collection: "bar"
key_field: "k"
value_field: "v"
aws:
  enabled: true
`, service.NewEnvironment())
	require.NoError(t, err)

	cache, err := newMongodbCacheFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, cache.Close(t.Context()))
}

func TestAWSAuthProcessorRejectsSessionToken(t *testing.T) {
	stubAWSOptFn(t)
	conf, err := ProcessorSpec().ParseYAML(processorConfBoilerplate+`
aws:
  enabled: true
  id: AKIAIOSFODNN7EXAMPLE
  secret: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
  token: FwoGZXIvYXdzEXAMPLESESSIONTOKEN
`, service.NewEnvironment())
	require.NoError(t, err)

	_, err = ProcessorFromParsed(conf, service.MockResources())
	require.ErrorContains(t, err, "cannot be used with the mongodb processor")
}

func TestAWSAuthCacheRejectsSessionToken(t *testing.T) {
	stubAWSOptFn(t)
	conf, err := mongodbCacheConfig().ParseYAML(`
url: "mongodb://localhost:27017"
database: "foo"
collection: "bar"
key_field: "k"
value_field: "v"
aws:
  enabled: true
  id: AKIAIOSFODNN7EXAMPLE
  secret: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
  token: FwoGZXIvYXdzEXAMPLESESSIONTOKEN
`, service.NewEnvironment())
	require.NoError(t, err)

	_, err = newMongodbCacheFromConfig(conf, service.MockResources().Logger())
	require.ErrorContains(t, err, "cannot be used with the mongodb cache")
}

func TestAWSAuthCacheAcceptsLongLivedKeys(t *testing.T) {
	stubAWSOptFn(t)
	// Access keys without a session token do not expire, so the cache's lack of
	// a refresh path is not a problem and construction must be allowed.
	conf, err := mongodbCacheConfig().ParseYAML(`
url: "mongodb://localhost:27017"
database: "foo"
collection: "bar"
key_field: "k"
value_field: "v"
aws:
  enabled: true
  id: AKIAIOSFODNN7EXAMPLE
  secret: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
`, service.NewEnvironment())
	require.NoError(t, err)

	cache, err := newMongodbCacheFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, cache.Close(t.Context()))
}

func TestAWSAuthInputAcceptsRoleAssumption(t *testing.T) {
	stubAWSOptFn(t)
	parsed := parseInputConf(t, inputConfBoilerplate+`
aws:
  enabled: true
  role: arn:aws:iam::123456789012:role/foo
`)
	input, err := newMongoInput(parsed, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, input.Close(t.Context()))
}

func TestExtJSONFromMapDontPreserveBinary(t *testing.T) {
	rawBytes := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	base64String := base64.StdEncoding.EncodeToString(rawBytes)

	msg := service.NewMessage(nil)
	msg.SetStructured(map[string]any{"binary_field": rawBytes})

	executor, err := bloblang.Parse(`
		root.int_val = 5
		root.float_val = 2.0
		root.ts_val = "2026-01-01T00:00:00Z".ts_parse("2006-01-02T15:04:05Z")
		root.uuid_val = {"$uuid": "550e8400-e29b-41d4-a716-446655440000"}
		root.bin_val = this.binary_field
	`)
	require.NoError(t, err)

	batch := service.MessageBatch{msg}
	mappingExec := batch.BloblangExecutor(executor)

	result, err := extJSONFromMap(0, mappingExec, false)
	require.NoError(t, err)
	require.NotNil(t, result)

	doc, ok := result.(bson.D)
	require.True(t, ok)

	expected := bson.D{
		{Key: "bin_val", Value: base64String},
		{Key: "float_val", Value: int32(2)},
		{Key: "int_val", Value: int32(5)},
		{Key: "ts_val", Value: "2026-01-01T00:00:00Z"},
		{Key: "uuid_val", Value: bson.Binary{
			Subtype: 0x04,
			Data:    []byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00},
		}},
	}

	assert.Equal(t, expected, doc)
}

func TestExtJSONFromMapPreserveBinary(t *testing.T) {
	rawBytes := []byte{0xDE, 0xAD, 0xBE, 0xEF}

	msg := service.NewMessage(nil)
	msg.SetStructured(map[string]any{"binary_field": rawBytes})

	executor, err := bloblang.Parse(`
		root.int_val = 5
		root.float_val = 2.0
		root.ts_val = "2026-01-01T00:00:00Z".ts_parse("2006-01-02T15:04:05Z")
		root.uuid_val = {"$uuid": "550e8400-e29b-41d4-a716-446655440000"}
		root.bin_val = this.binary_field
	`)
	require.NoError(t, err)

	batch := service.MessageBatch{msg}
	mappingExec := batch.BloblangExecutor(executor)

	result, err := extJSONFromMap(0, mappingExec, true)
	require.NoError(t, err)
	require.NotNil(t, result)

	doc, ok := result.(bson.D)
	require.True(t, ok)

	expected := bson.D{
		{Key: "bin_val", Value: bson.Binary{Subtype: 0x00, Data: rawBytes}},
		{Key: "float_val", Value: int32(2)},
		{Key: "int_val", Value: int32(5)},
		{Key: "ts_val", Value: "2026-01-01T00:00:00Z"},
		{Key: "uuid_val", Value: bson.Binary{
			Subtype: 0x04,
			Data:    []byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00},
		}},
	}

	assert.Equal(t, expected, doc)
}

func TestExtJSONFromMapPreservesKeyOrderInSerializedJSONMessage(t *testing.T) {
	t.Run("raw JSON preserves key order", func(t *testing.T) {
		msg := service.NewMessage([]byte(`{"z_key":1,"a_key":2}`))

		exec, err := bloblang.Parse("root = content()")
		require.NoError(t, err)

		require.False(t, msg.HasStructured())

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "z_key", Value: int32(1)},
			{Key: "a_key", Value: int32(2)},
		}

		assert.Equal(t, expected, doc)
	})

	t.Run("raw JSON with cached AsStructured still preserves key order", func(t *testing.T) {
		msg := service.NewMessage([]byte(`{"z_key":1,"a_key":2}`))

		exec, err := bloblang.Parse("root = content()")
		require.NoError(t, err)

		_, err = msg.AsStructured()
		require.NoError(t, err)
		require.True(t, msg.HasStructured())

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "z_key", Value: int32(1)},
			{Key: "a_key", Value: int32(2)},
		}

		assert.Equal(t, expected, doc)
	})

	t.Run("bloblang parsing does not preserve key order", func(t *testing.T) {
		msg := service.NewMessage([]byte(`{"z_key":1,"a_key":2}`))

		exec, err := bloblang.Parse("root = this")
		require.NoError(t, err)

		require.False(t, msg.HasStructured())

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "a_key", Value: int32(2)},
			{Key: "z_key", Value: int32(1)},
		}

		assert.Equal(t, expected, doc)
	})
}

func TestExtJSONFromMapPreserveBinaryScenarios(t *testing.T) {
	rawBytes := []byte{0xDE, 0xAD, 0xBE, 0xEF}

	t.Run("bloblang building object manually with bytes and extJSON", func(t *testing.T) {
		msg := service.NewMessage(nil)
		msg.SetStructured(map[string]any{"payload": rawBytes})

		exec, err := bloblang.Parse(`
			root.data = this.payload
			root.created_at = {"$date": {"$numberLong": "1793011200000"}}
		`)
		require.NoError(t, err)

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "created_at", Value: bson.DateTime(1793011200000)},
			{Key: "data", Value: bson.Binary{Subtype: 0x00, Data: rawBytes}},
		}

		assert.Equal(t, expected, doc)
	})

	t.Run("structured object with nested bytes", func(t *testing.T) {
		orig := map[string]any{
			"nested": map[string]any{"binary_field": rawBytes},
			"arr":    []any{rawBytes},
		}
		msg := service.NewMessage(nil)
		msg.SetStructured(orig)

		exec, err := bloblang.Parse("root = this")
		require.NoError(t, err)

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "arr", Value: bson.A{bson.Binary{Subtype: 0x00, Data: rawBytes}}},
			{Key: "nested", Value: bson.D{
				{Key: "binary_field", Value: bson.Binary{Subtype: 0x00, Data: rawBytes}},
			}},
		}

		assert.Equal(t, expected, doc)
	})
}

func TestExtJSONFromMapPreserveBinaryEdgeCases(t *testing.T) {
	rawBytes := []byte{0xDE, 0xAD, 0xBE, 0xEF}

	t.Run("nil vs empty byte slice", func(t *testing.T) {
		var nilBytes []byte
		emptyBytes := []byte{}

		msg := service.NewMessage(nil)
		msg.SetStructured(map[string]any{
			"nil_bin":   nilBytes,
			"empty_bin": emptyBytes,
		})

		exec, err := bloblang.Parse("root = this")
		require.NoError(t, err)

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "empty_bin", Value: bson.Binary{Subtype: 0x00, Data: []byte{}}},
			{Key: "nil_bin", Value: nil},
		}

		assert.Equal(t, expected, doc)
	})

	t.Run("does not mutate original structured payload", func(t *testing.T) {
		nestedMap := map[string]any{"bin": rawBytes}
		nestedSlice := []any{rawBytes}
		orig := map[string]any{
			"nested": nestedMap,
			"arr":    nestedSlice,
		}

		msg := service.NewMessage(nil)
		msg.SetStructured(orig)

		exec, err := bloblang.Parse("root = this")
		require.NoError(t, err)

		_, err = extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		assert.Equal(t, rawBytes, nestedMap["bin"])
		assert.Equal(t, rawBytes, nestedSlice[0])
	})

	t.Run("deeply nested slices and maps", func(t *testing.T) {
		msg := service.NewMessage(nil)
		msg.SetStructured(map[string]any{
			"items": []any{
				map[string]any{
					"chunks": []any{[]any{rawBytes}},
				},
			},
		})

		exec, err := bloblang.Parse("root = this")
		require.NoError(t, err)

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "items", Value: bson.A{
				bson.D{
					{Key: "chunks", Value: bson.A{
						bson.A{bson.Binary{Subtype: 0x00, Data: rawBytes}},
					}},
				},
			}},
		}

		assert.Equal(t, expected, doc)
	})

	t.Run("preserves int64 overflow and fractional float64", func(t *testing.T) {
		msg := service.NewMessage(nil)
		msg.SetStructured(map[string]any{
			"bin":      rawBytes,
			"big_int":  int64(5_000_000_000),
			"frac_flt": 2.5,
		})

		exec, err := bloblang.Parse("root = this")
		require.NoError(t, err)

		res, err := extJSONFromMap(0, service.MessageBatch{msg}.BloblangExecutor(exec), true)
		require.NoError(t, err)

		doc, ok := res.(bson.D)
		require.True(t, ok)

		expected := bson.D{
			{Key: "big_int", Value: int64(5_000_000_000)},
			{Key: "bin", Value: bson.Binary{Subtype: 0x00, Data: rawBytes}},
			{Key: "frac_flt", Value: float64(2.5)},
		}

		assert.Equal(t, expected, doc)
	})
}
