// Copyright 2025 Redpanda Data, Inc.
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

package confluent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

func TestAvroPreservedReferences(t *testing.T) {
	tCtx, done := context.WithTimeout(t.Context(), time.Second*10)
	defer done()

	rootSchema := `[
  "benthos.namespace.com.foo",
  "benthos.namespace.com.bar",
  "benthos.namespace.com.baz"
]`

	fooSchema := `{
	"namespace": "benthos.namespace.com",
	"type": "record",
	"name": "foo",
	"fields": [
		{ "name": "Woof", "type": "string"}
	]
}`

	barSchema := `{
	"namespace": "benthos.namespace.com",
	"type": "record",
	"name": "bar",
	"fields": [
		{ "name": "Moo", "type": "string"}
	]
}`

	bazSchema := `{
	"namespace": "benthos.namespace.com",
	"type": "record",
	"name": "baz",
	"fields": [
		{ "name": "Miao", "type": "benthos.namespace.com.foo" }
	]
}`

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		switch path {
		case "/subjects/root/versions/latest", "/schemas/ids/1":
			return mustJBytes(t, map[string]any{
				"id":         1,
				"version":    10,
				"schema":     rootSchema,
				"schemaType": "AVRO",
				"references": []any{
					map[string]any{"name": "benthos.namespace.com.foo", "subject": "foo", "version": 10},
					map[string]any{"name": "benthos.namespace.com.bar", "subject": "bar", "version": 20},
					map[string]any{"name": "benthos.namespace.com.baz", "subject": "baz", "version": 30},
				},
			}), nil
		case "/subjects/foo/versions/latest", "/subjects/foo/versions/10", "/schemas/ids/2":
			return mustJBytes(t, map[string]any{
				"id": 2, "version": 10, "schemaType": "AVRO",
				"schema": fooSchema,
			}), nil
		case "/subjects/bar/versions/latest", "/subjects/bar/versions/20", "/schemas/ids/3":
			return mustJBytes(t, map[string]any{
				"id": 3, "version": 20, "schemaType": "AVRO",
				"schema": barSchema,
			}), nil
		case "/subjects/baz/versions/latest", "/subjects/baz/versions/30", "/schemas/ids/4":
			return mustJBytes(t, map[string]any{
				"id":         4,
				"version":    30,
				"schema":     bazSchema,
				"schemaType": "AVRO",
				"references": []any{
					map[string]any{"name": "benthos.namespace.com.foo", "subject": "foo", "version": 10},
				},
			}), nil
		}
		return nil, nil
	})

	tests := []struct {
		name        string
		subject     string
		input       string
		output      string
		errContains []string
	}{
		{
			name:    "a foo",
			input:   `{"Woof":"hhnnnnnnroooo"}`,
			output:  `{"Woof":"hhnnnnnnroooo"}`,
			subject: "root",
		},
		{
			name:    "a bar",
			input:   `{"Moo":"mmuuuuuueew"}`,
			output:  `{"Moo":"mmuuuuuueew"}`,
			subject: "root",
		},
		{
			name:    "a baz",
			input:   `{"Miao":{"Woof":"tssssssuuuuuuu"}}`,
			output:  `{"Miao":{"Woof":"tssssssuuuuuuu"}}`,
			subject: "root",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			subj := servicetest.NewInterpolatedString(t, test.subject)

			encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, true, time.Minute*10, time.Minute, service.MockResources())
			require.NoError(t, err)

			cfg := decodingConfig{}
			cfg.avro.preserveLogicalTypes = true
			cfg.avro.rawUnions = true
			decoder, err := newSchemaRegistryDecoder(urlStr, noopReqSign, nil, cfg, schemaStaleAfter, service.MockResources())
			require.NoError(t, err)

			t.Cleanup(func() {
				_ = encoder.Close(tCtx)
				_ = decoder.Close(tCtx)
			})

			inMsg := service.NewMessage([]byte(test.input))

			encodedMsgs, err := encoder.ProcessBatch(tCtx, service.MessageBatch{inMsg})
			require.NoError(t, err)
			require.Len(t, encodedMsgs, 1)
			require.Len(t, encodedMsgs[0], 1)

			encodedMsg := encodedMsgs[0][0]

			if len(test.errContains) > 0 {
				require.Error(t, encodedMsg.GetError())
				for _, errStr := range test.errContains {
					assert.Contains(t, encodedMsg.GetError().Error(), errStr)
				}
				return
			}

			b, err := encodedMsg.AsBytes()
			require.NoError(t, err)

			require.NoError(t, encodedMsg.GetError())
			require.NotEqual(t, test.input, string(b))

			var n any
			require.Error(t, json.Unmarshal(b, &n), "message contents should no longer be valid JSON")

			decodedMsgs, err := decoder.Process(tCtx, encodedMsg)
			require.NoError(t, err)
			require.Len(t, decodedMsgs, 1)

			decodedMsg := decodedMsgs[0]

			b, err = decodedMsg.AsBytes()
			require.NoError(t, err)

			require.NoError(t, decodedMsg.GetError())
			require.JSONEq(t, test.output, string(b))
		})
	}
}

func TestAvroPreservedUnions(t *testing.T) {
	tCtx, done := context.WithTimeout(t.Context(), time.Second*10)
	defer done()

	rootSchema := `{
  "type": "record",
  "name": "TestRecord",
  "namespace": "com.example.test",
  "fields": [
    { "name": "booleanField", "type": "boolean" },
    { "name": "intField", "type": "int" },
    { "name": "longField", "type": "long" },
    { "name": "floatField", "type": "float" },
    { "name": "doubleField", "type": "double" },
    { "name": "bytesField", "type": "bytes" },
    { "name": "stringField", "type": "string" },
    { 
      "name": "arrayField", 
      "type": { "type": "array", "items": "int" } 
    },
    { 
      "name": "mapField", 
      "type": { "type": "map", "values": "string" } 
    },
    { 
      "name": "unionField", 
      "type": ["null", "string", "int"] 
    },
    { 
      "name": "fixedField", 
      "type": { "type": "fixed", "name": "FixedType", "size": 16 } 
    },
    { 
      "name": "enumField", 
      "type": { "type": "enum", "name": "EnumType", "symbols": ["A", "B", "C"] } 
    },
    { 
      "name": "recordField", 
      "type": { 
        "type": "record", 
        "name": "NestedRecord", 
        "fields": [
          { "name": "nestedIntField", "type": "int" },
          { "name": "nestedStringField", "type": "string" }
        ]
      } 
    },
    { 
      "name": "dateField", 
      "type": { "type": "int", "logicalType": "date" } 
    },
    { 
      "name": "timestampMillisField", 
      "type": { "type": "long", "logicalType": "timestamp-millis" } 
    },
    { 
      "name": "timestampMicrosField", 
      "type": { "type": "long", "logicalType": "timestamp-micros" } 
    },
    { 
      "name": "timeMillisField", 
      "type": { "type": "int", "logicalType": "time-millis" } 
    },
    { 
      "name": "timeMicrosField", 
      "type": { "type": "long", "logicalType": "time-micros" } 
    },
    { 
      "name": "decimalBytesField", 
      "type": { 
        "type": "bytes", 
        "logicalType": "decimal", 
        "precision": 10, 
        "scale": 2 
      } 
    },
    { 
      "name": "decimalFixedField", 
      "type": { 
        "type": "fixed", 
        "name": "DecimalFixed", 
        "size": 8, 
        "logicalType": "decimal", 
        "precision": 16, 
        "scale": 4 
      } 
    },
    { 
      "name": "uuidField", 
      "type": { "type": "string", "logicalType": "uuid" } 
    }
  ]
}`

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		switch path {
		case "/subjects/root/versions/latest", "/schemas/ids/1":
			return mustJBytes(t, map[string]any{
				"id":         1,
				"version":    10,
				"schema":     rootSchema,
				"schemaType": "AVRO",
			}), nil
		}
		return nil, nil
	})

	tests := []struct {
		name         string
		input        string
		output       string
		unnestUnions bool
	}{
		{
			name:         "all types nested union",
			input:        "AZ340UnQtM3BiI/ihdEBfH9KP+XDphvske0/HlUnSXt2V81gmbTQunPejR5yaHhxZHRsd2VscGRqdHgatLHK9QuZ0cXsD+eJsMYNv8a+2Qzc986nBuz76MAG97W//AmGzbjxDuGnvP4NptCcvQvqveF2n/uQ1gbf9eJMABQCcBZrY2hreHN6d29sawJhGm9hcnhscGZteG5rcWUCch5odmpycWR4cGliZGhzaG0CcxpiZ2lzcmR6eWFtcnlpAnQeanN2Y252bWpsbWJzaGlrAnYeZHlrdml1b2l3Z2N1c2RhAmgUcnl2aW96aWxqaQJ4GnZkaG5icnRkbXRxbWQCaRJkY29lYm1lY3MCbB5maHl6eWV1YnBiaHh5cmoABMHn5qsNBrOnYNqXtmbEr69wkjaZ1ALbv/9dGGJsbmxnbnJvYmx1Y4AqstKWqoEy4qfwyModq8jmuAKgqpm+8/zjpswBCv76A5LP83wuR7QwOQAUcmNwdmp5eG5ueA==",
			unnestUnions: false,
			output:       `{"arrayField":[1599687770,-2127082573,-1818624628,-1704448416,846847470,873275126,-1338502524,1998000963,-1877445105,1540592659,124530549,-895622864,-80502128],"booleanField":true,"bytesField":"VSdJe3ZXzWCZtNC6c96N","dateField":"1977-05-12T00:00:00Z","decimalBytesField":-43953964.01,"decimalFixedField":-90179493988032.6912,"doubleField":0.9240627803866316,"enumField":"B","fixedField":"BrOnYNqXtmbEr69wkjaZ1A==","floatField":0.79100776,"intField":-77217295,"longField":7531641714966637864,"mapField":{"a":"oarxlpfmxnkqe","h":"ryviozilji","i":"dcoebmecs","l":"fhyzyeubpbhxyrj","p":"kchkxszwolk","r":"hvjrqdxpibdhshm","s":"bgisrdzyamryi","t":"jsvcnvmjlmbshik","v":"dykviuoiwgcusda","x":"vdhnbrtdmtqmd"},"recordField":{"nestedIntField":-98562030,"nestedStringField":"blnlgnrobluc"},"stringField":"rhxqdtlwelpdjtx","timeMicrosField":"0018-02-06T10:11:19.879705216Z","timeMillisField":"0000-12-28T04:53:24.074Z","timestampMicrosField":"1970-01-06T21:10:24.735729Z","timestampMillisField":"1997-03-24T02:51:42.617Z","unionField":{"int":-1790761441},"uuidField":"rcpvjyxnnx"}`,
		},
		{
			name:         "all types raw union",
			input:        "AZ340UnQtM3BiI/ihdEBfH9KP+XDphvske0/HlUnSXt2V81gmbTQunPejR5yaHhxZHRsd2VscGRqdHgatLHK9QuZ0cXsD+eJsMYNv8a+2Qzc986nBuz76MAG97W//AmGzbjxDuGnvP4NptCcvQvqveF2n/uQ1gbf9eJMABQCcBZrY2hreHN6d29sawJhGm9hcnhscGZteG5rcWUCch5odmpycWR4cGliZGhzaG0CcxpiZ2lzcmR6eWFtcnlpAnQeanN2Y252bWpsbWJzaGlrAnYeZHlrdml1b2l3Z2N1c2RhAmgUcnl2aW96aWxqaQJ4GnZkaG5icnRkbXRxbWQCaRJkY29lYm1lY3MCbB5maHl6eWV1YnBiaHh5cmoABMHn5qsNBrOnYNqXtmbEr69wkjaZ1ALbv/9dGGJsbmxnbnJvYmx1Y4AqstKWqoEy4qfwyModq8jmuAKgqpm+8/zjpswBCv76A5LP83wuR7QwOQAUcmNwdmp5eG5ueA==",
			unnestUnions: true,
			output:       `{"arrayField":[1599687770,-2127082573,-1818624628,-1704448416,846847470,873275126,-1338502524,1998000963,-1877445105,1540592659,124530549,-895622864,-80502128],"booleanField":true,"bytesField":"VSdJe3ZXzWCZtNC6c96N","dateField":"1977-05-12T00:00:00Z","decimalBytesField":-43953964.01,"decimalFixedField":-90179493988032.6912,"doubleField":0.9240627803866316,"enumField":"B","fixedField":"BrOnYNqXtmbEr69wkjaZ1A==","floatField":0.79100776,"intField":-77217295,"longField":7531641714966637864,"mapField":{"a":"oarxlpfmxnkqe","h":"ryviozilji","i":"dcoebmecs","l":"fhyzyeubpbhxyrj","p":"kchkxszwolk","r":"hvjrqdxpibdhshm","s":"bgisrdzyamryi","t":"jsvcnvmjlmbshik","v":"dykviuoiwgcusda","x":"vdhnbrtdmtqmd"},"recordField":{"nestedIntField":-98562030,"nestedStringField":"blnlgnrobluc"},"stringField":"rhxqdtlwelpdjtx","timeMicrosField":"0018-02-06T10:11:19.879705216Z","timeMillisField":"0000-12-28T04:53:24.074Z","timestampMicrosField":"1970-01-06T21:10:24.735729Z","timestampMillisField":"1997-03-24T02:51:42.617Z","unionField":-1790761441,"uuidField":"rcpvjyxnnx"}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := decodingConfig{}
			cfg.avro.preserveLogicalTypes = true
			cfg.avro.rawUnions = test.unnestUnions
			decoder, err := newSchemaRegistryDecoder(urlStr, noopReqSign, nil, cfg, schemaStaleAfter, service.MockResources())
			require.NoError(t, err)

			t.Cleanup(func() {
				_ = decoder.Close(tCtx)
			})

			b, err := base64.StdEncoding.DecodeString(test.input)
			require.NoError(t, err)
			// Prepend magic bytes
			b = append([]byte{0, 0, 0, 0, 1}, b...)
			inMsg := service.NewMessage(b)

			decodedMsgs, err := decoder.Process(tCtx, inMsg)
			require.NoError(t, err)
			require.Len(t, decodedMsgs, 1)

			decodedMsg := decodedMsgs[0]

			b, err = decodedMsg.AsBytes()
			require.NoError(t, err)

			require.NoError(t, decodedMsg.GetError())
			require.JSONEq(t, test.output, string(b))
		})
	}
}

func TestAvroKafkaConnectTypes(t *testing.T) {
	tCtx, done := context.WithTimeout(t.Context(), time.Second*10)
	defer done()

	rootSchema := `{
    "type": "record",
    "name": "Value",
    "namespace": "com.redpanda.testing",
    "fields": [
        {
            "name": "id",
            "type": "int"
        },
        {
            "name": "inserted_d",
            "type": {
                "type": "int",
                "connect.version": 1,
                "connect.name": "io.debezium.time.Date"
            }
        },
        {
            "name": "inserted_y",
            "type": {
                "type": "int",
                "connect.version": 1,
                "connect.name": "io.debezium.time.Year"
            }
        },
        {
            "name": "inserted_dt",
            "type": [
                "null",
                {
                    "type": "long",
                    "connect.version": 1,
                    "connect.name": "io.debezium.time.Timestamp"
                }
            ],
            "default": null
        },
        {
            "name": "inserted_dt2",
            "type": [
                "null",
                {
                    "type": "long",
                    "connect.version": 1,
                    "connect.name": "io.debezium.time.NanoTimestamp"
                }
            ],
            "default": null
        },
        {
            "name": "inserted_dt3",
            "type": [
                "null",
                {
                    "type": "long",
                    "connect.version": 1,
                    "connect.name": "io.debezium.time.MicroTimestamp"
                }
            ],
            "default": null
        },
        {
            "name": "decvalue",
            "type": [
                "null",
                {
                    "type": "bytes",
                    "scale": 2,
                    "precision": 12,
                    "connect.version": 1,
                    "connect.parameters": {
                        "scale": "2",
                        "connect.decimal.precision": "12"
                    },
                    "connect.name": "org.apache.kafka.connect.data.Decimal",
                    "logicalType": "decimal"
                }
            ],
            "default": null
        },
        {
            "name": "__op",
            "type": [
                "null",
                "string"
            ],
            "default": null
        },
        {
            "name": "__source_change_lsn",
            "type": [
                "null",
                "string"
            ],
            "default": null
        },
        {
            "name": "__source_commit_lsn",
            "type": [
                "null",
                "string"
            ],
            "default": null
        },
        {
            "name": "__source_ts_ms",
            "type": [
                "null",
                "long"
            ],
            "default": null
        }
    ],
		"connect.name": "com.redpanda.testing.Value"
}`

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		switch path {
		case "/subjects/root/versions/latest", "/schemas/ids/1":
			return mustJBytes(t, map[string]any{
				"id":         1,
				"version":    10,
				"schema":     rootSchema,
				"schemaType": "AVRO",
			}), nil
		}
		return nil, nil
	})

	subject := servicetest.NewInterpolatedString(t, "root")

	tests := []struct {
		name   string
		input  string
		output string
	}{
		{
			name: "all kafka connect types",
			input: `{
  "id": 1001,
	"inserted_d": 14558,
	"inserted_y": 2024,
	"inserted_dt": 1257894000000,
	"inserted_dt2": 1257894000000000000,
	"inserted_dt3": 253402300799000000,
	"decvalue": null,
	"__op": null,
	"__source_commit_lsn": null,
	"__source_change_lsn": null,
	"__source_ts_ms": null
}`,
			output: `{
  "id": 1001,
	"inserted_d": "2009-11-10T00:00:00Z",
	"inserted_y": "2024-01-01T00:00:00Z",
	"inserted_dt": "2009-11-10T23:00:00Z",
	"inserted_dt2": "2009-11-10T23:00:00Z",
	"inserted_dt3": "9999-12-31T23:59:59Z",
	"decvalue": null,
	"__op": null,
	"__source_commit_lsn": null,
	"__source_change_lsn": null,
	"__source_ts_ms": null
}`,
		},
		{
			name: "micro timestamp before 1677",
			input: `{
  "id": 1002,
	"inserted_d": 14558,
	"inserted_y": 2024,
	"inserted_dt": 1257894000000,
	"inserted_dt2": 1257894000000000000,
	"inserted_dt3": -62135596800000000,
	"decvalue": null,
	"__op": null,
	"__source_commit_lsn": null,
	"__source_change_lsn": null,
	"__source_ts_ms": null
}`,
			output: `{
  "id": 1002,
	"inserted_d": "2009-11-10T00:00:00Z",
	"inserted_y": "2024-01-01T00:00:00Z",
	"inserted_dt": "2009-11-10T23:00:00Z",
	"inserted_dt2": "2009-11-10T23:00:00Z",
	"inserted_dt3": "0001-01-01T00:00:00Z",
	"decvalue": null,
	"__op": null,
	"__source_commit_lsn": null,
	"__source_change_lsn": null,
	"__source_ts_ms": null
}`,
		},
		{
			name: "micro timestamp with microseconds",
			input: `{
  "id": 1003,
	"inserted_d": 14558,
	"inserted_y": 2024,
	"inserted_dt": 1257894000000,
	"inserted_dt2": 1257894000000000000,
	"inserted_dt3": 1257894000123456,
	"decvalue": null,
	"__op": null,
	"__source_commit_lsn": null,
	"__source_change_lsn": null,
	"__source_ts_ms": null
}`,
			output: `{
  "id": 1003,
	"inserted_d": "2009-11-10T00:00:00Z",
	"inserted_y": "2024-01-01T00:00:00Z",
	"inserted_dt": "2009-11-10T23:00:00Z",
	"inserted_dt2": "2009-11-10T23:00:00Z",
	"inserted_dt3": "2009-11-10T23:00:00.123456Z",
	"decvalue": null,
	"__op": null,
	"__source_commit_lsn": null,
	"__source_change_lsn": null,
	"__source_ts_ms": null
}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subject, true, schemaStaleAfter, time.Minute, service.MockResources())
			require.NoError(t, err)
			cfg := decodingConfig{}
			cfg.avro.preserveLogicalTypes = true
			cfg.avro.rawUnions = true
			cfg.avro.translateKafkaConnectTypes = true
			decoder, err := newSchemaRegistryDecoder(urlStr, noopReqSign, nil, cfg, schemaStaleAfter, service.MockResources())
			require.NoError(t, err)

			t.Cleanup(func() {
				_ = encoder.Close(tCtx)
				_ = decoder.Close(tCtx)
			})
			batches, err := encoder.ProcessBatch(tCtx, service.MessageBatch{service.NewMessage([]byte(test.input))})
			require.NoError(t, err)
			require.Len(t, batches, 1)
			require.Len(t, batches[0], 1)
			require.NoError(t, batches[0][0].GetError())

			msgs, err := decoder.Process(tCtx, batches[0][0])
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			require.NoError(t, msgs[0].GetError())
			b, err := msgs[0].AsBytes()
			require.NoError(t, err)
			require.JSONEq(t, test.output, string(b))
		})
	}
}

func TestAvroPreservedSchemaExtraction(t *testing.T) {
	tCtx, done := context.WithTimeout(t.Context(), time.Second*10)
	defer done()

	fooSchema := `{
	"namespace": "benthos.namespace.com",
	"type": "record",
	"name": "foo",
	"fields": [
		{ "name": "Woof", "type": "string"}
	]
}`

	urlStr := runSchemaRegistryServer(t, func(_ string) ([]byte, error) {
		return mustJBytes(t, map[string]any{
			"id": 2, "version": 10, "schemaType": "AVRO",
			"schema": fooSchema,
		}), nil
	})

	subj := servicetest.NewInterpolatedString(t, "root")

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, true, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)

	cfg := decodingConfig{}
	cfg.avro.rawUnions = true
	cfg.avro.preserveLogicalTypes = true
	cfg.avro.storeSchemaMeta = "testschema"
	decoder, err := newSchemaRegistryDecoder(urlStr, noopReqSign, nil, cfg, schemaStaleAfter, service.MockResources())
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = encoder.Close(tCtx)
		_ = decoder.Close(tCtx)
	})

	inBatch := service.MessageBatch{
		service.NewMessage([]byte(`{ "Woof" : "woof one" }`)),
		service.NewMessage([]byte(`{ "Woof" : "woof two" }`)),
		service.NewMessage([]byte(`{ "Woof" : "woof three" }`)),
	}

	outBatch := []string{
		`{"Woof":"woof one"}`,
		`{"Woof":"woof two"}`,
		`{"Woof":"woof three"}`,
	}

	encodedBatches, err := encoder.ProcessBatch(tCtx, inBatch)
	require.NoError(t, err)
	require.Len(t, encodedBatches, 1)
	require.Len(t, encodedBatches[0], 3)

	for i, encodedMsg := range encodedBatches[0] {
		b, err := encodedMsg.AsBytes()
		require.NoError(t, err)
		require.NoError(t, encodedMsg.GetError())

		var n any
		require.Error(t, json.Unmarshal(b, &n), "message contents should no longer be valid JSON")

		decodedBatch, err := decoder.Process(tCtx, encodedMsg)
		require.NoError(t, err)
		require.Len(t, decodedBatch, 1)

		decodedMsg := decodedBatch[0]

		b, err = decodedMsg.AsBytes()
		require.NoError(t, err)

		require.NoError(t, decodedMsg.GetError())
		require.JSONEq(t, outBatch[i], string(b))

		schema, exists := decodedMsg.MetaGetMut("testschema")
		assert.True(t, exists)

		// Check fields of interest instead of absolute comparison to allow for future schema extensions
		schemaMap, ok := schema.(map[string]any)
		require.True(t, ok, "schema should be a map")
		assert.Equal(t, "foo", schemaMap["name"])
		assert.Equal(t, "OBJECT", schemaMap["type"])

		children, ok := schemaMap["children"].([]any)
		require.True(t, ok, "children should be a slice")
		require.Len(t, children, 1)

		childMap, ok := children[0].(map[string]any)
		require.True(t, ok, "child should be a map")
		assert.Equal(t, "Woof", childMap["name"])
		assert.Equal(t, "STRING", childMap["type"])
	}
}
