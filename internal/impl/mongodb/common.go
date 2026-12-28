// Copyright 2024 Redpanda Data, Inc.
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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"

	awsconfig "github.com/redpanda-data/connect/v4/internal/impl/aws/config"
)

// JSONMarshalMode represents the way in which BSON should be marshalled to JSON.
type JSONMarshalMode string

const (
	// JSONMarshalModeCanonical Canonical BSON to JSON marshal mode.
	JSONMarshalModeCanonical JSONMarshalMode = "canonical"
	// JSONMarshalModeRelaxed Relaxed BSON to JSON marshal mode.
	JSONMarshalModeRelaxed JSONMarshalMode = "relaxed"
)

//------------------------------------------------------------------------------

const (
	// Common Client Fields
	commonFieldClientURL      = "url"
	commonFieldClientDatabase = "database"
	commonFieldClientUsername = "username"
	commonFieldClientPassword = "password"
	commonFieldClientAppName  = "app_name"
)

const (
	// FieldAWSIAMAuth is the name of the AWS IAM authentication object field.
	FieldAWSIAMAuth = "aws"
	// FieldAWSIAMAuthEnabled is the name of the field enabling AWS IAM authentication.
	FieldAWSIAMAuthEnabled = "enabled"
	// FieldAWSIAMAuthRegion is the name of the AWS region field.
	FieldAWSIAMAuthRegion = "region"
	// FieldAWSIAMAuthSessionDuration is the name of the STS session duration field.
	FieldAWSIAMAuthSessionDuration = "session_duration"
	// FieldAWSIAMAuthID is the name of the static access key ID field.
	FieldAWSIAMAuthID = "id"
	// FieldAWSIAMAuthSecret is the name of the static secret key field.
	FieldAWSIAMAuthSecret = "secret"
	// FieldAWSIAMAuthToken is the name of the static session token field.
	FieldAWSIAMAuthToken = "token"
	// FieldAWSIAMAuthRole is the name of the role ARN field, also used for entries of the roles list.
	FieldAWSIAMAuthRole = "role"
	// FieldAWSIAMAuthRoleExternalID is the name of the role external ID field, also used for entries of the roles list.
	FieldAWSIAMAuthRoleExternalID = "role_external_id"
	// FieldAWSIAMAuthRoles is the name of the role-chaining list field.
	FieldAWSIAMAuthRoles = "roles"
)

// clientConstructTimeout bounds client construction for components without a
// connect lifecycle (processor, cache). Role assumption is rejected for these
// components, so no STS calls happen under this context — it only bounds the
// driver handshake work, which is further limited by the client's own
// connect/server-selection timeouts.
const clientConstructTimeout = time.Minute

// CredentialBuilder resolves a MONGODB-AWS credential at connection time. It
// returns nil when there is no credential to apply.
type CredentialBuilder func(ctx context.Context) (*options.Credential, error)

func notImportedAWSOptFn(awsConf *service.ParsedConfig, _ *service.Logger) (CredentialBuilder, error) {
	if enabled, _ := awsConf.FieldBool(FieldAWSIAMAuthEnabled); !enabled {
		return nil, nil
	}
	return nil, errors.New("unable to configure AWS authentication as this binary does not import components/aws")
}

// AWSOptFn is populated by the child `aws` package when imported. It parses and
// validates the `aws` config block eagerly, so that misconfiguration fails at
// startup, and returns a builder which resolves credentials at connection time.
// A nil builder is returned when IAM authentication is disabled.
var AWSOptFn = notImportedAWSOptFn

// awsSessionDurationDescription documents `session_duration` for every MongoDB
// component. It stays generic on purpose: the block is shared, so anything
// specific to one component's read pattern belongs in that component's note
// rather than here, where it would describe behavior the other components do
// not have.
const awsSessionDurationDescription = "The duration of the STS session requested when assuming roles. AWS requires at least 15 minutes and caps sessions created through role chaining at one hour. Only used when `role` or `roles` are configured. For long-running pipelines, prefer the ambient credential chain over a fixed session duration, since the driver refreshes ambient credentials automatically as they near expiry."

// AWSIAMAuthField returns the spec of the `aws` IAM authentication block
// shared by all MongoDB components.
//
// sessionDurationNotes are appended to the `session_duration` description, for
// components whose read pattern interacts with credential expiry. Components
// without a snapshot phase pass none.
func AWSIAMAuthField(sessionDurationNotes ...string) *service.ConfigField {
	sessionDuration := strings.Join(append([]string{awsSessionDurationDescription}, sessionDurationNotes...), " ")

	fields := []*service.ConfigField{
		service.NewBoolField(FieldAWSIAMAuthEnabled).
			Description("Enable AWS IAM authentication using the driver-native `MONGODB-AWS` mechanism. The MongoDB Atlas database user must be created with the AWS IAM authentication type, and connections require TLS. When no static credentials or roles are configured, the ambient AWS credential chain (environment variables, EC2 instance profile, EKS pod role) is used and expiring credentials are refreshed automatically.").
			ShortDescription("Enable AWS IAM authentication using the MONGODB-AWS mechanism.").
			Default(false),
		service.NewStringField(FieldAWSIAMAuthRegion).
			Description("The AWS region used when assuming roles (for STS calls). Only used when `role` or `roles` are configured; the ambient and static-key paths ignore it. If no region is specified then the environment default is used.").
			ShortDescription("The AWS region used for STS calls when assuming roles. Defaults to the environment region.").
			Optional(),
		service.NewDurationField(FieldAWSIAMAuthSessionDuration).
			Description(sessionDuration).
			ShortDescription("STS session duration when assuming roles. AWS requires at least 15m and caps role chaining at 1h.").
			Default("1h").
			Advanced(),
	}
	fields = append(fields, awsconfig.IAMAuthStaticCredentialFields()...)
	fields = append(fields, awsconfig.IAMAuthRoleFields(true)...)

	return service.NewObjectField(FieldAWSIAMAuth, fields...).
		Description("AWS IAM authentication using the `MONGODB-AWS` mechanism, for example against MongoDB Atlas. When enabled, IAM credentials are used instead of a static username and password. Role-derived session credentials are resolved when the component connects and are re-resolved whenever it reconnects. The `mongodb` processor and cache establish their client once at creation and cannot refresh expiring session credentials, so `role`, `roles` and session tokens are rejected for those components; use the ambient credential chain or long-lived access keys with them. For long-running pipelines, prefer the ambient credential chain (leave keys and roles unset), which the driver refreshes automatically.").
		ShortDescription("AWS IAM authentication configuration (MONGODB-AWS).").
		Advanced().
		Optional().
		Version("4.106.0")
}

// ClientConfig holds parsed MongoDB connection settings so that a client can be
// built - and rebuilt with freshly resolved credentials - at connect time.
type ClientConfig struct {
	url              string
	appName          string
	database         string
	username         string
	password         string
	credBuilder      CredentialBuilder // nil unless aws.enabled
	assumesRole      bool
	usesSessionToken bool
}

// AssumesRole reports whether the aws block is configured with role
// assumption, which yields expiring session credentials that can only be
// refreshed by rebuilding the client.
func (c *ClientConfig) AssumesRole() bool {
	return c.assumesRole
}

// UsesSessionToken reports whether the aws block is configured with a static
// STS session token, which is an expiring snapshot of session credentials that
// can only be replaced by editing the config - there is no refresh path.
func (c *ClientConfig) UsesSessionToken() bool {
	return c.usesSessionToken
}

// uriHasUserInfo reports whether a MongoDB connection string carries a
// userinfo section. Detection is textual - the userinfo, when present, is the
// segment between the scheme separator and an '@' occurring before the first
// '/' or '?' - so that mongodb+srv URLs can be checked without the SRV
// resolution that the driver's parser performs eagerly.
//
// A raw '@' cannot appear inside the userinfo: the driver's parser splits on
// the first '@' and then rejects any further '@' in the host section
// ("unescaped @ sign in user info"), so '@' in a username or password must be
// percent-encoded. Presence therefore reduces to "does that segment contain an
// '@'", which is the same answer under either the first-@ or last-@ delimiter
// convention.
func uriHasUserInfo(uri string) bool {
	_, rest, ok := strings.Cut(uri, "://")
	if !ok {
		return false
	}
	if idx := strings.IndexAny(rest, "/?"); idx >= 0 {
		rest = rest[:idx]
	}
	return strings.Contains(rest, "@")
}

// ClientConfigFromParsed parses and validates the connection fields shared by
// all MongoDB components (url, app_name, database, username, password and the
// aws IAM block). Any AWS configuration is validated here, at construction
// time, while the credentials themselves are resolved on each connect.
func ClientConfigFromParsed(conf *service.ParsedConfig, logger *service.Logger) (*ClientConfig, error) {
	c := &ClientConfig{}

	var err error
	if c.url, err = conf.FieldString(commonFieldClientURL); err != nil {
		return nil, err
	}
	if c.appName, err = conf.FieldString(commonFieldClientAppName); err != nil {
		return nil, err
	}
	if c.database, err = conf.FieldString(commonFieldClientDatabase); err != nil {
		return nil, err
	}
	if c.username, err = conf.FieldString(commonFieldClientUsername); err != nil {
		return nil, err
	}
	if c.password, err = conf.FieldString(commonFieldClientPassword); err != nil {
		return nil, err
	}

	// Probe the URL so that malformed connection strings are rejected at
	// startup - but only for plain `mongodb://` URLs, where parsing is cheap and
	// DNS-free. The driver resolves SRV and TXT records while parsing a
	// `mongodb+srv://` URL (connstring.Parse installs dns.DefaultResolver), and
	// a constructor is never retried, so a transient DNS failure here would kill
	// the pipeline. Connect() applies the same URL and *is* retried, which is
	// the whole point of the lazy-connect design, so parse and DNS errors for
	// SRV URLs are left to surface there.
	if !strings.HasPrefix(c.url, "mongodb+srv://") {
		if err := options.Client().ApplyURI(c.url).Validate(); err != nil {
			return nil, fmt.Errorf("invalid url: %w", err)
		}
	}

	awsConf := conf.Namespace(FieldAWSIAMAuth)
	if enabled, _ := awsConf.FieldBool(FieldAWSIAMAuthEnabled); enabled {
		if c.username != "" || c.password != "" {
			return nil, errors.New("username and password cannot be set when aws.enabled is true, the MONGODB-AWS mechanism authenticates with IAM credentials instead")
		}
		// Only userinfo in the URL is a conflict: URLs which merely name the
		// mechanism (`?authSource=$external&authMechanism=MONGODB-AWS`, as Atlas
		// suggests for IAM users) carry no credentials and are fine.
		if uriHasUserInfo(c.url) {
			return nil, errors.New("credentials embedded in the url cannot be combined with aws.enabled; the MONGODB-AWS mechanism authenticates with IAM credentials instead")
		}
		role, _ := awsConf.FieldString(FieldAWSIAMAuthRole)
		roles, _ := awsConf.FieldObjectList(FieldAWSIAMAuthRoles)
		c.assumesRole = role != "" || len(roles) > 0
		token, _ := awsConf.FieldString(FieldAWSIAMAuthToken)
		c.usesSessionToken = token != ""
		if c.credBuilder, err = AWSOptFn(awsConf, logger); err != nil {
			return nil, err
		}
	}

	return c, nil
}

// Connect builds a MongoDB client using freshly resolved credentials. The
// optFns allow callers to adjust the client options (e.g. BSON settings) before
// connecting.
func (c *ClientConfig) Connect(ctx context.Context, optFns ...func(*options.ClientOptions)) (*mongo.Client, *mongo.Database, error) {
	opt := options.Client().
		SetConnectTimeout(10 * time.Second).
		SetTimeout(30 * time.Second).
		SetServerSelectionTimeout(30 * time.Second).
		ApplyURI(c.url).
		SetAppName(c.appName)
	for _, fn := range optFns {
		fn(opt)
	}

	if c.credBuilder != nil {
		cred, err := c.credBuilder(ctx)
		if err != nil {
			return nil, nil, err
		}
		if cred != nil {
			opt.SetAuth(*cred)
		}
	} else if c.username != "" && c.password != "" {
		opt.SetAuth(options.Credential{
			Username: c.username,
			Password: c.password,
		})
	}

	client, err := mongo.Connect(opt)
	if err != nil {
		return nil, nil, err
	}
	return client, client.Database(c.database), nil
}

// isConnPoolError reports whether err indicates the client's connection pool
// is unusable — a handshake (including MONGODB-AWS auth) failure, a cleared
// pool, or the server being unselectable — as opposed to an ordinary
// operation error. Components with a connect lifecycle should treat these by
// rebuilding the client, which also re-resolves IAM credentials.
//
// The pool-cleared error type has no Unwrap, so text matching is the only
// available detection for some shapes.
func isConnPoolError(err error) bool {
	if err == nil {
		return false
	}
	if mongo.IsNetworkError(err) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "error occurred during connection handshake") ||
		(strings.Contains(msg, "connection pool for ") && strings.Contains(msg, " was cleared")) ||
		strings.Contains(msg, "server selection error")
}

const (
	// ClientUsernameDescription describes the username field of MongoDB
	// components that parse their connection with ClientConfigFromParsed.
	ClientUsernameDescription = "The username to connect to the database."
	// ClientPasswordDescription describes the password field of MongoDB
	// components that parse their connection with ClientConfigFromParsed.
	ClientPasswordDescription = "The password to use for authentication. Used together with `username` for basic authentication."
)

func clientFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewURLField(commonFieldClientURL).
			Description("The URL of the target MongoDB server.").
			Example("mongodb://localhost:27017"),
		service.NewStringField(commonFieldClientDatabase).
			Description("The name of the target MongoDB database."),
		service.NewStringField(commonFieldClientUsername).
			Description(ClientUsernameDescription).
			Default(""),
		service.NewStringField(commonFieldClientPassword).
			Description(ClientPasswordDescription).
			Default("").
			Secret(),
		service.NewURLField(commonFieldClientAppName).
			Description("The client application name.").Version("4.32.0").
			Default("benthos").
			Advanced(),
		AWSIAMAuthField(),
	}
}

//------------------------------------------------------------------------------

const (
	fieldPreserveBinary = "preserve_binary"
)

func compatibilityFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewBoolField(fieldPreserveBinary).
			Description("Whether to preserve raw binary fields ([]byte) as native MongoDB BinData. When false, they are encoded as base64 strings.").
			Version("4.123.0").Default(false),
	}
}

//------------------------------------------------------------------------------

// Operation represents the operation that will be performed by MongoDB.
type Operation string

const (
	// OperationInsertOne Insert One operation.
	OperationInsertOne Operation = "insert-one"
	// OperationDeleteOne Delete One operation.
	OperationDeleteOne Operation = "delete-one"
	// OperationDeleteMany Delete many operation.
	OperationDeleteMany Operation = "delete-many"
	// OperationReplaceOne Replace one operation.
	OperationReplaceOne Operation = "replace-one"
	// OperationUpdateOne Update one operation.
	OperationUpdateOne Operation = "update-one"
	// OperationFindOne Find one operation.
	OperationFindOne Operation = "find-one"
	// OperationAggregate Execute Aggregation Pipeline operation.
	OperationAggregate Operation = "aggregate"
	// OperationInvalid Invalid operation.
	OperationInvalid Operation = "invalid"
)

func (op Operation) isDocumentAllowed() bool {
	switch op {
	case OperationInsertOne,
		OperationReplaceOne,
		OperationUpdateOne,
		OperationAggregate:
		return true
	default:
		return false
	}
}

func (op Operation) isFilterAllowed() bool {
	switch op {
	case OperationDeleteOne,
		OperationDeleteMany,
		OperationReplaceOne,
		OperationUpdateOne,
		OperationFindOne:
		return true
	default:
		return false
	}
}

func (op Operation) isHintAllowed() bool {
	switch op {
	case OperationDeleteOne,
		OperationDeleteMany,
		OperationReplaceOne,
		OperationUpdateOne,
		OperationFindOne:
		return true
	default:
		return false
	}
}

func (op Operation) isUpsertAllowed() bool {
	switch op {
	case OperationReplaceOne,
		OperationUpdateOne:
		return true
	default:
		return false
	}
}

// NewOperation converts a string operation to a strongly-typed Operation.
func NewOperation(op string) Operation {
	switch op {
	case "insert-one":
		return OperationInsertOne
	case "delete-one":
		return OperationDeleteOne
	case "delete-many":
		return OperationDeleteMany
	case "replace-one":
		return OperationReplaceOne
	case "update-one":
		return OperationUpdateOne
	case "find-one":
		return OperationFindOne
	case "aggregate":
		return OperationAggregate
	default:
		return OperationInvalid
	}
}

const (
	// Common Operation Fields
	commonFieldOperation = "operation"
)

const operationDescription = "The MongoDB database operation to perform."

func processorOperationDocs(defaultOperation Operation) *service.ConfigField {
	return service.NewStringEnumField("operation",
		string(OperationInsertOne),
		string(OperationDeleteOne),
		string(OperationDeleteMany),
		string(OperationReplaceOne),
		string(OperationUpdateOne),
		string(OperationFindOne),
		string(OperationAggregate),
	).Description(operationDescription).
		Default(string(defaultOperation))
}

func outputOperationDocs(defaultOperation Operation) *service.ConfigField {
	return service.NewStringEnumField("operation",
		string(OperationInsertOne),
		string(OperationDeleteOne),
		string(OperationDeleteMany),
		string(OperationReplaceOne),
		string(OperationUpdateOne),
	).Description(operationDescription).
		Default(string(defaultOperation))
}

func operationFromParsed(pConf *service.ParsedConfig) (operation Operation, err error) {
	var operationStr string
	if operationStr, err = pConf.FieldString(commonFieldOperation); err != nil {
		return
	}

	if operation = NewOperation(operationStr); operation == OperationInvalid {
		err = fmt.Errorf("mongodb operation %q unknown: must be insert-one, delete-one, delete-many, replace-one, update-one or aggregate", operationStr)
	}
	return
}

//------------------------------------------------------------------------------

const (
	// Common Write Concern Fields
	commonFieldWriteConcern         = "write_concern"
	commonFieldWriteConcernW        = "w"
	commonFieldWriteConcernJ        = "j"
	commonFieldWriteConcernWTimeout = "w_timeout"
)

func writeConcernDocs() *service.ConfigField {
	return service.NewObjectField(commonFieldWriteConcern,
		service.NewStringField(commonFieldWriteConcernW).
			Description(`The `+"`"+`w`+"`"+` option requests acknowledgement that write operations propagate to the specified number of MongoDB instances. Set it to `+"`"+`majority`+"`"+` to wait for a calculated majority of nodes to acknowledge the write operation, to an integer to specify the minimum number of nodes that must acknowledge the operation, or to the name of a custom write concern configured in the cluster.`).
			ShortDescription("How many MongoDB instances must acknowledge a write. Can be majority to wait for a calculated majority.").
			Default("majority"),
		service.NewBoolField(commonFieldWriteConcernJ).
			Description("The `j` option requests acknowledgement from MongoDB that write operations are written to the journal.").
			Default(false),
		service.NewStringField(commonFieldWriteConcernWTimeout).
			Description("The write concern timeout.").
			Default(""),
	).Description("The https://www.mongodb.com/docs/manual/reference/write-concern/[write concern settings^] for the MongoDB connection.")
}

func writeConcernSpecFromParsed(pConf *service.ParsedConfig) (spec *writeConcernSpec, err error) {
	pConf = pConf.Namespace(commonFieldWriteConcern)

	var w string
	if w, err = pConf.FieldString(commonFieldWriteConcernW); err != nil {
		return
	}

	var j bool
	if j, err = pConf.FieldBool(commonFieldWriteConcernJ); err != nil {
		return
	}

	var wTimeout time.Duration
	if dStr, _ := pConf.FieldString(commonFieldWriteConcernWTimeout); dStr != "" {
		if wTimeout, err = pConf.FieldDuration(commonFieldWriteConcernWTimeout); err != nil {
			return
		}
	}

	writeConcern := &writeconcern.WriteConcern{
		Journal: &j,
	}
	if wInt, err := strconv.Atoi(w); err != nil {
		writeConcern.W = w
	} else {
		writeConcern.W = wInt
	}

	return &writeConcernSpec{
		options:  options.Collection().SetWriteConcern(writeConcern),
		wTimeout: wTimeout,
	}, nil
}

type writeConcernSpec struct {
	options  *options.CollectionOptionsBuilder
	wTimeout time.Duration
}

//------------------------------------------------------------------------------

const (
	// Common Write Map Fields
	commonFieldDocumentMap = "document_map"
	commonFieldFilterMap   = "filter_map"
	commonFieldHintMap     = "hint_map"
	commonFieldUpsert      = "upsert"
)

func writeMapsFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewBloblangField(commonFieldDocumentMap).
			Description("A Bloblang map that represents a document to store in MongoDB, expressed as https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/[extended JSON in canonical form^]. The `document_map` parameter is required for the following database operations: `insert-one`, `replace-one`, `update-one`, and `aggregate`." + `

To store binary data as native MongoDB ` + "`BinData`" + ` without enabling ` + "`preserve_binary`" + `, format the field using MongoDB Extended JSON ` + "`$binary`" + ` syntax:

` + "```yaml" + `
document_map: |
  root._id = this.id
  root.payload = {
    "$binary": {
      "base64": content().encode("base64"),
      "subType": "00"
    }
  }
` + "```").
			ShortDescription("A Bloblang map producing the document to store in MongoDB, as extended JSON in canonical form.").
			Examples(mapExamples()...).
			Default(""),
		service.NewBloblangField(commonFieldFilterMap).
			Description(`A Bloblang map that represents a filter for a MongoDB command, expressed as https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/[extended JSON in canonical form^]. The ` + "`" + `filter_map` + "`" + ` parameter is required for all database operations except ` + "`" + `insert-one` + "`" + `.

The ` + "`" + `filter_map` + "`" + ` is used to find documents for the specified operation. For example, for a ` + "`" + `delete-one` + "`" + ` operation, the filter map should include the fields required to locate the document for deletion.`).
			ShortDescription("A Bloblang map producing a MongoDB filter, as extended JSON in canonical form.").
			Examples(mapExamples()...).
			Default(""),
		service.NewBloblangField(commonFieldHintMap).
			Description(`A Bloblang map that represents a hint or index for a MongoDB command to use, expressed as https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/[extended JSON in canonical form^]. This map is optional, and is used with all operations except ` + "`" + `insert-one` + "`" + `.

Define a ` + "`" + `hint_map` + "`" + ` to improve performance when finding documents in the MongoDB database.`).
			ShortDescription("An optional Bloblang map producing the MongoDB command hint, as extended JSON in canonical form.").
			Examples(mapExamples()...).
			Default(""),
		service.NewBoolField(commonFieldUpsert).
			Description("The `upsert` parameter is optional, and only applies for `update-one` and `replace-one` operations. If the filter specified in `filter_map` matches an existing document, this operation updates or replaces the document, otherwise a new document is created.").
			ShortDescription("Insert the document when the filter matches nothing. Applies only to update-one and replace-one.").
			Version("3.60.0").
			Default(false),
	}
}

type writeMaps struct {
	filterMap      *bloblang.Executor
	documentMap    *bloblang.Executor
	hintMap        *bloblang.Executor
	upsert         bool
	preserveBinary bool
}

func writeMapsFromParsed(conf *service.ParsedConfig, operation Operation) (maps writeMaps, err error) {
	if probeStr, _ := conf.FieldString(commonFieldFilterMap); probeStr != "" {
		if maps.filterMap, err = conf.FieldBloblang(commonFieldFilterMap); err != nil {
			return
		}
	}
	if probeStr, _ := conf.FieldString(commonFieldDocumentMap); probeStr != "" {
		if maps.documentMap, err = conf.FieldBloblang(commonFieldDocumentMap); err != nil {
			return
		}
	}
	if probeStr, _ := conf.FieldString(commonFieldHintMap); probeStr != "" {
		if maps.hintMap, err = conf.FieldBloblang(commonFieldHintMap); err != nil {
			return
		}
	}
	if maps.upsert, err = conf.FieldBool(commonFieldUpsert); err != nil {
		return
	}
	if maps.preserveBinary, err = conf.FieldBool(fieldPreserveBinary); err != nil {
		return
	}

	if operation.isFilterAllowed() {
		if maps.filterMap == nil {
			err = errors.New("mongodb filter_map must be specified")
			return
		}
	} else if maps.filterMap != nil {
		err = fmt.Errorf("mongodb filter_map not allowed for '%s' operation", operation)
		return
	}

	if operation.isDocumentAllowed() {
		if maps.documentMap == nil {
			err = errors.New("mongodb document_map must be specified")
			return
		}
	} else if maps.documentMap != nil {
		err = fmt.Errorf("mongodb document_map not allowed for '%s' operation", operation)
		return
	}

	if !operation.isHintAllowed() && maps.hintMap != nil {
		err = fmt.Errorf("mongodb hint_map not allowed for '%s' operation", operation)
		return
	}

	if !operation.isUpsertAllowed() && maps.upsert {
		err = fmt.Errorf("mongodb upsert not allowed for '%s' operation", operation)
		return
	}

	return
}

type writeMapsExec struct {
	filterMap      *service.MessageBatchBloblangExecutor
	documentMap    *service.MessageBatchBloblangExecutor
	hintMap        *service.MessageBatchBloblangExecutor
	upsert         bool
	preserveBinary bool
}

func (w writeMaps) exec(b service.MessageBatch) (e writeMapsExec) {
	if w.filterMap != nil {
		e.filterMap = b.BloblangExecutor(w.filterMap)
	}
	if w.documentMap != nil {
		e.documentMap = b.BloblangExecutor(w.documentMap)
	}
	if w.hintMap != nil {
		e.hintMap = b.BloblangExecutor(w.hintMap)
	}
	e.upsert = w.upsert
	e.preserveBinary = w.preserveBinary
	return
}

func extJSONFromMap(i int, m *service.MessageBatchBloblangExecutor, preserveBinary bool) (any, error) {
	msg, err := m.Query(i)
	if err != nil {
		return nil, err
	}
	if msg == nil {
		return nil, nil
	}

	var valBytes []byte
	if preserveBinary && msg.HasStructured() {
		structured, err := msg.AsStructured()
		if err != nil {
			return nil, err
		}
		if wrapped, changed := wrapBinaryFields(structured); changed {
			valBytes, err = json.Marshal(wrapped)
			if err != nil {
				return nil, err
			}
		}
	}

	if valBytes == nil {
		valBytes, err = msg.AsBytes()
		if err != nil {
			return nil, err
		}
	}

	var ejsonVal any
	if err := bson.UnmarshalExtJSON(valBytes, true, &ejsonVal); err != nil {
		return nil, err
	}
	return ejsonVal, nil
}

func wrapBinaryFields(val any) (any, bool) {
	switch v := val.(type) {
	case []byte:
		if v == nil {
			return v, false
		}
		return map[string]any{
			"$binary": map[string]any{
				"base64":  base64.StdEncoding.EncodeToString(v),
				"subType": "00",
			},
		}, true
	case map[string]any:
		var cloned map[string]any
		for k, item := range v {
			wrapped, changed := wrapBinaryFields(item)
			if changed && cloned == nil {
				cloned = maps.Clone(v)
			}
			if cloned != nil {
				cloned[k] = wrapped
			}
		}
		if cloned != nil {
			return cloned, true
		}
		return v, false
	case []any:
		var cloned []any
		for i, item := range v {
			wrapped, changed := wrapBinaryFields(item)
			if changed && cloned == nil {
				cloned = slices.Clone(v)
			}
			if cloned != nil {
				cloned[i] = wrapped
			}
		}
		if cloned != nil {
			return cloned, true
		}
		return v, false
	default:
		return v, false
	}
}

func (w writeMapsExec) extractFromMessage(operation Operation, i int) (
	docJSON, filterJSON, hintJSON any, err error,
) {
	filterValWanted := operation.isFilterAllowed()
	documentValWanted := operation.isDocumentAllowed()

	if filterValWanted && w.filterMap != nil {
		if filterJSON, err = extJSONFromMap(i, w.filterMap, w.preserveBinary); err != nil {
			err = fmt.Errorf("executing filter_map: %v", err)
			return
		}
	}

	if documentValWanted && w.documentMap != nil {
		if docJSON, err = extJSONFromMap(i, w.documentMap, w.preserveBinary); err != nil {
			err = fmt.Errorf("executing document_map: %v", err)
			return
		}
	}

	if w.hintMap != nil {
		if hintJSON, err = extJSONFromMap(i, w.hintMap, w.preserveBinary); err != nil {
			return
		}
	}
	return
}

func mapExamples() []any {
	examples := []any{"root.a = this.foo\nroot.b = this.bar"}
	return examples
}
