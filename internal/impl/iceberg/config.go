// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"strconv"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/aws/config"
)

const (
	// Catalog fields
	ioFieldCatalog            = "catalog"
	ioFieldCatalogWarehouse   = "warehouse"
	ioFieldCatalogURL         = "url"
	ioFieldCatalogAuth        = "auth"
	ioFieldCatalogAuthOAuth2  = "oauth2"
	ioFieldCatalogAuthBearer  = "bearer"
	ioFieldCatalogAuthSigV4   = "aws_sigv4"
	ioFieldOAuth2ServerURI    = "server_uri"
	ioFieldOAuth2ClientID     = "client_id"
	ioFieldOAuth2ClientSecret = "client_secret"
	ioFieldOAuth2Scope        = "scope"
	ioFieldSigV4Region        = "region"
	ioFieldSigV4Service       = "service"
	ioFieldCatalogHeaders     = "headers"
	ioFieldCatalogTLSSkipVer  = "tls_skip_verify"

	// idempotencyHeaderReason is the error text for an idempotency header
	// in catalog.headers. Lint and parse errors share it, so they read the
	// same. See parseCatalogConfig for why the headers are not allowed.
	idempotencyHeaderReason = "is not allowed: the output sends the same key on every commit, so the catalog can drop later commits and the HTTP client can send a commit twice"

	// Table fields
	ioFieldNamespace            = "namespace"
	ioFieldTable                = "table"
	ioFieldCaseSensitiveColumns = "case_sensitive_columns"

	// Row-operation fields for row-level mutations (insert / upsert / delete).
	// `row_operation` is named to avoid colliding with Iceberg's snapshot-level
	// "operation" (append/replace/overwrite/delete); `identifier_fields` matches
	// the Iceberg spec's identifier-field-ids (primary-key columns).
	ioFieldRowOperation     = "row_operation"
	ioFieldIdentifierFields = "identifier_fields"
	ioFieldMergeStrategy    = "merge_strategy"

	// Storage fields - common
	ioFieldStorage = "storage"

	// S3 storage fields
	ioFieldStorageS3            = "aws_s3"
	ioFieldS3Bucket             = "bucket"
	ioFieldS3Region             = "region"
	ioFieldS3Endpoint           = "endpoint"
	ioFieldS3ForcePathStyleURLs = "force_path_style_urls"
	ioFieldS3Credentials        = "credentials"
	ioFieldS3CredID             = "id"
	ioFieldS3CredSecret         = "secret"
	ioFieldS3CredToken          = "token"

	// GCS storage fields
	ioFieldStorageGCS  = "gcp_cloud_storage"
	ioFieldGCSBucket   = "bucket"
	ioFieldGCSEndpoint = "endpoint"
	ioFieldGCSCredType = "credentials_type"
	ioFieldGCSKeyPath  = "credentials_file"
	ioFieldGCSJSONKey  = "credentials_json"

	// Azure storage fields
	ioFieldStorageAzure          = "azure_blob_storage"
	ioFieldAzureStorageAccount   = "storage_account"
	ioFieldAzureContainer        = "container"
	ioFieldAzureEndpoint         = "endpoint"
	ioFieldAzureSASToken         = "storage_sas_token"
	ioFieldAzureConnectionString = "storage_connection_string"
	ioFieldAzureAccessKey        = "storage_access_key"

	// Schema evolution fields
	ioFieldSchemaEvolution                      = "schema_evolution"
	ioFieldSchemaEvolutionEnabled               = "enabled"
	ioFieldSchemaEvolutionPartitionSpec         = "partition_spec"
	ioFieldSchemaEvolutionTableLoc              = "table_location"
	ioFieldSchemaEvolutionSchemaMetadata        = "schema_metadata"
	ioFieldSchemaEvolutionNewColumnTypeMapping  = "new_column_type_mapping"
	ioFieldSchemaEvolutionRequireSchemaMetadata = "require_schema_metadata"

	// Commit fields
	ioFieldCommit               = "commit"
	ioFieldManifestMergeEnabled = "manifest_merge_enabled"
	ioFieldMaxSnapshotAge       = "max_snapshot_age"
	ioFieldMaintenanceInterval  = "maintenance_interval"
	ioFieldMaxCommitRetries     = "max_retries"
	ioFieldCleanupOnFailure     = "cleanup_on_failure"

	// Performance fields
	ioFieldBatching    = "batching"
	ioFieldMaxInFlight = "max_in_flight"

	// Parquet writer fields
	ioFieldParquet               = "parquet"
	ioFieldParquetStringEncoding = "string_encoding"
	ioFieldParquetCompression    = "compression"

	// Table properties field
	ioFieldTableProperties = "table_properties"
)

// compressionDocs is the long-form documentation for data-file compression. It
// lives in the component description rather than only in the `compression`
// field because the interesting part is a three-way precedence rule plus an
// asymmetry between this output's two write paths, which reads poorly in a
// field table cell.
const compressionDocs = "\n" +
	"== Data file compression\n" +
	"\n" +
	"Compression of the parquet data files this output writes is resolved per table, in this order:\n" +
	"\n" +
	"1. `parquet.compression`, if you set it.\n" +
	"2. otherwise the table's own `write.parquet.compression-codec` property, if the table has one.\n" +
	"3. otherwise uncompressed.\n" +
	"\n" +
	"`parquet.compression` is optional rather than defaulted precisely so that step 2 is reachable: an unset field means \"whatever the table says\", which is not the same as explicitly choosing `uncompressed`.\n" +
	"\n" +
	"*Prefer the table property for compression settings whenever possible.* `parquet.compression` only applies to files this connector writes directly. The Iceberg library can perform additional writes, such as copy-on-write rewrites and equality-delete files, and these do not honour this field. They follow the table's `write.parquet.compression-codec` property instead, which defaults to `zstd`. Setting the table property is the only way to get one codec for every file in the table. To set it on the tables this output creates, use `table_properties`. Use this field when you cannot set table properties, for example on Databricks Unity Catalog.\n" +
	"\n" +
	"NOTE: The uncompressed default applies only to a table whose property is genuinely absent. A table created through the Iceberg library (which includes tables this output creates itself) comes back carrying `write.parquet.compression-codec: zstd`, set at creation, so an otherwise unconfigured pipeline writing to such a table produces `zstd` throughout rather than anything uncompressed. Either way a table may end up holding a mixture of codecs, which is legal and transparent: parquet records its codec per column chunk, readers handle mixed files, and changing compression never requires rewriting existing data.\n" +
	"\n" +
	"*Codec support.* `snappy`, `gzip` and `zstd` are read by every engine this output targets. Parquet permits others that are not offered here: the original `lz4` codec was ambiguously specified and readers disagree on what it means, `lz4_raw` is its unambiguous replacement but has younger and less universal reader support, and `brotli` and `lzo` are patchily supported. If the table property names one of those it is reported in the log and the files this output writes are uncompressed instead. That governs only those files; the Iceberg library does map those codecs, so if the intent is that nothing writes one, change the table property rather than relying on this.\n" +
	"\n" +
	"*Cost.* Negligible impact on write throughput; the size savings depend heavily on how compressible your data is.\n"

// rowOperationDocs is the long-form documentation for the row-level operation
// feature. It lives in the component description rather than inline in the
// `row_operation` / `identifier_fields` field descriptions because the field
// table on the docs site renders long, multi-paragraph cells poorly; those
// field descriptions stay short and link here via the `row-level-operations`
// anchor. Written as a double-quoted string so inline `code` spans can use
// literal backticks.
const rowOperationDocs = "\n" +
	"== Row-level operations\n" +
	"\n" +
	"By default this output is append-only: every message becomes a new row (`row_operation: insert`), and existing configurations are unaffected. Set `row_operation` to apply a per-message operation, with `identifier_fields` defining the row identity:\n" +
	"\n" +
	"* `insert`: append the row. This is an unconditional append: it is *not* keyed or de-duplicated.\n" +
	"* `upsert`: replace any existing rows matching `identifier_fields`, then append this row (equivalent to Iceberg's Flink UPSERT mode).\n" +
	"* `delete`: remove rows matching `identifier_fields`.\n" +
	"\n" +
	"`row_operation` supports interpolation, so the operation can be driven by the data itself (for example by mapping a change-data-capture stream's operation field), but no CDC-specific format is assumed (see the change-data-capture example below). It is named `row_operation` to distinguish it from Iceberg's snapshot-level operation.\n" +
	"\n" +
	"`upsert` and `delete` require `identifier_fields`. How those mutations are materialised on disk, and, critically, which query engines can then read the table, is controlled by `merge_strategy`. See <<merge-strategies,Merge strategies: merge-on-read vs copy-on-write>> below for the decision guide, support matrix, and maintenance guidance.\n" +
	"\n" +
	"*Identifier fields.* `identifier_fields` must reference existing table columns of a primitive, non-floating-point type. A static `upsert`/`delete` is validated at startup; an interpolated `row_operation` is validated per message at write time, so an empty `identifier_fields` is not caught until the first `upsert`/`delete` message arrives. Identifier columns of a temporal type (`timestamp`, `timestamptz`, `date`, `time`) are interpreted exactly like their data columns: time values and RFC 3339 strings are unambiguous, and a bare numeric epoch is interpreted using the batch's schema metadata when present, falling back to the same default units the insert path applies (the key is interpreted by the identical rules as the insert path, so it encodes what the insert stored whenever both batches carry the same unit declaration). Beware feeding numeric epochs *without* schema metadata in a unit other than that default: the key would silently match nothing; set `require_schema_metadata: true` to make an undeclared unit fail loudly instead, or convert to a timestamp upstream. If the table is partitioned, `merge-on-read` additionally requires every partition source column to be one of the `identifier_fields`, since equality deletes are partition-scoped; `copy-on-write` carries no such restriction (it rewrites whole files by filter and routes new rows by value, and can even move a key across partitions). See the support matrix for the merge-key types each strategy accepts.\n" +
	"\n" +
	"*Strict key and value typing.* Merge keys and row values on the `upsert`/`delete` paths are validated as strictly as the insert path has always been: a string-typed integer or boolean (for example `{\"id\": \"42\"}` into a `long` column, or `\"true\"` into a `boolean` column) previously worked by accident on the mutation paths and now fails the batch with an actionable error, matching the insert path's rejections. Convert such values upstream (for example with Bloblang's `.number()` or `.bool()`) if a source emits stringified scalars.\n" +
	"\n" +
	"Under `merge-on-read`, when this output auto-creates a table (via `schema_evolution`), the `identifier_fields` columns are created as *required* and registered as the table's Iceberg identifier-field-ids, so downstream engines and other writers see the primary key. A consequence is that a null or missing value in an identifier column is rejected on write, even for `insert`; identifier columns must therefore be present at creation: in the first message or declared via `schema_metadata`. Under `copy-on-write` the identifier fields are used only as the connector-side merge key and are *not* registered as identifier-field-ids, so auto-created columns are not forced required (this is also what lets engine-backed catalogs such as the Databricks Unity Catalog, which rejects identifier-field-ids at table creation, accept the `CREATE TABLE`). Pre-existing tables are never modified.\n" +
	"\n" +
	"*Batching and ordering.* Within a single batch the last `upsert`/`delete` per `identifier_fields` key wins. Each batch containing an `upsert`/`delete` is committed as its own snapshot (these commits are never coalesced, which is required for correctness), so a high-throughput mutation workload produces one snapshot per batch. Size batches accordingly. Set `commit.max_snapshot_age` so this output expires old snapshots itself, and run compaction to keep metadata manageable. Pure `insert`-only batches keep the original append fast path, which does coalesce commits.\n" +
	"\n" +
	"Ordering only holds *within* a batch. With more than one batch in flight, concurrent batches can commit out of order, so a stale `upsert` may overwrite a newer one for the same key. Set `max_in_flight: 1` for keyed (change-data-capture) workloads to preserve per-key order: this is enforced by config linting whenever `row_operation` is anything other than a static `insert`.\n" +
	"\n" +
	"[CAUTION]\n" +
	"====\n" +
	"`insert` is an unconditional append and is *not* keyed or de-duplicated. For keyed data (including change-data-capture), map create/read events to `upsert`, never `insert`: mixing `insert` with `upsert`/`delete` on the same key in one batch produces duplicate rows.\n" +
	"====\n" +
	"\n" +
	"[[merge-strategies]]\n" +
	"=== Merge strategies: merge-on-read vs copy-on-write\n" +
	"\n" +
	"`merge_strategy` controls how `upsert`/`delete` mutations are written, which sets both the write cost and, most importantly, which query engines can read the table.\n" +
	"\n" +
	"* `merge-on-read` (the default) writes Iceberg v2 equality-delete files and applies them at read time. Writes stay cheap and streaming-friendly, but only catalog-native / Flink-world engines (Apache Polaris, Flink, Trino, Spark) can read equality deletes. Engine-backed catalogs (Snowflake and the Databricks Unity Catalog) cannot. It requires table format version 2, so a version-1 table is automatically upgraded to version 2 on the first `upsert`/`delete`; *this upgrade is irreversible*.\n" +
	"* `copy-on-write` instead rewrites whole data files so the table only ever holds plain data files: no equality- or positional-delete files. Every engine that reads Iceberg data files can read the result: Snowflake and the Databricks Unity Catalog as well as Polaris, Flink and Trino. Because it writes only plain data files it works on version-1 or version-2 tables and never forces the irreversible v1->v2 upgrade.\n" +
	"\n" +
	"*Which to choose.*\n" +
	"\n" +
	"* Choose `merge-on-read` for streaming or high-throughput mutation into a lake read by Polaris, Flink, Trino or Spark, where write cost must stay low.\n" +
	"* Choose `copy-on-write` when the table must be correct on Snowflake or the Databricks Unity Catalog (or any engine that cannot read equality deletes), and the workload is batch or moderate-throughput so the write amplification is acceptable.\n" +
	"\n" +
	"*Copy-on-write support matrix.*\n" +
	"\n" +
	"* *Column types:* all flat primitives (`boolean`, `int`, `long`, `float`, `double`, `string`, `date`, `time`, `timestamp`, `timestamptz`, `decimal`, `uuid`, `binary`, `fixed`), and nested `struct`/`list`/`map` columns whose leaves are all supported primitives.\n" +
	"* *Merge-key (`identifier_fields`) types:* `int`, `long`, `string`, `date`, `time`, `timestamp`, `timestamptz` and `uuid`. `decimal` and `boolean` merge keys are *not* supported and error with a message pointing you at `merge-on-read` (an upstream limitation in the Iceberg library's overwrite filter; it cannot apply a `decimal` or `boolean` predicate when rewriting files); both are fine as non-key columns.\n" +
	"* *Partitioned tables:* supported, with no requirement that the partition columns be a subset of `identifier_fields`. A `copy-on-write` `upsert` can even move a key from one partition to another.\n" +
	"* *Table format:* version 1 or version 2, with no forced upgrade.\n" +
	"\n" +
	"*Write amplification and throughput.* `copy-on-write` rewrites every data file that contains a row for a touched key, so the cost of a batch depends on how many files its keys' rows are spread across, not on how many keys it touches: keys that cluster into a few files rewrite only those files, and even one key can rewrite many files if its rows (for example, duplicates from `insert`) are spread across them. Touching even a single key in a file rewrites that whole file, so a one-row change to a 512 MB file rewrites all 512 MB. To keep amplification low, sort the table by the identifier key so a batch's keys cluster into as few files as possible, and use large batches. This is a batch / moderate-throughput mode, not a streaming one.\n" +
	"\n" +
	"*Memory.* Under `copy-on-write` the whole new-row batch is materialised in memory as a single Arrow record while the batch commits, so a keyed batch's memory scales with its total row bytes. Size keyed batches to stay within the process memory budget rather than making them arbitrarily large.\n" +
	"\n" +
	"*Maintenance.* Because every mutating batch rewrites files and adds a snapshot, a high-churn `copy-on-write` workload accumulates data files and snapshots quickly. Set `commit.max_snapshot_age` so this output expires old snapshots itself. Run compaction (rewrite / bin-pack data files) and orphan-file removal regularly. Orphan-file removal matters specifically for commits that fail *ambiguously* (the catalog may or may not have recorded them): the connector deliberately never deletes those attempts' newly-written data files, because the commit may still land and reference them; they are left for orphan-file removal to reclaim. The connector's own best-effort cleanup covers only commits whose failure was a definitive catalog rejection (and superseded attempts of a retried success). Setting `commit.cleanup_on_failure` to `false` turns that connector-side cleanup off altogether, on every write path, which makes periodic orphan-file removal mandatory rather than merely advisable.\n" +
	"\n" +
	"*Commit retries.* Leave the standard Iceberg table property `commit.retry.num-retries` at its default `0` on tables this output writes to. The output's own commit retry (`commit.max_retries`) re-stages every attempt from a freshly reloaded table snapshot, which is safe under concurrent writers; the library-level replay a non-zero `commit.retry.num-retries` arms instead re-submits the original updates built against a now-stale snapshot, and under concurrent writers that replay can drop a peer commit's files from the table state. The output logs a warning when it finds the property armed on a table it writes to.\n" +
	"\n" +
	"*Copy-on-write limitations.*\n" +
	"\n" +
	"* A `decimal` merge key is not supported: use `merge-on-read` for a decimal key (a `decimal` non-key column is fine).\n" +
	"* Schema evolution covers new *top-level* columns only; new fields appearing inside an existing nested `struct`/`list`/`map` column are not auto-surfaced for evolution.\n" +
	"* It is a batch / moderate-throughput mode: expect heavy write amplification under scattered, high-frequency keyed mutations.\n" +
	"* Tables pinned to the legacy timestamp encoding whose schema contains a no-timezone `timestamp` column reject `upsert`/`delete`: see <<timestamp-encoding,Timestamp encoding on existing tables>> for why and for the migration path.\n" +
	"* A table whose `write.delete.mode` property is *explicitly* set to `merge-on-read` (for example by a Spark `TBLPROPERTIES` clause) rejects `copy-on-write` mutations with an actionable error: the connector will not silently override a table-level setting other engines read, and honouring it would produce the delete files this strategy exists to avoid. Unset the property, set it to `copy-on-write`, or use `merge_strategy: merge-on-read`. (Previous releases silently overrode the property.)\n" +
	"\n" +
	"[[timestamp-encoding]]\n" +
	"=== Timestamp encoding on existing tables\n" +
	"\n" +
	"Older versions of this output annotated no-timezone `timestamp` columns in the parquet files they wrote with `isAdjustedToUTC=true`: the annotation the Iceberg spec reserves for `timestamptz`. The stored microsecond instants are correct, and appends and most readers are unaffected, but the annotation makes some readers treat the column as UTC-adjusted, and it prevents `copy-on-write` from rewriting those files (the file's annotation reads back as `timestamptz`, which cannot be written into a `timestamp` column). Current versions write the spec-correct `isAdjustedToUTC=false`.\n" +
	"\n" +
	"To guarantee an existing table never ends up with a mix of the two annotations, the encoding is pinned *per table* via the table property `redpanda-connect.timestamp-encoding` (`spec` or `legacy`):\n" +
	"\n" +
	"* Tables created by this output carry `redpanda-connect.timestamp-encoding: spec` from creation.\n" +
	"* For an existing table without the property, the output resolves the encoding automatically on first contact and stamps the result onto the table: if the schema has no no-timezone `timestamp` column, or the table has no data files, it resolves `spec`; otherwise the output inspects one data file's parquet footer and adopts whatever that file already contains (`legacy` for `isAdjustedToUTC=true`). A table that cannot be probed fails the write rather than risk mixing annotations, whether because a footer is unreadable, or because the first 1000 parquet data files probed (in manifest order) carry no no-timezone `timestamp` column at all (possible when the column was added by later schema evolution on a large table); in the latter case the error names the fix: set the property on the table explicitly and the probe never runs. The stamp itself is a `SetProperties` catalog commit, so the principal this output authenticates as needs permission to write table properties in addition to writing data; a principal without it turns a previously-healthy insert pipeline into a hard failure on first contact after upgrading, until the permission is granted or the property is set out-of-band. On a catalog that forbids *all* custom table properties, the set-it-explicitly escape hatch is unavailable by the same rule (the `redpanda-connect.` prefix carries connector semantics and is never silently stripped), so such writes fail loudly rather than risk mixing annotations.\n" +
	"* Once stamped, the property is authoritative and the probe never runs again. An unrecognised property value is a hard error.\n" +
	"\n" +
	"A table pinned `legacy` keeps receiving the legacy annotation on every new file, byte-identical to what previous releases wrote, so appends and `merge-on-read` continue working unchanged forever. The one restriction is mutating `copy-on-write` (`upsert`/`delete`): it must rewrite existing files, which the legacy annotation prevents, so such writes fail upfront with an actionable error (pure `insert` batches still work). To migrate a legacy table to the spec encoding: rewrite/compact the table's data files with an engine that writes the spec annotation (for example, Spark's `rewrite_data_files`), then set the table property `redpanda-connect.timestamp-encoding` to `spec`, keeping any running instances of this output that write to the table stopped (or restarting them) around the migration: a live writer only re-reads the property when its writer is recreated. A table whose existing files already mix both annotations (for example one written to by several engines or connector versions over time) can be pinned either way by the probe, depending on which file it happens to read first, and a `copy-on-write` mutation on such a table may then fail mid-rewrite with the underlying library's type-promotion error rather than the upfront migration message: compact or rewrite such a table to a single encoding before mutating it. Alternatively, keep the table on `merge-on-read`.\n"

// deprecatedBucketField is the bucket field of the aws_s3 and
// gcp_cloud_storage storage blocks. The table location (from the catalog
// warehouse or schema_evolution.table_location) decides where files go, so
// the field has no effect. It stays as a deprecated field so that old configs
// still parse.
func deprecatedBucketField(name string) *service.ConfigField {
	return service.NewStringField(name).
		Description("This field has no effect. The table location decides where data files are written.").
		Optional().
		Deprecated()
}

// icebergOutputConfig returns the configuration spec for the Iceberg output.
func icebergOutputConfig() *service.ConfigSpec {
	return service.NewConfigSpec().
		Stable().
		Categories("Services").
		Version("4.82.0").
		Summary("Writes data to Apache Iceberg tables using the REST catalog API.").
		Description(`
This output supports:

* Multiple storage backends (S3, GCS, Azure)
* Automatic table creation with schema detection
* Partition transforms (year, month, day, hour, bucket, truncate)
* Schema evolution (automatic column addition)
* Transaction retry logic for concurrent writes

This output is designed to work with REST catalog implementations like Apache Polaris, AWS Glue Data Catalog, and the Databricks Unity Catalog.

Tables are written using version 2 of the Iceberg specification. A pre-existing version 1 table is upgraded to version 2 automatically on first write, irreversibly, unless `+"`merge_strategy`"+` is `+"`copy-on-write`"+`, which only ever writes plain data files and therefore works on version 1 or version 2 tables without forcing the upgrade (see <<merge-strategies,Merge strategies>>).

[[catalog-integration]]
== Catalog integration

=== Apache Polaris

To use with https://polaris.apache.org[Apache Polaris^]:

* Set `+"`catalog.url`"+` to the Polaris REST endpoint (for example, `+"`http://localhost:8181/api/catalog`"+`).
* Set `+"`catalog.warehouse`"+` to the catalog name configured in Polaris.
* Configure `+"`catalog.auth.oauth2`"+` with client credentials granted access to the catalog.

=== AWS Glue Data Catalog

To use with AWS Glue Data Catalog:

* Set `+"`catalog.url`"+` to `+"`https://glue.<region>.amazonaws.com/iceberg`"+` (the REST client appends the API version automatically).
* Set `+"`catalog.warehouse`"+` to your AWS account ID (the Glue catalog identifier).
* Set `+"`schema_evolution.table_location`"+` to an S3 prefix (for example, `+"`s3://my-bucket/`"+`; a trailing slash is optional) since Glue does not automatically assign table locations.
* Configure `+"`catalog.auth.aws_sigv4`"+` with the appropriate region and set `+"`service`"+` to `+"`glue`"+`.
* Configure `+"`storage.aws_s3`"+` with the same region.

When the Glue snapshot retention optimizer is enabled on a table, let it own snapshot expiry and leave `+"`commit.max_snapshot_age`"+` unset. The optimizer deletes the files of the snapshots it expires. Expiry from this output would remove the snapshots first and leave their files as orphans.

=== Databricks Unity Catalog

Unity Catalog manages snapshot expiry itself and does not let external Iceberg clients expire snapshots. Leave `+"`commit.max_snapshot_age`"+` unset, or every maintenance pass logs a rejected attempt. Use `+"`merge_strategy: copy-on-write`"+` so Databricks can read the table (see <<merge-strategies,Merge strategies>>).

=== Amazon S3 Tables

S3 Tables manages snapshots itself and its Iceberg REST endpoint supports only standard table metadata operations. Leave `+"`commit.max_snapshot_age`"+` unset, or every maintenance pass logs a rejected attempt.

[[storage-overview]]
== Storage

=== Azure Blob Storage (ADLS Gen2)

To use with Azure Data Lake Storage Gen2:

* Configure `+"`storage.azure_blob_storage`"+` with your storage account name and container.
* Authenticate using one of: `+"`storage_access_key`"+` (shared key), `+"`storage_sas_token`"+`, or `+"`storage_connection_string`"+`.
* The storage account must have hierarchical namespace (HNS) enabled for ADLS Gen2 compatibility.

== Type mapping

Values are mapped from Bloblang types to Iceberg types as follows:

[%header,format=dsv]
|===
Bloblang type:Iceberg type
string:string
bytes:binary
bool:boolean
number:double
timestamp:timestamp (with timezone)
object:struct
array:list
|===

`+rowOperationDocs+compressionDocs+service.OutputPerformanceDocs(true, true)).
		Fields(
			// Catalog configuration
			service.NewObjectField(ioFieldCatalog,
				service.NewStringField(ioFieldCatalogURL).
					Description("The REST catalog endpoint URL.").
					Example("http://localhost:8181/api/catalog").
					Example("https://polaris.example.com/api/catalog").
					Example("https://glue.us-east-1.amazonaws.com/iceberg"),
				service.NewStringField(ioFieldCatalogWarehouse).
					Description("The REST catalog warehouse.").
					Optional().
					Example("redpanda-catalog"),
				service.NewObjectField(ioFieldCatalogAuth,
					service.NewObjectField(ioFieldCatalogAuthOAuth2,
						service.NewStringField(ioFieldOAuth2ServerURI).
							Description("OAuth2 token endpoint URI.").
							Default("/v1/oauth/tokens"),
						service.NewStringField(ioFieldOAuth2ClientID).
							Description("OAuth2 client identifier."),
						service.NewStringField(ioFieldOAuth2ClientSecret).
							Description("OAuth2 client secret.").
							Secret(),
						service.NewStringField(ioFieldOAuth2Scope).
							Description("OAuth2 scope to request.").
							Optional(),
					).Description("OAuth2 authentication configuration.").
						Optional(),
					service.NewStringField(ioFieldCatalogAuthBearer).
						Description("Static bearer token for authentication. For testing only, not recommended for production.").
						Optional().
						Secret(),
					service.NewObjectField(ioFieldCatalogAuthSigV4,
						// region shipped with the output in 4.82.0, and the other
						// session fields in 4.84.0.
						append(config.SessionFieldsWithVersions(map[string]string{
							"endpoint": "4.84.0", "tcp": "4.84.0", "credentials": "4.84.0",
						}),
							service.NewStringField(ioFieldSigV4Service).
								Description("AWS service name for SigV4 signing.").
								Advanced().
								Optional())...,
					).Description("AWS SigV4 authentication (for AWS Glue Data Catalog or API Gateway).").
						Optional(),
				).Description("Authentication configuration for the REST catalog. Only one authentication method can be active at a time.").
					Optional(),
				service.NewStringMapField(ioFieldCatalogHeaders).
					Description("Custom HTTP headers to include in all requests to the catalog. The output sends each header with the same value on every request, so the headers `Idempotency-Key` and `X-Idempotency-Key` are not allowed. A catalog that supports idempotency keys returns the result of the first commit for each later commit with the same key, and does not apply the later commits. Also, with either header the HTTP client can send a commit request again after the catalog already applied it. The output then reads that commit as failed.").
					Example(map[string]string{"X-Api-Key": "your-api-key"}).
					Optional().
					Advanced(),
				service.NewBoolField(ioFieldCatalogTLSSkipVer).
					Description("Skip TLS certificate verification. Not recommended for production.").
					Default(false).
					Advanced(),
			).Description("REST catalog configuration.").
				LintRule(`root = this.`+ioFieldCatalogHeaders+`.or({}).keys().catch([]).filter(k -> ["idempotency-key", "x-idempotency-key"].contains(k.lowercase())).map_each(k -> "header " + k + `+strconv.Quote(" "+idempotencyHeaderReason)+`)`),

			// Table identification
			service.NewInterpolatedStringField(ioFieldNamespace).
				Description("The Iceberg namespace for the table, dot delimiters are split as nested namespaces.").
				Example("analytics.events").
				Example("production"),

			service.NewInterpolatedStringField(ioFieldTable).
				Description("The destination Iceberg table name.").
				Example("user_events").
				Example(`events_${!meta("topic")}`),

			service.NewBoolField(ioFieldCaseSensitiveColumns).
				Description("Controls how message field names are matched against table column names, and how column references in the partition spec are resolved. When `true` (the default), names must match exactly. When `false`, matching is case-insensitive; set this when your downstream catalog or query engine treats column names as case-insensitive (the iceberg specification's recommended convention) so that, for example, a message keyed `\"COLUMN\"` lands in an existing `column` rather than triggering schema evolution. Ambiguous case-only duplicates in the input are rejected.").Version("4.89.3").
				ShortDescription("Whether message field names must match table column names exactly.").
				Default(true).
				Advanced(),

			// Row-level operation mapping (insert / upsert / delete).
			service.NewInterpolatedStringField(ioFieldRowOperation).
				Description(`The row-level operation to apply for each message: `+"`"+`insert`+"`"+` (append), `+"`"+`upsert`+"`"+` (replace rows matching `+"`"+`identifier_fields`+"`"+`, then append), or `+"`"+`delete`+"`"+` (remove rows matching `+"`"+`identifier_fields`+"`"+`). Supports interpolation so the operation can be driven by the data, such as a change-data-capture stream's operation field. Defaults to `+"`"+`insert`+"`"+`, preserving the original append-only behavior.

See the Row-level operations section above for the full semantics, the format-version-2 upgrade, batching behavior, and important caveats.`).Version("4.99.0").
				ShortDescription("The row-level operation per message: insert, upsert or delete.").
				Example("insert").
				Example(`${! metadata("op") }`).
				Example(`${! if this.op == "d" { "delete" } else { "upsert" } }`).
				Default("insert").
				Advanced(),

			service.NewStringListField(ioFieldIdentifierFields).
				Description(`The columns forming the row identity (the Iceberg identifier fields, or equality-delete key) used by `+"`"+`upsert`+"`"+` and `+"`"+`delete`+"`"+`. Required when `+"`"+`row_operation`+"`"+` can evaluate to `+"`"+`upsert`+"`"+` or `+"`"+`delete`+"`"+`, and must reference existing table columns of a primitive, non-floating-point type.

See the Row-level operations section above for the full constraints, including the temporal-type and partitioning rules and when the requirement is enforced.`).Version("4.99.0").
				ShortDescription("Columns forming the row identity, used by upsert and delete. Required when either can be evaluated.").
				Example([]string{"id"}).
				Example([]string{"tenant_id", "user_id"}).
				Default([]string{}).
				Advanced(),

			service.NewStringEnumField(ioFieldMergeStrategy, string(mergeStrategyMOR), string(mergeStrategyCOW)).
				Description("How `upsert` and `delete` are materialised on disk.\n\n* `merge-on-read` (the default) writes Iceberg v2 equality-delete files. Deletes are applied at read time, so writes stay cheap and streaming-friendly, but only catalog-native / Flink-world engines can read the result. Engine-backed catalogs such as Snowflake and the Databricks Unity Catalog cannot read equality deletes.\n* `copy-on-write` rewrites whole data files so the table only ever contains plain data files (no delete files), which every engine can read, including Snowflake and Databricks Unity Catalog. It works on version-1 or version-2 tables and never forces the irreversible v1->v2 upgrade. The trade-off is heavy write amplification: each mutating batch rewrites every data file that contains a touched key, so it is a batch / moderate-throughput mode. Sort the table by the identifier key and use large batches so each rewrite touches as few files as possible.\n\nSee the <<merge-strategies,Merge strategies>> section above for the full decision guide, copy-on-write support matrix (column and merge-key types, partitioning, table format), and maintenance guidance.").Version("4.105.0").
				ShortDescription("How upsert and delete are materialised: merge-on-read (equality deletes) or copy-on-write (plain data files every engine can read).").
				Default(string(mergeStrategyMOR)).
				Advanced(),

			// Storage configuration - at most one of s3, gcs, or azure
			service.NewObjectField(ioFieldStorage,
				// S3 storage configuration
				service.NewObjectField(ioFieldStorageS3,
					deprecatedBucketField(ioFieldS3Bucket),
					service.NewStringField(ioFieldS3Region).
						Description("The AWS region.").
						Optional().
						Example("us-west-2"),
					service.NewStringField(ioFieldS3Endpoint).
						Description("Custom endpoint for S3-compatible storage (for example, MinIO).").
						Optional().
						Example("http://localhost:9000"),
					// Optional, not Default(false). A default makes benthos
					// fill in aws_s3 for every config, and parseStorageProps
					// then picks S3 for GCS and Azure configs too.
					// parseS3Props reads an absent value as false.
					service.NewBoolField(ioFieldS3ForcePathStyleURLs).
						Description("Forces the client API to use path style URLs, which is often required when connecting to custom endpoints. Defaults to `false`.").
						Optional().
						Advanced(),
					service.NewObjectField(ioFieldS3Credentials,
						service.NewStringField(ioFieldS3CredID).
							Description("The AWS access key ID.").
							Optional(),
						service.NewStringField(ioFieldS3CredSecret).
							Description("The AWS secret access key.").
							Optional().Secret(),
						service.NewStringField(ioFieldS3CredToken).
							Description("The AWS session token, required when using short term credentials.").
							Optional(),
					).Description("Static AWS credentials for S3 access. When not specified, credentials are loaded from the default AWS credential chain.").
						Advanced().
						Optional(),
				).Description("S3 storage configuration.").
					Optional(),

				// GCS storage configuration
				service.NewObjectField(ioFieldStorageGCS,
					deprecatedBucketField(ioFieldGCSBucket),
					service.NewStringField(ioFieldGCSEndpoint).
						Description("Custom endpoint for GCS-compatible storage.").
						Optional().
						Advanced(),
					service.NewStringField(ioFieldGCSCredType).
						Description("The type of credentials to use. Valid values: `service_account`, `authorized_user`, `impersonated_service_account`, `external_account`.").
						ShortDescription("The type of credentials to use: service_account, authorized_user, impersonated_service_account or external_account.").
						Optional().
						Example("service_account"),
					service.NewStringField(ioFieldGCSKeyPath).
						Description("Path to a GCP credentials JSON file.").
						Optional(),
					service.NewStringField(ioFieldGCSJSONKey).
						Description("GCP credentials JSON content. Use this or `credentials_file`, not both.").
						ShortDescription("GCP credentials JSON content. Use this or credentials_file, not both.").
						Optional().
						Secret(),
				).Description("Google Cloud Storage configuration.").
					Optional(),

				// Azure storage configuration
				service.NewObjectField(ioFieldStorageAzure,
					service.NewStringField(ioFieldAzureStorageAccount).
						Description("The Azure storage account name.").
						Example("mystorageaccount"),
					service.NewStringField(ioFieldAzureContainer).
						Description("The Azure blob container name.").
						Example("iceberg-data"),
					service.NewStringField(ioFieldAzureEndpoint).
						Description("Custom endpoint for Azure-compatible storage.").
						Optional().
						Advanced(),
					service.NewStringField(ioFieldAzureSASToken).
						Description("SAS token for authentication. Prefix with the container name followed by a dot if container-specific.").
						Optional().
						Secret(),
					service.NewStringField(ioFieldAzureConnectionString).
						Description("Azure storage connection string. Use this or other auth methods, not both.").
						Optional().
						Secret(),
					service.NewStringField(ioFieldAzureAccessKey).
						Description("Azure storage access key for shared key authentication.").
						Optional().
						Secret(),
				).Description("Azure Blob Storage (ADLS Gen2) configuration.").
					Optional(),
			).Description("Storage backend configuration for data files. It accepts at most one of `aws_s3`, `gcp_cloud_storage`, or `azure_blob_storage`. Without a block, the output uses the storage settings that the catalog returns, for example vended credentials. For other settings, it uses the default credentials of the cloud that the table location names (AWS default credential chain, Google Application Default Credentials, or Azure `DefaultAzureCredential`).").
				ShortDescription("Storage backend for data files. At most one of aws_s3, gcp_cloud_storage or azure_blob_storage.").
				// parseStorageProps reads only the first block it finds, so a second
				// block would be ignored silently. Before the rule runs, benthos adds
				// the defaults of blocks the user did not write. No field in a block
				// has a default, so benthos adds no block and the rule sees only the
				// blocks the user wrote. If such a field gets a default, this rule
				// rejects every single-block config.
				LintRule(`root = if [this.aws_s3, this.gcp_cloud_storage, this.azure_blob_storage].filter(b -> b != null).length() > 1 {
  [ "specify at most one of aws_s3, gcp_cloud_storage or azure_blob_storage" ]
}`),

			// Schema evolution
			service.NewObjectField(ioFieldSchemaEvolution,
				service.NewBoolField(ioFieldSchemaEvolutionEnabled).
					Description("Enable automatic schema evolution. When enabled, new columns will be automatically added to the table.").
					Default(false),
				service.NewInterpolatedStringField(ioFieldSchemaEvolutionPartitionSpec).
					Description("A Bloblang expression to evaluate when a new table is created to determine the table's partition spec. It is evaluated against the first message of the batch that creates the table. The result of the mapping should be an Iceberg partition spec in the same string format as the xref:streaming:manage:iceberg/iceberg-performance-tuning.adoc#use-custom-partitioning[Redpanda Streaming topic property].").
					ShortDescription("A Bloblang expression evaluated on table creation to determine the table's Iceberg partition spec.").
					Example(`(col1)`).
					Example(`(nested.col)`).
					Example(`(year(my_ts_col))`).
					Example(`(year(my_ts_col), col2)`).
					Example(`(hour(my_ts_col), truncate(42, col2))`).
					Example(`(day(my_ts_col), bucket(4, nested.col))`).
					Example("(day(my_ts_col), void(`non.nested column.with.dots`), identity(nested.column))").
					Default("()"),
				service.NewInterpolatedStringField(ioFieldSchemaEvolutionTableLoc).
					Description("A prefix used as the location for new tables, for catalogs that do not assign one. Table locations are `<prefix>/<namespace>/<table>`, and a trailing slash on the prefix is optional. Interpolation functions are resolved one time, against the first message of the batch that creates the table. An existing table keeps its location. Make the prefix depend only on values that also set `namespace` and `table`, so that all messages of a table resolve to the same prefix. A missing metadata key resolves to `null`, so use `.not_null()` or `.or(\"default\")`. An empty prefix leaves the location to the catalog. The output logs a warning when interpolation functions resolve to an empty prefix. The output does not create a table if the writer would change its location when it builds data file paths. A space or a non-ASCII character in the location causes this. Such a table would be split across two paths.").
					ShortDescription("A location prefix for new tables, for catalogs that do not assign one.").
					Example("s3://my-iceberg-bucket/").
					Example(`s3://my-iceberg-bucket/${! meta("tenant").not_null() }/`).
					Optional(),
				service.NewStringField(ioFieldSchemaEvolutionSchemaMetadata).
					Description("The name of a message metadata field containing a schema definition. When set, the schema is used to determine column types during schema evolution and table creation instead of inferring types from values. The schema must be in the standard common schema format (the same format used by the `parquet_encode` processor's `schema_metadata` field). For batches of messages, the first message's schema is used. Record presence drives schema shape: fields declared in the schema metadata that are absent from the record are not added to the table, while the metadata controls column ordering, naming, and types for fields that are present. In case-insensitive mode, top-level column names use the metadata's casing; record keys are matched by case-folding and the metadata's name is what lands in the table.").Version("4.85.0").
					ShortDescription("A message metadata field containing a schema definition, used to determine column types instead of inferring them.").
					Default("").
					Optional().
					Advanced(),
				service.NewBloblangField(ioFieldSchemaEvolutionNewColumnTypeMapping).
					Description("An optional Bloblang mapping to customize column types during schema evolution. This mapping is executed for each new column and can override the inferred or schema-metadata-derived type. The mapping receives an object with fields `name` (column name), `path` (dot-separated path), `value` (sample value), `inferred_type` (the type that would be used without this mapping), `message` (the full message body), `namespace`, and `table`. It must return a string with a valid Iceberg type name: `boolean`, `int`, `long`, `float`, `double`, `string`, `binary`, `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `decimal(p,s)`, or `fixed[n]`.").Version("4.85.0").
					ShortDescription("An optional Bloblang mapping customising column types during schema evolution.").
					Optional().
					Advanced(),
				service.NewBoolField(ioFieldSchemaEvolutionRequireSchemaMetadata).
					Description("When `true`, writing a numeric value into a `timestamp`, `timestamptz`, `date`, or `time` column without `schema_metadata` registered for that column is a hard error. The default `false` permits a fallback path that interprets bare numeric timestamps as Unix seconds and bare numeric times as already-microseconds; convenient, but silently wrong if upstream produced milliseconds. Enable this when you cannot guarantee the upstream attaches schema metadata and want to fail loudly rather than corrupt dates by ~50,000 years. No effect on time-typed columns receiving `time.Time`/`time.Duration` Go values, which carry their own unit unambiguously, and no effect on non-time columns. Requires `schema_metadata` to be set.").Version("4.94.0").
					ShortDescription("Treat a numeric value written to a temporal column without registered schema_metadata as a hard error.").
					Default(false).
					Advanced(),
			).Description("Schema evolution configuration.").
				Optional().
				Advanced(),

			// Commit behavior
			service.NewObjectField(ioFieldCommit,
				service.NewBoolField(ioFieldManifestMergeEnabled).
					Description("Merge small manifest files during commits to reduce metadata overhead. This is applied through the standard Iceberg table property `commit.manifest-merge.enabled`. Before version 4.119.0 this field had no effect. Merging applies to append commits. Merge-on-read and copy-on-write commits write one manifest per commit regardless in this version. The property still governs other engines that write the table.\n\nWhen this field is `true`, a table that does not yet carry that property is stamped with `true` after the output's first commit to it. When this field is `false` nothing is written. A table without the property does not merge under iceberg-go or PyIceberg, which default it to `false`. Java Iceberg (Spark, Flink, Trino) defaults it to `true` and merges regardless, so stamping `true` changes nothing for those engines. A table that already carries the property (for example one created by Spark) keeps its existing value, regardless of what this field says. When this field is `true` and the table's property says `false`, that is logged once. To change the behavior of an existing table, change the property on the table. Other iceberg-go and PyIceberg writers on the same table read the stamped property too, and it stays on the table after this output stops writing to it. Leave this field at `false` for shared tables where that is unwanted.\n\nMerging starts after a table has accumulated `commit.manifest.min-count-to-merge` manifests (Iceberg default 100). A high-frequency append workload therefore keeps a bounded number of manifests, at the cost of some manifest rewriting per commit.\n\nThe property is set in its own commit after a data commit lands, at most once every `maintenance_interval` per table. The first commit to a new table is therefore not merged. Data commits never carry it. That one data commit per interval waits for the extra round trip. A catalog that names the key as prohibited in its rejection is sent the property once and never again. A catalog that rejects it without naming the key sees one failed attempt per interval. Either way the table keeps one manifest per commit. Failed attempts are logged and counted in `iceberg_table_maintenance_failures_total{operation=\"set_manifest_merge_property\"}`.").
					ShortDescription("When enabled, merge small manifest files during commits by setting the table property commit.manifest-merge.enabled on tables that lack it.").
					Default(false),
				service.NewDurationField(ioFieldMaxSnapshotAge).
					Description("Snapshots older than this are expired from the table metadata. Zero, the default, keeps every snapshot, so expiry is opt-in. Before version 4.119.0 this field had no effect and a pipeline that set it kept every snapshot regardless. From 4.119.0 a set age takes effect from the first commit after upgrade. Time-travel queries to snapshots older than this age stop working for every engine that reads the table. An incremental reader whose checkpoint refers to an expired snapshot cannot resume from it.\n\nA streaming pipeline commits small batches often, so a table this output writes to gains snapshots quickly, and its metadata file grows with them. Expiring old snapshots is part of regular table maintenance. If something else already does it for the table (for example the catalog's own maintenance, or a scheduled Spark or Athena job), leave this field at zero. The <<catalog-integration,Catalog integration>> section lists the catalogs that expire snapshots themselves. Otherwise, set an age so this output does it. Without expiry, some catalogs start to reject every commit once the metadata reaches a size limit. If a table already reaches such a limit, set an age shorter than the age of its oldest snapshots. The next rejected commit then triggers an expiry, and the retried batch lands. Some catalogs cannot load a table whose metadata is already over the limit. Expire the snapshots of such a table with another tool first.\n\nExpiry runs as its own commit, at most once every `maintenance_interval` per table. It runs after a data commit lands, or after the catalog rejects one as a bad request (for example because the metadata reached the catalog's size limit). The first commit after startup runs a pass straight away. Data commits never carry it. That one data commit per interval waits for the extra round trip, and for the retries if the expiry commit conflicts with another writer. The expiry commit asserts the position of every ref on the table. Where another writer moves branches or tags concurrently it can conflict, and is attempted up to `max_retries` times before waiting for the next interval. A failed expiry commit is logged and retried at the next interval. Failures are counted in `iceberg_table_maintenance_failures_total{operation=\"expire_snapshots\"}`. The `iceberg_retained_snapshots{table=\"<namespace.table>\"}` gauge reports each table's snapshot count after each pass, one series per table this output writes, so growth can be alerted on before a catalog limit is reached.\n\nSome catalogs do not let external clients expire snapshots. On those, a set age makes every pass log a rejected attempt. Expiry does not run on a table with `gc.enabled=false`. Each pass fails and logs a warning, and data commits continue.\n\nThe current snapshot is always retained. Like Iceberg's `expire_snapshots` procedure, the expiry is table-wide. Other branches are expired by their own retention properties where set, and by this age otherwise. A tag or branch whose own `max-ref-age-ms` has elapsed is removed. A ref that pins a snapshot keeps it. A table that already carries the `history.expire.max-snapshot-age-ms` property (for example one created by Spark) keeps that retention instead of this age, and the mismatch is logged once.\n\nExpiry removes the snapshots from metadata only. The data, manifest and manifest-list files that only they referenced stay on storage. Iceberg orphan-file maintenance (for example `remove_orphan_files`) reclaims them.\n\nZero skips expiry entirely, also on tables with their own retention property. Values between zero and one minute are rejected at startup. With several writers, a short age lets another writer expire a snapshot this output has not yet confirmed landed. The rows would then be written again.").
					ShortDescription("Expire snapshots older than this in a maintenance commit after a data commit lands or is rejected as a bad request.").
					Default("0s").
					// Below a minute, another writer's expiry can remove a snapshot
					// this output has not yet confirmed landed (an ambiguous commit
					// is confirmed by finding its token on reload), and the rows
					// would be written again.
					LintRule(`root = if this.parse_duration().catch(0) != 0 && this.parse_duration().catch(0) < `+strconv.FormatInt(int64(minSnapshotAge), 10)+` { [ "`+ioFieldMaxSnapshotAge+` must be zero or at least 1m" ] }`),
				service.NewDurationField(ioFieldMaintenanceInterval).
					Description("How often the table-maintenance pass may run per table. The pass runs after a data commit lands, or after the catalog rejects one as a bad request (see `max_snapshot_age`). It makes one commit per maintenance operation. It covers the keys of `table_properties` that a table does not have, snapshot expiry (`max_snapshot_age`) and the `commit.manifest-merge.enabled` table property (`manifest_merge_enabled`). The data commit that falls due for a pass waits for each operation's extra round trip, and for the retries if a maintenance commit conflicts with another writer. A pass with nothing to do makes no catalog call. A shorter interval expires snapshots sooner on a table with a high commit rate. A longer one reduces the extra round trips, and the conflicts on a table with several writers. The value must be a positive duration.").
					ShortDescription("How often the table-maintenance pass may run per table, as a commit per operation after a data commit lands or is rejected as a bad request.").
					Default("10m").
					Version("4.119.0").
					Advanced().
					LintRule(`root = if this.parse_duration().catch(0) <= 0 { [ "`+ioFieldMaintenanceInterval+` must be a positive duration" ] }`),
				service.NewIntField(ioFieldMaxCommitRetries).
					Description("Maximum number of times to retry a failed transaction commit.").
					Default(3).
					// A commit needs at least one attempt: the retry loop runs
					// `max_retries` times, so 0 or a negative value would never
					// attempt the commit at all. Require >= 1.
					LintRule(`root = if this < 1 { [ "max_retries must be at least 1" ] }`),
				service.NewBoolField(ioFieldCleanupOnFailure).
					Description("Whether to remove the files a failed commit had already written. A commit's data files (and, under `merge-on-read`, its equality-delete files) are written to storage before the catalog commit, so a failed commit leaves them referenced by no snapshot; the default `true` removes them best-effort to limit orphaned objects. The same sweep reclaims the superseded files of earlier attempts when a `copy-on-write` commit succeeds on retry (each attempt re-stages fresh rewrites). This applies to every write path: append, `merge-on-read`, and `copy-on-write`.\n\nCleanup is already skipped automatically whenever a commit's outcome is ambiguous, since such a commit may still land server-side, and deleting files a landed snapshot references would corrupt the table. Those leftovers are always deferred to table maintenance regardless of this setting.\n\nSetting this to `false` disables cleanup entirely, as a safety valve: writes then never delete anything, and every failed commit leaves its files orphaned in storage for Iceberg orphan-file maintenance (`remove_orphan_files`) to reclaim. See the <<merge-strategies,Merge strategies>> section above for that maintenance guidance.").Version("4.105.0").
					ShortDescription("Remove the files a failed commit had already written, and a retried commit's superseded earlier attempts. Disabling it leaves them orphaned for table maintenance to reclaim.").
					Default(true).
					Advanced(),
			).Description("Commit behavior configuration.").
				Advanced().
				Optional(),

			// Parquet writer configuration
			service.NewObjectField(ioFieldParquet,
				service.NewStringEnumField(ioFieldParquetStringEncoding, "plain", "delta_length_byte_array").
					Description("The encoding to use for string and binary columns. Use `plain` for compatibility with readers that do not support `DELTA_LENGTH_BYTE_ARRAY` encoding, such as AWS Redshift Spectrum.").
					ShortDescription("Encoding for string and binary columns. Use plain for readers lacking DELTA_LENGTH_BYTE_ARRAY.").
					Default("delta_length_byte_array"),
				service.NewStringEnumField(ioFieldParquetCompression,
					"uncompressed", "snappy", "gzip", "zstd").
					Description("The compression codec for data files this output writes. **Optional on purpose**: when it is not set, the codec is taken from the table's own `write.parquet.compression-codec` property, and when that is absent too, data files are written uncompressed.\n\nSetting the table property rather than this field is usually the better choice, because the property is also honoured by the copy-on-write rewrite path (which writes its files inside the Iceberg library, out of reach of this field). The property is what gets every file in the table onto one codec, whereas this field governs only the data files this output writes itself: appends and merge-on-read data files, not copy-on-write rewrites or equality-delete files. `table_properties` sets the property on the tables this output creates, and on existing tables that do not have it. Use this field when the property cannot be set, for example on catalogs that reject client-set table properties.\n\nIf you rely on the table property instead, use a lower-case codec name: this field accepts any casing, but the Iceberg library's own property lookup is lower-case only and silently falls back to uncompressed for anything else. A property of `ZSTD` would give you compressed appends and uncompressed copy-on-write rewrites.\n\nOnly codecs that every engine this output targets can read are offered. If the table property names something else (`lz4`, `lz4_raw`, `brotli`, `lzo`), it is reported in the log and the data files this output writes are uncompressed instead.\n\nMeasurement found no throughput penalty worth planning around, at one core or four; the size benefit though is entirely data-dependent, ranging from ~15x smaller on a repetitive record shape to ~2% on random content. Note also that the uncompressed fallback applies only when the table property is absent, and tables created through the Iceberg library carry a `zstd` property by default. See <<data-file-compression,Data file compression>> for the resolution order and the copy-on-write caveat.").Version("4.109.0").
					ShortDescription("Compression codec for written data files. Defaults to the table's write.parquet.compression-codec property, else uncompressed.").
					Optional(),
			).Description("Parquet writer configuration.").Version("4.90.3").
				Advanced().
				Optional(),

			// Table properties
			service.NewStringMapField(ioFieldTableProperties).
				Description("Iceberg table properties to set on the tables this output writes. The keys and values are strings and are not interpolated. Use them for table behavior that only a table property controls, for example `write.parquet.compression-codec`, `write.metadata.delete-after-commit.enabled` or `write.metadata.previous-versions-max`.\n\nAny key is allowed, because engines read their own keys. A misspelled key has no effect. These keys fail at startup: keys that start with `redpanda-connect.`, which the output uses itself, and the keys that Iceberg reserves, such as `format-version`.\n\nA table that this output creates (when `schema_evolution.enabled` is `true`) gets the properties at creation. On an existing table, the output writes only the keys that the table does not have. A key that the table has keeps the table's value, and a difference (other than in case) is logged once. Another tool or engine may have set that value on purpose. To change it, change the property on the table. The keys are written in their own commit after a data commit lands, at most once every `commit.maintenance_interval` per table. The principal this output authenticates as needs permission to write table properties. Tables created through the Iceberg library already have `write.parquet.compression-codec` (`zstd` by default). On those tables a configured codec is not written: use `parquet.compression` for the files this output writes, or change the property on the table. When the output does write the codec property, it applies to the files of the next writer for the table. Failed attempts are logged and counted in `iceberg_table_maintenance_failures_total{operation=\"set_table_properties\"}`.\n\nSome catalogs, such as Databricks Unity Catalog, refuse some table properties. A refused key fails the table creation, or on an existing table the commit that sets the keys. Then no key is set, the output logs a warning with the catalog error, and an existing table gets the keys again at the next pass. Remove the refused key from `table_properties`.").
				ShortDescription("Iceberg table properties to set on the tables this output writes.").
				Example(map[string]any{
					"write.metadata.delete-after-commit.enabled": "true",
					"write.metadata.previous-versions-max":       "10",
				}).
				Version("4.124.0").
				Advanced().
				Optional(),

			// Batching
			service.NewBatchPolicyField(ioFieldBatching),
			service.NewOutputMaxInFlightField().Default(4),
		).
		// Keyed (upsert/delete) writes rely on per-key ordering. With more than
		// one batch in flight, concurrent batches can commit out of order and
		// corrupt the last-writer-wins result, so require max_in_flight: 1 for
		// any non-insert row_operation. A static `insert` (the default) is
		// append-only and unaffected; an interpolated row_operation is treated
		// conservatively as potentially mutating.
		LintRule(`root = if this.row_operation.or("insert") != "insert" && this.max_in_flight.or(4) > 1 {
  [ "row_operation can resolve to upsert/delete, which rely on per-key write ordering; with max_in_flight > 1 concurrent batches may commit out of order and corrupt the last-writer-wins result. Set max_in_flight: 1 for keyed (change-data-capture) workloads, or use a static row_operation: insert for append-only writes." ]
}`).
		Example(
			"Change-data-capture upsert/delete",
			"Materialize a change-data-capture stream into an Iceberg table. A mapping derives the row operation from the source's operation field (here Debezium's `op`: `c`reate / `r`ead / `u`pdate map to `upsert`, `d`elete maps to `delete`) and selects the row image, while `identifier_fields` is the primary key. Note that creates map to `upsert`, never `insert`, so re-delivered or snapshot rows do not duplicate.",
			`
input:
  redpanda:
    seed_brokers: [ localhost:9092 ]
    topics: [ dbserver.inventory.customers ]
    consumer_group: iceberg_sink

pipeline:
  processors:
    - mapping: |
        meta op = match this.op {
          "d" => "delete",
          _   => "upsert",
        }
        # Debezium puts the row image in 'after' (or 'before' for deletes).
        root = this.after | this.before

output:
  iceberg:
    catalog:
      url: http://localhost:8181/api/catalog
    namespace: inventory
    table: customers
    row_operation: ${! metadata("op") }
    identifier_fields: [ id ]
    # Keyed writes must stay ordered: a single batch in flight prevents
    # concurrent batches from committing a stale update over a newer one.
    max_in_flight: 1
    storage:
      aws_s3:
        region: us-east-1
`,
		).
		Example(
			"CDC into a Snowflake- or Databricks-readable table (copy-on-write)",
			"Materialize a change-data-capture stream into an Iceberg table that must be read by an engine-backed catalog such as Snowflake or the Databricks Unity Catalog, which cannot read merge-on-read equality deletes. `merge_strategy: copy-on-write` rewrites whole data files so the table only ever holds plain data files that every engine can read. As with any keyed workload it requires `max_in_flight: 1`; because copy-on-write rewrites every file containing a touched key, prefer large batches and a table sorted by the identifier key, and run regular compaction and snapshot expiry.",
			`
input:
  redpanda:
    seed_brokers: [ localhost:9092 ]
    topics: [ dbserver.inventory.customers ]
    consumer_group: iceberg_sink_cow

pipeline:
  processors:
    - mapping: |
        meta op = match this.op {
          "d" => "delete",
          _   => "upsert",
        }
        root = this.after | this.before

output:
  iceberg:
    catalog:
      url: http://localhost:8181/api/catalog
    namespace: inventory
    table: customers
    row_operation: ${! metadata("op") }
    identifier_fields: [ id ]
    # copy-on-write produces only plain data files, so Snowflake and the
    # Databricks Unity Catalog can read the result (unlike equality deletes).
    merge_strategy: copy-on-write
    # Keyed writes must stay ordered; a single batch in flight prevents a stale
    # update from overwriting a newer one for the same key.
    max_in_flight: 1
    # Amortise the file rewrites over larger commits.
    batching:
      count: 5000
      period: 30s
    storage:
      aws_s3:
        region: us-east-1
`,
		)
}
