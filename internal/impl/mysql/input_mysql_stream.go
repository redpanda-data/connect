// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package mysql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/Jeffail/shutdown"
	"github.com/go-mysql-org/go-mysql/canal"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/go-sql-driver/mysql"
	"golang.org/x/sync/errgroup"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/utils/redact"

	awsconfig "github.com/redpanda-data/connect/v4/internal/impl/aws/config"
	"github.com/redpanda-data/connect/v4/internal/license"
	cdcreplication "github.com/redpanda-data/connect/v4/internal/replication"
	"github.com/redpanda-data/connect/v4/internal/sqlredact"
	"github.com/redpanda-data/connect/v4/internal/sqlutil"
)

const (
	fieldMySQLFlavor               = "flavor"
	fieldMySQLDSN                  = "dsn"
	fieldMySQLTables               = "tables"
	fieldStreamSnapshot            = "stream_snapshot"
	fieldMaxParallelSnapshotTables = "max_parallel_snapshot_tables"
	fieldSnapshotMaxBatchSize      = "snapshot_max_batch_size"
	fieldMaxReconnectAttempts      = "max_reconnect_attempts"
	fieldBatching                  = "batching"
	fieldCheckpointKey             = "checkpoint_key"
	fieldCheckpointCache           = "checkpoint_cache"
	fieldCheckpointLimit           = "checkpoint_limit"
	fieldAWSIAMAuth                = "aws"
	// FieldAWSIAMAuthEnabled enabled field.
	FieldAWSIAMAuthEnabled = "enabled"

	shutdownTimeout = 5 * time.Second
)

func notImportedAWSOptFn(_ context.Context, awsConf *service.ParsedConfig, _ *mysql.Config, _ *service.Logger) (TokenBuilder, error) {
	if enabled, _ := awsConf.FieldBool(FieldAWSIAMAuthEnabled); !enabled {
		return nil, nil
	}
	return nil, errors.New("unable to configure AWS authentication as this binary does not import components/aws")
}

// AWSOptFn is populated with the child `aws` package when imported.
var AWSOptFn = notImportedAWSOptFn

// TokenBuilder can be used for fetching passwords at runtime during connection (ie. IAM auth tokens)
type TokenBuilder func(context.Context) error

var mysqlStreamConfigSpec = service.NewConfigSpec().
	Stable().
	Categories("Services").
	Version("4.45.0").
	Summary("Streams data changes from a MySQL or MariaDB database, using the binary log to capture data updates.").
	Description(`
This input reads the MySQL https://dev.mysql.com/doc/refman/8.4/en/binary-log.html[binary log (`+"`binlog`"+`)^] to capture changes to the tables listed in <<tables,`+"`tables`"+`>> as they happen.

This input is built on the https://github.com/go-mysql-org/go-mysql?tab=readme-ov-file#replication[`+"`go-mysql` canal library"+`^] but uses a custom approach for streaming historical data.

== Required privileges

To stream changes, the MySQL user needs the `+"`REPLICATION SLAVE`"+` and `+"`REPLICATION CLIENT`"+` privileges, and `+"`SELECT`"+` on the tables in `+"`tables`"+`. To take a snapshot, the user also needs `+"`LOCK TABLES`"+` and either `+"`RELOAD`"+` or `+"`FLUSH_TABLES`"+`.

== Snapshot and streaming modes

When `+"`stream_snapshot`"+` is `+"`true`"+` and `+"`checkpoint_cache`"+` holds no binlog position, this input takes a snapshot before it streams changes:

. It runs `+"`FLUSH TABLES ... WITH READ LOCK`"+` on the selected tables, which blocks writes to them.
. It opens one `+"`START TRANSACTION WITH CONSISTENT SNAPSHOT`"+` transaction for each snapshot worker, so that every worker reads the same state of the database.
. It reads the current binlog position and then runs `+"`UNLOCK TABLES`"+` to release the lock.
. It reads each table in primary key order within those transactions.
. It streams changes from the binlog position that it read in step 3, which covers the changes made while the snapshot was read.

The binlog position is stored in `+"`checkpoint_cache`"+` only after the snapshot is acknowledged, so if the pipeline restarts before then, the snapshot runs again from the start.

When `+"`stream_snapshot`"+` is `+"`false`"+` and no position is stored, this input starts streaming from the current binlog position. In both modes, a restart resumes streaming from the binlog position stored in `+"`checkpoint_cache`"+`.

The stored position is a binlog file name and offset on one server, not a GTID. After a failover to another server, the stored position is no longer valid. If the server purges the binlog file that the stored position names, the input logs an error and reconnects repeatedly. It does not take a snapshot or skip to the current position. In either case, delete the stored position from `+"`checkpoint_cache`"+` to start again.

== Data types

Column values keep their MySQL types where an equivalent exists. Integer, `+"`YEAR`"+`, and `+"`BIT`"+` columns become integers. `+"`FLOAT`"+` and `+"`DOUBLE`"+` columns become floating-point numbers. `+"`DATE`"+`, `+"`DATETIME`"+`, and `+"`TIMESTAMP`"+` columns become timestamps. Binary and `+"`BLOB`"+` columns become byte arrays. `+"`SET`"+` columns become arrays of strings. `+"`JSON`"+` columns become structured values. `+"`DECIMAL`"+` and `+"`NUMERIC`"+` columns become strings to preserve their precision, as do text, `+"`ENUM`"+`, and `+"`TIME`"+` columns. For example, a `+"`DECIMAL(10,2)`"+` value of `+"`123.45`"+` becomes the string `+"`\"123.45\"`"+`.

The snapshot and the stream give the same value for the same stored date. Both give timestamps in UTC. A `+"`DATE`"+` or `+"`DATETIME`"+` value is a wall clock without a time zone, so its wall clock becomes a UTC timestamp: `+"`2024-06-01 10:00:00`"+` becomes `+"`2024-06-01T10:00:00Z`"+`. A `+"`TIMESTAMP`"+` value is an instant, so it becomes that instant in UTC, whatever the server time zone. The `+"`loc`"+` DSN option has no effect on these values.

For zero, partial-zero and invalid dates, the snapshot and the stream also give the same value. A zero date such as `+"`0000-00-00`"+` has no timestamp form, so it becomes `+"`null`"+`. A date with a zero month or day, such as `+"`2024-00-15`"+`, also becomes `+"`null`"+`. With `+"`ALLOW_INVALID_DATES`"+`, MySQL can store a date that does not exist, such as `+"`2024-02-30`"+`. Such a `+"`DATE`"+` becomes `+"`null`"+`. Such a `+"`DATETIME`"+` before 1970 also becomes `+"`null`"+`. Such a `+"`DATETIME`"+` from 1970 on moves to a nearby valid date: `+"`2024-02-30 10:00:00`"+` becomes `+"`2024-03-01 10:00:00`"+`. Valid dates before 1970 keep their value.

== Metadata

This input adds the following metadata fields to each message:

- `+"`operation`"+`: The type of operation (`+"`insert`"+`, `+"`update`"+`, `+"`delete`"+`, or `+"`read`"+` for snapshot messages).
- `+"`table`"+`: The name of the table.
- `+"`binlog_position`"+`: The binlog position (for CDC messages only, not set for snapshot messages).
- `+"`schema`"+`: The table schema in benthos common schema format, compatible with processors like `+"`parquet_encode`"+`.
`).
	Fields(
		service.NewStringAnnotatedEnumField(fieldMySQLFlavor, map[string]string{
			gomysql.MySQLFlavor:   "MySQL flavored databases.",
			gomysql.MariaDBFlavor: "MariaDB flavored databases.",
		}).
			Description("The type of MySQL database to connect to.").Version("4.48.0").
			Default(gomysql.MySQLFlavor),
		service.NewStringField(fieldMySQLDSN).
			Description("The data source name (DSN) of the MySQL database from which you want to stream updates. Use the format `user:password@tcp(localhost:3306)/database`. The input gives all `DATE`, `DATETIME` and `TIMESTAMP` values in UTC, so it ignores the `loc` and `parseTime` options. For the snapshot, it also replaces any `time_zone` option with `'+00:00'`.").
			Example("user:password@tcp(localhost:3306)/database"),
		service.NewStringListField(fieldMySQLTables).
			Description("A list of the database table names to stream changes from. Specify each table name as a separate item, without a database prefix. A name can be up to 64 characters long. It must start with an ASCII letter, `_`, or a character from U+0080 to U+FFFF, and can also contain digits and `$` after that. Names with other characters, such as `-`, are not supported. The input checks these rules when it starts, not during linting.").
			Example([]string{"table1", "table2"}).
			LintRule("root = if this.length() == 0 { [ \"field 'tables' must contain at least one table\" ] }"),
		service.NewStringField(fieldCheckpointCache).
			Description("A xref:components:caches/about.adoc[cache resource] to store the binlog position of the most recent data update delivered by Redpanda Connect. After a restart, Redpanda Connect can continue processing changes from this last known position, avoiding the need to reprocess all table updates.").
			ShortDescription("Cache resource storing the last delivered BinLog position, so restarts resume instead of re-reading the table."),
		service.NewStringField(fieldCheckpointKey).
			Description("The key identifier used to store the binlog position in `"+fieldCheckpointCache+"`. If you have multiple `mysql_cdc` inputs sharing the same cache, you can provide an alternative key.").
			Default("mysql_binlog_position"),
		service.NewIntField(fieldSnapshotMaxBatchSize).
			Description("The maximum number of table rows to fetch in each batch when taking a snapshot. This option is only available when `stream_snapshot` is set to `true`.").
			Default(1000),
		service.NewIntField(fieldMaxReconnectAttempts).
			Description("The maximum number of attempts the MySQL driver will try to re-establish a broken connection before Connect attempts reconnection. A zero or negative number means infinite retry attempts.").Version("4.72.0").
			ShortDescription("Attempts the MySQL driver makes to re-establish a broken connection. Zero or less means infinite.").
			Advanced().
			Default(10),
		service.NewBoolField(fieldStreamSnapshot).
			Description("When set to `true`, this input streams a snapshot of all existing data in the source database before streaming data changes. To use this setting, all database tables that you want to replicate _must_ have a primary key. When set to `false`, the input starts streaming from the current binlog position.").
			ShortDescription("Query all existing data as a snapshot first. Otherwise streaming starts from the current binlog position."),
		service.NewIntField(fieldMaxParallelSnapshotTables).
			Description("Specifies the number of tables that will be snapshotted in parallel.").Version("4.90.0").
			Default(1).
			LintRule(`root = if this < 1 { [ "`+fieldMaxParallelSnapshotTables+` must be at least 1" ] }`),
		service.NewAutoRetryNacksToggleField(),
		cdcreplication.CheckpointLimitField("binlog position"),
		service.NewTLSField("tls").
			Description("Custom TLS settings for the MySQL connection. When `enabled` is `true`, these settings replace any `tls` parameter in the `dsn`, and the server name is set to the host from the DSN.").Version("4.72.0").
			Optional(),
		service.NewObjectField(fieldAWSIAMAuth, slices.Concat([]*service.ConfigField{
			service.NewBoolField(FieldAWSIAMAuthEnabled).
				Description("Enable AWS IAM authentication for MySQL. When enabled, an IAM authentication token is generated and used as the password. When using IAM authentication ensure `" + fieldMaxReconnectAttempts + "` is set to a low value to ensure it can refresh credentials.").
				Default(false),
			awsconfig.IAMAuthRegionField("MySQL"),
			service.NewStringField("endpoint").
				Description("The MySQL endpoint hostname (for example, mydb.abc123.us-east-1.rds.amazonaws.com)."),
		}, awsconfig.IAMAuthStaticCredentialFields(), awsconfig.IAMAuthRoleFields(false))...).
			Description("AWS IAM authentication configuration for MySQL instances. When enabled, IAM credentials are used to generate temporary authentication tokens instead of a static password.").Version("4.72.0").
			ShortDescription("AWS IAM authentication configuration for MySQL instances.").
			Advanced().
			Optional(),
		service.NewBatchPolicyField(fieldBatching),
	)

type asyncMessage struct {
	msg   service.MessageBatch
	ackFn service.AckFunc
}

type mysqlStreamInput struct {
	canal.DummyEventHandler

	checkpointMu sync.Mutex
	flavor       string
	// canal stands for mysql binlog listener connection
	canal                *canal.Canal
	canalMu              sync.Mutex
	canalMaxConnAttempts int
	mysqlConfig          *mysql.Config
	binLogCache          string
	binLogCacheKey       string
	currentBinlogName    string

	dsn                string
	tables             []string
	streamSnapshot     bool
	snapshotMaxWorkers int

	batching                  service.BatchPolicy
	batchPolicy               *service.Batcher
	checkPointLimit           int
	fieldSnapshotMaxBatchSize int

	logger                     *service.Logger
	res                        *service.Resources
	snapshotRowsProcessedTotal *service.MetricCounter

	rawMessageEvents chan MessageEvent
	msgChan          chan asyncMessage
	cp               *checkpoint.Capped[*position]

	shutSig *shutdown.Signaller

	// TLS configuration
	customTLSConfig *tls.Config

	// IAM authentication fields
	iamAuthEnabled      bool
	iamAuthTokenBuilder TokenBuilder

	// Table schemas - stored as serialized format (map[string]any) for metadata
	tableSchemas   map[string]any
	tableSchemasMu sync.RWMutex
}

func newMySQLStreamInput(conf *service.ParsedConfig, res *service.Resources) (s service.BatchInput, err error) {
	if err := license.CheckRunningEnterprise(res); err != nil {
		return nil, err
	}

	i := mysqlStreamInput{
		logger:           res.Logger(),
		rawMessageEvents: make(chan MessageEvent),
		msgChan:          make(chan asyncMessage),
		res:              res,
		tableSchemas:     make(map[string]any),
	}

	var batching service.BatchPolicy

	if i.dsn, err = conf.FieldString(fieldMySQLDSN); err != nil {
		return nil, err
	}

	if i.flavor, err = conf.FieldString(fieldMySQLFlavor); err != nil {
		return nil, err
	}
	if err := gomysql.ValidateFlavor(i.flavor); err != nil {
		return nil, err
	}
	i.mysqlConfig, err = mysql.ParseDSN(i.dsn)
	if err != nil {
		return nil, fmt.Errorf("error parsing mysql DSN: %w", redact.Error(err, redact.Conns(i.dsn)))
	}
	// The snapshot scans DATE, DATETIME and TIMESTAMP columns as strings,
	// because it needs the string that MySQL gave to page through a table
	// with a date primary key. parseSnapshotTime then gives the values
	// that the stream gives.
	i.mysqlConfig.ParseTime = false

	// Configure TLS if specified
	if i.customTLSConfig, err = conf.FieldTLS("tls"); err != nil {
		return nil, err
	}
	if i.customTLSConfig != nil {
		// Get ServerName from the address, stripping the port if present
		host := i.mysqlConfig.Addr
		if idx := strings.Index(host, ":"); idx != -1 {
			host = host[:idx]
		}
		i.customTLSConfig.ServerName = host

		tlsConfigKey := "custom-tls"
		if err := mysql.RegisterTLSConfig(tlsConfigKey, i.customTLSConfig); err != nil {
			return nil, fmt.Errorf("registering TLS config: %w", err)
		}
		i.mysqlConfig.TLSConfig = tlsConfigKey
	}

	// Configure AWS IAM authentication if enabled
	awsConf := conf.Namespace(fieldAWSIAMAuth)
	i.iamAuthEnabled, _ = awsConf.FieldBool(FieldAWSIAMAuthEnabled)

	if i.iamAuthTokenBuilder, err = AWSOptFn(context.Background(), awsConf, i.mysqlConfig, res.Logger()); err != nil {
		return nil, err
	}

	i.dsn = i.mysqlConfig.FormatDSN()

	if i.tables, err = conf.FieldStringList(fieldMySQLTables); err != nil {
		return nil, err
	}

	if i.streamSnapshot, err = conf.FieldBool(fieldStreamSnapshot); err != nil {
		return nil, err
	}

	if i.snapshotMaxWorkers, err = conf.FieldInt(fieldMaxParallelSnapshotTables); err != nil {
		return nil, err
	}

	if i.fieldSnapshotMaxBatchSize, err = conf.FieldInt(fieldSnapshotMaxBatchSize); err != nil {
		return nil, err
	}

	if i.canalMaxConnAttempts, err = conf.FieldInt(fieldMaxReconnectAttempts); err != nil {
		return nil, err
	}

	if i.checkPointLimit, err = conf.FieldInt(fieldCheckpointLimit); err != nil {
		return nil, err
	}

	if i.binLogCache, err = conf.FieldString(fieldCheckpointCache); err != nil {
		return nil, err
	}
	if !conf.Resources().HasCache(i.binLogCache) {
		return nil, fmt.Errorf("unknown cache resource: %s", i.binLogCache)
	}
	if i.binLogCacheKey, err = conf.FieldString(fieldCheckpointKey); err != nil {
		return nil, err
	}

	i.cp = checkpoint.NewCapped[*position](int64(i.checkPointLimit))

	for _, table := range i.tables {
		if err = validateTableName(table); err != nil {
			return nil, err
		}
	}

	if batching, err = conf.FieldBatchPolicy(fieldBatching); err != nil {
		return nil, err
	} else if batching.IsNoop() {
		batching.Count = 1
	}

	i.batching = batching
	if i.batchPolicy, err = i.batching.NewBatcher(res); err != nil {
		return nil, err
	} else if batching.IsNoop() {
		batching.Count = 1
	}

	i.snapshotRowsProcessedTotal = res.Metrics().NewCounter("mysql_snapshot_rows_processed_total", "table")

	r, err := service.AutoRetryNacksBatchedToggled(conf, &i)
	if err != nil {
		return nil, err
	}

	return conf.WrapBatchInputExtractTracingSpanMapping("mysql_cdc", r)
}

func init() {
	service.MustRegisterBatchInput("mysql_cdc", mysqlStreamConfigSpec, newMySQLStreamInput)
}

// ---- Redpanda Connect specific methods----

func (i *mysqlStreamInput) Connect(ctx context.Context) error {
	// If IAM authentication is enabled, generate a new token
	if i.iamAuthEnabled && i.iamAuthTokenBuilder != nil {
		if err := i.iamAuthTokenBuilder(ctx); err != nil {
			return fmt.Errorf("unable to generate IAM auth token: %w", err)
		}
	}

	c, err := i.newCanal()
	if err != nil {
		return err
	}

	i.canal = c

	pos, err := i.getCachedBinlogPosition(ctx)
	if err != nil {
		return fmt.Errorf("unable to get cached binlog position: %s", err)
	}
	// create snapshot instance if we were requested and haven't finished it before.
	var snapshot *Snapshot
	if i.streamSnapshot && pos == nil {
		db, err := sqlredact.Open("mysql", snapshotConfig(i.mysqlConfig).FormatDSN())
		if err != nil {
			return fmt.Errorf("connecting to MySQL server: %s", err)
		}
		snapshot = NewSnapshot(i.logger, db)
	}

	// Reset the shutSig
	sig := shutdown.NewSignaller()
	i.shutSig = sig
	go func() {
		ctx, _ := sig.SoftStopCtx(context.Background())
		wg, ctx := errgroup.WithContext(ctx)
		wg.Go(func() error {
			<-ctx.Done()
			i.canalMu.Lock()
			i.canal.Close()
			i.canalMu.Unlock()
			return nil
		})
		wg.Go(func() error { return i.readMessages(ctx) })
		wg.Go(func() error { return i.startMySQLSync(ctx, pos, snapshot) })
		if err := wg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
			i.logger.Errorf("error during MySQL CDC: %s", err)
		} else {
			i.logger.Info("successfully shutdown MySQL CDC stream")
		}
		sig.TriggerHasStopped()
	}()

	return nil
}

func (i *mysqlStreamInput) newCanal() (*canal.Canal, error) {
	canalConfig := canal.NewDefaultConfig()
	canalConfig.Flavor = i.flavor
	canalConfig.Addr = i.mysqlConfig.Addr
	canalConfig.User = i.mysqlConfig.User
	canalConfig.Password = i.mysqlConfig.Passwd
	canalConfig.MaxReconnectAttempts = i.canalMaxConnAttempts
	// resetting dump path since we are doing snapshot manually
	// this is required since canal will try to prepare dumper on init stage
	canalConfig.Dump.ExecutionPath = ""

	// Parse and set additional parameters
	canalConfig.Charset = i.mysqlConfig.Collation
	if i.customTLSConfig != nil {
		canalConfig.TLSConfig = i.customTLSConfig
		if i.logger != nil {
			i.logger.Debugf("Using custom TLS config with ServerName: '%s'", i.customTLSConfig.ServerName)
		}
	} else if i.mysqlConfig.TLS != nil {
		canalConfig.TLSConfig = i.mysqlConfig.TLS
		if i.logger != nil {
			i.logger.Debugf("Using TLS config from DSN")
		}
	}
	// Parse time values as time.Time values not strings
	canalConfig.ParseTime = true

	for _, table := range i.tables {
		canalConfig.IncludeTableRegex = append(
			canalConfig.IncludeTableRegex,
			"^"+regexp.QuoteMeta(i.mysqlConfig.DBName+"."+table)+"$",
		)
	}

	return canal.NewCanal(canalConfig)
}

// refreshIAMAuthToken requests a new IAM token and reconnects to MySQL now that we're
// switching to streaming to remove the risk of an expired token.
func (i *mysqlStreamInput) refreshIAMAuthToken(ctx context.Context) error {
	if i.iamAuthEnabled && i.iamAuthTokenBuilder != nil {
		i.logger.Debug("Refreshing IAM auth token before switching to streaming...")
		if err := i.iamAuthTokenBuilder(ctx); err != nil {
			return fmt.Errorf("refreshing IAM auth token before binlog sync: %w", err)
		}

		i.canalMu.Lock()
		if ctx.Err() != nil {
			i.canalMu.Unlock()
			return ctx.Err()
		}
		oldCanal := i.canal
		newCanal, err := i.newCanal()
		if err != nil {
			i.canalMu.Unlock()
			return fmt.Errorf("recreating canal with refreshed IAM credentials: %w", err)
		}
		i.canal = newCanal
		i.canalMu.Unlock()
		if oldCanal != nil {
			oldCanal.Close()
		}
	}
	return nil
}

func (i *mysqlStreamInput) startMySQLSync(ctx context.Context, pos *position, snapshot *Snapshot) error {
	// If we are given a snapshot, then we need to read it.
	if snapshot != nil {
		startPos, err := snapshot.prepareSnapshot(ctx, i.tables, i.snapshotMaxWorkers)
		if err != nil {
			_ = snapshot.close()
			return fmt.Errorf("unable to prepare snapshot: %w", err)
		}
		if err = i.readSnapshot(ctx, snapshot); err != nil {
			_ = snapshot.close()
			return fmt.Errorf("failed reading snapshot: %w", err)
		}
		if err = snapshot.releaseSnapshot(ctx); err != nil {
			_ = snapshot.close()
			return fmt.Errorf("unable to release snapshot: %w", err)
		}
		if err = snapshot.close(); err != nil {
			return fmt.Errorf("unable to close snapshot: %w", err)
		}
		// Signal snapshot completion. readMessages will flush any partial batch
		// and pre-resolve a checkpoint entry for startPos so the cache is
		// updated once the last snapshot batch is acknowledged.
		select {
		case i.rawMessageEvents <- MessageEvent{Operation: messageOperationSnapshotComplete, Position: startPos}:
		case <-ctx.Done():
			return ctx.Err()
		}
		pos = startPos

		// if using IAM policies, reauthenticate connection with fresh IAM token after snapshot phase
		if err := i.refreshIAMAuthToken(ctx); err != nil {
			return err
		}
	} else if pos == nil {
		coords, err := i.canal.GetMasterPos()
		if err != nil {
			return fmt.Errorf("unable to get start binlog position: %w", err)
		}
		pos = &coords
	}
	i.logger.Infof("starting MySQL CDC stream from binlog %s at offset %d", pos.Name, pos.Pos)
	i.currentBinlogName = pos.Name
	i.canal.SetEventHandler(i)
	if err := i.canal.RunFrom(*pos); err != nil {
		return fmt.Errorf("starting streaming: %w", err)
	}
	return nil
}

func (i *mysqlStreamInput) readSnapshot(ctx context.Context, snapshot *Snapshot) error {
	tableQueue := make(chan string, len(i.tables))
	for _, table := range i.tables {
		tableQueue <- table
	}
	close(tableQueue)

	wg, wgCtx := errgroup.WithContext(ctx)
	for _, tx := range snapshot.workerTxs {
		wg.Go(func() error {
			for table := range tableQueue {
				if err := i.snapshotTable(wgCtx, snapshot, tx, table); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return wg.Wait()
}

func (i *mysqlStreamInput) snapshotTable(ctx context.Context, snapshot *Snapshot, tx *sql.Tx, table string) error {
	i.logger.Infof("Starting snapshot of table '%s'", table)
	// Pre-populate schema cache so snapshot messages carry schema metadata.
	if tbl, err := i.canal.GetTable(i.mysqlConfig.DBName, table); err == nil {
		if _, err := i.getTableSchema(tbl); err != nil {
			i.logger.Warnf("Failed to pre-populate schema for table %s during snapshot: %v", table, err)
		}
	} else {
		i.logger.Warnf("Failed to fetch schema for table %s during snapshot: %v", table, err)
	}

	tablePks, err := snapshot.getTablePrimaryKeys(ctx, tx, table)
	if err != nil {
		return err
	}
	i.logger.Tracef("primary keys for table %s: %v", table, tablePks)
	lastSeenPksValues := map[string]any{}
	for _, pk := range tablePks {
		lastSeenPksValues[pk] = nil
	}

	var numRowsProcessed int
	for {
		var batchRows *sql.Rows
		if numRowsProcessed == 0 {
			batchRows, err = snapshot.querySnapshotTable(ctx, tx, table, tablePks, nil, i.fieldSnapshotMaxBatchSize)
		} else {
			batchRows, err = snapshot.querySnapshotTable(ctx, tx, table, tablePks, &lastSeenPksValues, i.fieldSnapshotMaxBatchSize)
		}
		if err != nil {
			return fmt.Errorf("executing snapshot table query: %s", err)
		}

		colTypes, err := batchRows.ColumnTypes()
		if err != nil {
			_ = batchRows.Close()
			return fmt.Errorf("fetching column types: %s", err)
		}

		values, mappers := prepSnapshotScannerAndMappers(colTypes)
		columns, err := batchRows.Columns()
		if err != nil {
			_ = batchRows.Close()
			return fmt.Errorf("fetching columns: %s", err)
		}

		var batchRowsCount int
		for batchRows.Next() {
			numRowsProcessed++
			batchRowsCount++

			if err := batchRows.Scan(values...); err != nil {
				_ = batchRows.Close()
				return err
			}

			row := map[string]any{}
			for idx, value := range values {
				v, err := mappers[idx](value)
				if err != nil {
					_ = batchRows.Close()
					return err
				}
				row[columns[idx]] = v
				if _, ok := lastSeenPksValues[columns[idx]]; ok {
					// The next batch starts after this key. Use the string
					// that MySQL gave where there is one: the mapped value
					// of a partial-zero date such as 2024-00-15 is nil, and
					// a moved date such as 2024-03-01 for 2024-02-30 sorts
					// after other keys, so the next batch would skip or
					// repeat rows.
					if s, ok := value.(*sql.NullString); ok && s.Valid {
						lastSeenPksValues[columns[idx]] = s.String
					} else {
						lastSeenPksValues[columns[idx]] = v
					}
				}
			}

			select {
			case i.rawMessageEvents <- MessageEvent{
				Row:       row,
				Operation: MessageOperationRead,
				Table:     table,
				Position:  nil,
			}:
			case <-ctx.Done():
				_ = batchRows.Close()
				return ctx.Err()
			}
		}

		if err := batchRows.Err(); err != nil {
			_ = batchRows.Close()
			return fmt.Errorf("iterating snapshot table: %s", err)
		}
		_ = batchRows.Close()

		i.snapshotRowsProcessedTotal.Incr(int64(batchRowsCount), table)

		if batchRowsCount < i.fieldSnapshotMaxBatchSize {
			break
		}
	}
	i.logger.Infof("Finished snapshot of table '%s' (%d rows)", table, numRowsProcessed)
	return nil
}

func snapshotValueMapper[T any](v any) (any, error) {
	s, ok := v.(*sql.Null[T])
	if !ok {
		var e T
		return nil, fmt.Errorf("expected %T got %T", e, v)
	}
	if !s.Valid {
		return nil, nil
	}
	return s.V, nil
}

// snapshotConfig gives a copy of cfg for the snapshot connections, with the
// session time zone set to UTC. MySQL formats a TIMESTAMP in the session time
// zone, and parseSnapshotTime parses all date strings in UTC.
func snapshotConfig(cfg *mysql.Config) *mysql.Config {
	c := cfg.Clone()
	if c.Params == nil {
		c.Params = map[string]string{}
	}
	// The driver sets each param with SET on each new connection, in map
	// order. MySQL variable names are case-insensitive, so a DSN key such as
	// TIME_ZONE could win over the UTC zone on some connections.
	for k := range c.Params {
		if strings.EqualFold(k, "time_zone") {
			delete(c.Params, k)
		}
	}
	c.Params["time_zone"] = "'+00:00'"
	return c
}

// parseSnapshotTime parses a DATE, DATETIME or TIMESTAMP string from the
// snapshot into a time.Time in UTC, as the stream gives. The snapshot session
// uses UTC, so a TIMESTAMP string is a UTC wall clock. For a zero, partial-zero
// or invalid date, it gives the same value as the stream: nil, or the moved
// date for an invalid DATETIME from 1970 on.
func parseSnapshotTime(s string) (any, error) {
	if len(s) < len("2006-01-02") || s[4] != '-' || s[7] != '-' {
		return nil, fmt.Errorf("invalid date value %q", s)
	}
	year, errY := strconv.Atoi(s[0:4])
	month, errM := strconv.Atoi(s[5:7])
	day, errD := strconv.Atoi(s[8:10])
	if err := errors.Join(errY, errM, errD); err != nil {
		return nil, fmt.Errorf("invalid date value %q: %w", s, err)
	}
	// A zero (0000-00-00) or partial-zero (2024-00-15) date has no
	// time.Time form. The stream gives nil for it (see parseBinlogTime).
	if month == 0 || day == 0 {
		return nil, nil
	}
	var clock time.Time
	if len(s) > len("2006-01-02") {
		// The layout accepts an optional fraction (DATETIME(6)).
		var err error
		if clock, err = time.Parse(" 15:04:05.999999999", s[10:]); err != nil {
			return nil, fmt.Errorf("invalid datetime value %q: %w", s, err)
		}
	}
	// With ALLOW_INVALID_DATES, MySQL stores a date that does not exist,
	// such as 2024-02-30. The stream gives nil for such a DATE and for such
	// a DATETIME before 1970, because go-mysql gives these as strings. From
	// 1970 on, go-mysql gives a DATETIME as a time.Time from time.Date,
	// which moves 2024-02-30 to 2024-03-01. Do the same here.
	if d := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC); d.Month() != time.Month(month) || d.Day() != day {
		isDate := len(s) == len("2006-01-02")
		if isDate || year < 1970 {
			return nil, nil
		}
	}
	return time.Date(year, time.Month(month), day, clock.Hour(), clock.Minute(), clock.Second(), clock.Nanosecond(), time.UTC), nil
}

// prepSnapshotScannerAndMappers gives a scan destination and a mapper for each
// snapshot column.
func prepSnapshotScannerAndMappers(cols []*sql.ColumnType) (values []any, mappers []func(any) (any, error)) {
	stringMapping := func(mapper func(s string) (any, error)) func(any) (any, error) {
		return func(v any) (any, error) {
			s, ok := v.(*sql.NullString)
			if !ok {
				return nil, fmt.Errorf("expected %T got %T", "", v)
			}
			if !s.Valid {
				return nil, nil
			}
			return mapper(s.String)
		}
	}
	for _, col := range cols {
		var val any
		var mapper func(any) (any, error)
		switch col.DatabaseTypeName() {
		case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
			val = new(sql.Null[[]byte])
			mapper = snapshotValueMapper[[]byte]
		case "DATETIME", "TIMESTAMP", "DATE":
			val = new(sql.NullString)
			mapper = stringMapping(parseSnapshotTime)
		case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "YEAR",
			"UNSIGNED TINYINT", "UNSIGNED SMALLINT", "UNSIGNED MEDIUMINT":
			val = new(sql.NullInt32)
			mapper = func(v any) (any, error) {
				s, ok := v.(*sql.NullInt32)
				if !ok {
					return nil, fmt.Errorf("expected %T got %T", int32(0), v)
				}
				if !s.Valid {
					return nil, nil
				}
				return s.Int32, nil
			}
		case "UNSIGNED BIGINT":
			// Above math.MaxInt64 a value does not fit sql.NullInt64. Map it
			// as the binlog does (mapMessageColumn): int64 if it fits, else
			// uint64.
			val = new(sql.Null[uint64])
			mapper = func(v any) (any, error) {
				s, ok := v.(*sql.Null[uint64])
				if !ok {
					return nil, fmt.Errorf("expected %T got %T", uint64(0), v)
				}
				if !s.Valid {
					return nil, nil
				}
				if s.V > math.MaxInt64 {
					return s.V, nil
				}
				return int64(s.V), nil
			}
		case "BIGINT", "UNSIGNED INT":
			val = new(sql.NullInt64)
			mapper = func(v any) (any, error) {
				s, ok := v.(*sql.NullInt64)
				if !ok {
					return nil, fmt.Errorf("expected %T got %T", int64(0), v)
				}
				if !s.Valid {
					return nil, nil
				}
				return s.Int64, nil
			}
		case "DECIMAL", "NUMERIC":
			precision, scale, hasSize := col.DecimalSize()
			val = new(sql.NullString)
			mapper = stringMapping(func(s string) (any, error) {
				if !hasSize {
					return s, nil
				}
				return sqlutil.CanonicaliseDecimal(s, int32(precision), int32(scale))
			})
		case "FLOAT":
			val = new(sql.Null[float32])
			mapper = snapshotValueMapper[float32]
		case "DOUBLE":
			val = new(sql.Null[float64])
			mapper = snapshotValueMapper[float64]
		case "SET":
			val = new(sql.NullString)
			mapper = stringMapping(func(s string) (any, error) {
				// This might be a little simplistic, we may need to handle escaped values
				// here...
				out := []any{}
				for elem := range strings.SplitSeq(s, ",") {
					out = append(out, elem)
				}
				return out, nil
			})
		case "JSON":
			val = new(sql.NullString)
			mapper = stringMapping(func(s string) (v any, err error) {
				err = json.Unmarshal([]byte(s), &v)
				return
			})
		case "BIT":
			val = new(sql.Null[[]byte])
			mapper = func(v any) (any, error) {
				s, ok := v.(*sql.Null[[]byte])
				if !ok {
					return nil, fmt.Errorf("expected %T got %T", &sql.Null[[]byte]{}, v)
				}
				if !s.Valid {
					return nil, nil
				}
				var n int64
				for _, b := range s.V {
					n = (n << 8) | int64(b)
				}
				return n, nil
			}
		default:
			val = new(sql.Null[string])
			mapper = snapshotValueMapper[string]
		}
		values = append(values, val)
		mappers = append(mappers, mapper)
	}
	return
}

func (i *mysqlStreamInput) readMessages(ctx context.Context) error {
	var nextTimedBatchChan <-chan time.Time
	// latestXIDPos tracks the most recently committed transaction boundary.
	// Checkpoints only advance to XID positions so that on restart canal.RunFrom
	// always resumes at the start of a new transaction, ensuring TABLE_MAP_EVENTs
	// are received before any row events.
	var latestXIDPos *position
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-nextTimedBatchChan:
			nextTimedBatchChan = nil
			flushedBatch, err := i.batchPolicy.Flush(ctx)
			if err != nil {
				return fmt.Errorf("timed flush batch error: %w", err)
			}

			if err := i.flushBatch(ctx, i.cp, flushedBatch, latestXIDPos); err != nil {
				return fmt.Errorf("flushing periodic batch: %w", err)
			}
		case me := <-i.rawMessageEvents:
			if me.Operation == messageOperationXID {
				latestXIDPos = me.Position
				continue
			}

			if me.Operation == messageOperationSnapshotComplete {
				// Flush any remaining messages before post snapshot checkpoint
				flushedBatch, err := i.batchPolicy.Flush(ctx)
				if err != nil {
					return fmt.Errorf("flushing snapshot completion batch: %w", err)
				}
				if err := i.flushBatch(ctx, i.cp, flushedBatch, latestXIDPos); err != nil {
					return fmt.Errorf("flushing snapshot completion batch: %w", err)
				}

				if me.Position != nil {
					resolveFn, err := i.cp.Track(ctx, me.Position, 1)
					if err != nil {
						return fmt.Errorf("tracking snapshot completion checkpoint: %w", err)
					}

					// No mutex needed: checkpoint.Capped is thread-safe and snapshot batches never write to the cache
					if maxOffset := resolveFn(); maxOffset != nil {
						if offset := *maxOffset; offset != nil {
							if err := i.setCachedBinlogPosition(ctx, *offset); err != nil {
								return fmt.Errorf("persisting snapshot checkpoint: %w", err)
							}
							i.logger.Infof("Checkpointed binlog position following snapshot")
						}
					}
				}
				nextTimedBatchChan = nil
				continue
			}

			mb := service.NewMessage(nil)
			mb.SetStructuredMut(me.Row)
			mb.MetaSet("operation", string(me.Operation))
			mb.MetaSet("table", me.Table)
			if me.Position != nil {
				mb.MetaSet("binlog_position", binlogPositionToString(*me.Position))
			}

			// Add table schema if available
			if tableSchema := i.getOrExtractTableSchemaByName(me.Table); tableSchema != nil {
				mb.MetaSetImmut("schema", service.ImmutableAny{V: tableSchema})
			}

			if i.batchPolicy.Add(mb) {
				nextTimedBatchChan = nil
				flushedBatch, err := i.batchPolicy.Flush(ctx)
				if err != nil {
					return fmt.Errorf("flush batch error: %w", err)
				}
				if err := i.flushBatch(ctx, i.cp, flushedBatch, latestXIDPos); err != nil {
					return fmt.Errorf("flushing batch: %w", err)
				}
			} else {
				d, ok := i.batchPolicy.UntilNext()
				if ok {
					nextTimedBatchChan = time.After(d)
				}
			}
		}
	}
}

func (i *mysqlStreamInput) flushBatch(
	ctx context.Context,
	checkpointer *checkpoint.Capped[*position],
	batch service.MessageBatch,
	checkpointPos *position,
) error {
	if len(batch) == 0 {
		return nil
	}

	resolveFn, err := checkpointer.Track(ctx, checkpointPos, int64(len(batch)))
	if err != nil {
		return fmt.Errorf("tracking checkpoint for batch: %w", err)
	}
	msg := asyncMessage{
		msg: batch,
		ackFn: func(ctx context.Context, _ error) error {
			i.checkpointMu.Lock()
			defer i.checkpointMu.Unlock()
			maxOffset := resolveFn()
			// Nothing to commit, this wasn't the latest message
			if maxOffset == nil {
				return nil
			}
			offset := *maxOffset
			// This has no offset - it's a snapshot message
			if offset == nil {
				return nil
			}
			return i.setCachedBinlogPosition(ctx, *offset)
		},
	}
	select {
	case i.msgChan <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (i *mysqlStreamInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	select {
	case m := <-i.msgChan:
		return m.msg, m.ackFn, nil
	case <-i.shutSig.HasStoppedChan():
		return nil, nil, service.ErrNotConnected
	case <-ctx.Done():
	}
	return nil, nil, ctx.Err()
}

func (i *mysqlStreamInput) Close(ctx context.Context) error {
	if i.shutSig == nil {
		return nil // Never connected
	}
	i.shutSig.TriggerSoftStop()
	select {
	case <-ctx.Done():
	case <-time.After(shutdownTimeout):
	case <-i.shutSig.HasStoppedChan():
	}
	i.shutSig.TriggerHardStop()
	select {
	case <-ctx.Done():
	case <-time.After(shutdownTimeout):
		i.logger.Error("failed to shutdown mysql_cdc within the timeout")
	case <-i.shutSig.HasStoppedChan():
	}
	return nil
}

// ---- input methods end ----

// ---- cache methods start ----

func (i *mysqlStreamInput) getCachedBinlogPosition(ctx context.Context) (*position, error) {
	var (
		cacheVal []byte
		cErr     error
	)
	if err := i.res.AccessCache(ctx, i.binLogCache, func(c service.Cache) {
		cacheVal, cErr = c.Get(ctx, i.binLogCacheKey)
	}); err != nil {
		return nil, fmt.Errorf("unable to access cache for reading: %w", err)
	}
	if errors.Is(cErr, service.ErrKeyNotFound) {
		return nil, nil
	} else if cErr != nil {
		return nil, fmt.Errorf("unable read checkpoint from cache: %w", cErr)
	} else if cacheVal == nil {
		return nil, nil
	}
	pos, err := parseBinlogPosition(string(cacheVal))
	return &pos, err
}

func (i *mysqlStreamInput) setCachedBinlogPosition(ctx context.Context, binLogPos position) error {
	var cErr error
	if err := i.res.AccessCache(ctx, i.binLogCache, func(c service.Cache) {
		cErr = c.Set(
			ctx,
			i.binLogCacheKey,
			[]byte(binlogPositionToString(binLogPos)),
			nil,
		)
	}); err != nil {
		return fmt.Errorf("unable to access cache for writing: %w", err)
	}
	if cErr != nil {
		return fmt.Errorf("unable persist checkpoint to cache: %w", cErr)
	}
	return nil
}

// ---- cache methods end ----

// --- MySQL Canal handler methods ----

func (i *mysqlStreamInput) OnRotate(_ *replication.EventHeader, re *replication.RotateEvent) error {
	i.currentBinlogName = string(re.NextLogName)
	return nil
}

func (i *mysqlStreamInput) OnXID(_ *replication.EventHeader, nextPos gomysql.Position) error {
	select {
	case i.rawMessageEvents <- MessageEvent{Operation: messageOperationXID, Position: &nextPos}:
	case <-i.shutSig.SoftStopChan():
		return context.Canceled
	}
	return nil
}

// OnTableChanged is called when a table is created, altered, renamed, or dropped.
// We invalidate the cached schema so it will be re-extracted on the next row event.
func (i *mysqlStreamInput) OnTableChanged(_ *replication.EventHeader, schema, table string) error {
	// Only invalidate cache for tables we're tracking
	fullTableName := table
	if schema != "" {
		fullTableName = schema + "." + table
	}

	// Check if this is one of our tracked tables
	isTracked := false
	for _, t := range i.tables {
		if t == table || t == fullTableName {
			isTracked = true
			break
		}
	}

	if isTracked {
		i.invalidateTableSchema(table)
		i.logger.Infof("Schema cache invalidated for table %s.%s due to DDL change", schema, table)
	}

	return nil
}

func (i *mysqlStreamInput) OnRow(e *canal.RowsEvent) error {
	// Extract and cache the table schema if we haven't seen this table yet
	if _, err := i.getTableSchema(e.Table); err != nil {
		return fmt.Errorf("extracting schema for table %s: %w", e.Table.Name, err)
	}

	switch e.Action {
	case canal.InsertAction:
		return i.onMessage(e, 0, 1)
	case canal.DeleteAction:
		return i.onMessage(e, 0, 1)
	case canal.UpdateAction:
		// Updates send both the new and old data - we only emit the new data.
		return i.onMessage(e, 1, 2)
	default:
		return errors.New("invalid rows action")
	}
}

func (i *mysqlStreamInput) onMessage(e *canal.RowsEvent, initValue, incrementValue int) error {
	for pi := initValue; pi < len(e.Rows); pi += incrementValue {
		// canal loads the table metadata from the live database. A row from
		// before a DROP COLUMN can have more values than the table has columns.
		if len(e.Rows[pi]) > len(e.Table.Columns) {
			return fmt.Errorf("binlog row of table %s has %d values, but the table metadata has %d columns: the table changed after the row was written. Each restart reads this row again; to go on, delete the binlog position in the checkpoint cache (the input then starts at the current position or takes a new snapshot), which skips the binlog from this row on", e.Table.Name, len(e.Rows[pi]), len(e.Table.Columns))
		}
		message := map[string]any{}
		for i, v := range e.Rows[pi] {
			col := e.Table.Columns[i]
			v, err := mapMessageColumn(v, col)
			if err != nil {
				return err
			}
			message[col.Name] = v
		}
		select {
		case i.rawMessageEvents <- MessageEvent{
			Row:       message,
			Operation: MessageOperation(e.Action),
			Table:     e.Table.Name,
			Position:  &position{Name: i.currentBinlogName, Pos: e.Header.LogPos},
		}:
		case <-i.shutSig.SoftStopChan():
			return context.Canceled
		}
	}
	return nil
}

// parseBinlogTime parses a DATE or DATETIME string from the binlog decoder
// into a time.Time in UTC. It returns nil for a zero, partial-zero or invalid
// date.
func parseBinlogTime(layout, s string) (any, error) {
	// go-mysql gives a string for DATE, for a zero DATETIME, and for a
	// DATETIME before 1970. The string always starts with YYYY-MM-DD.
	//
	// MySQL can store a zero date (0000-00-00) and a date with a zero month
	// or day (2024-00-15, a date where only the year is known). time.Time
	// cannot hold a zero month or day, so give nil. This loses the known
	// part of a partial-zero date. We accept that, because the schema type
	// is a timestamp, and a string does not match it.
	//
	// parseSnapshotTime gives the same values for these dates in the
	// snapshot. Keep the two in step.
	if len(s) >= len("2006-01-02") && (s[5:7] == "00" || s[8:10] == "00") {
		return nil, nil
	}
	t, err := time.Parse(layout, s)
	if err != nil {
		// With ALLOW_INVALID_DATES in the SQL mode, MySQL stores a date
		// such as 2024-02-30 that time.Time cannot hold. Give nil, as for a
		// zero date: an error restarts the input at the same binlog
		// position, so the stream would stop.
		return nil, nil
	}
	return t, nil
}

func mapMessageColumn(v any, col schema.TableColumn) (any, error) {
	if v == nil {
		return v, nil
	}
	switch col.Type {
	case schema.TYPE_NUMBER:
		switch n := v.(type) {
		case int:
			return int64(n), nil
		case int8:
			return int32(n), nil
		case int16:
			return int32(n), nil
		case int32:
			return n, nil
		case int64:
			return n, nil
		case uint:
			return int64(n), nil
		case uint8:
			return int32(n), nil
		case uint16:
			return int32(n), nil
		case uint32:
			return int64(n), nil
		case uint64:
			if n > math.MaxInt64 {
				return n, nil
			}
			return int64(n), nil
		default:
			return nil, fmt.Errorf("expected integer value for number column got: %T", v)
		}
	case schema.TYPE_MEDIUM_INT:
		switch n := v.(type) {
		case int32:
			return n, nil
		case uint32:
			return int32(n), nil
		default:
			return nil, fmt.Errorf("expected int32 or uint32 value for mediumint column got: %T", v)
		}
	case schema.TYPE_FLOAT:
		return v, nil
	case schema.TYPE_DECIMAL:
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("expected string value for decimal column got: %T", v)
		}
		precision, scale, parsed := parseMySQLDecimal(col.RawType)
		if !parsed {
			return s, nil
		}
		canonical, err := sqlutil.CanonicaliseDecimal(s, precision, scale)
		if err != nil {
			return nil, fmt.Errorf("normalising decimal column %q: %w", col.Name, err)
		}
		return canonical, nil
	case schema.TYPE_SET:
		bitset, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("expected int value for set column got: %T", v)
		}
		out := []any{}
		for i, element := range col.SetValues {
			if (bitset>>i)&1 == 1 {
				out = append(out, element)
			}
		}
		return out, nil
	case schema.TYPE_DATE:
		switch d := v.(type) {
		case string:
			return parseBinlogTime("2006-01-02", d)
		case time.Time:
			return d, nil
		default:
			return nil, fmt.Errorf("expected string or time.Time for date column got: %T", v)
		}
	case schema.TYPE_DATETIME, schema.TYPE_TIMESTAMP:
		if s, ok := v.(string); ok {
			// time.Parse accepts the optional fraction (DATETIME(6)).
			return parseBinlogTime("2006-01-02 15:04:05", s)
		}
		// go-mysql gives a TIMESTAMP in the local time zone of the
		// process. Give it in UTC, as a DATETIME and the snapshot.
		if t, ok := v.(time.Time); ok {
			return t.UTC(), nil
		}
		return v, nil
	case schema.TYPE_ENUM:
		ordinal, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("expected int value for enum column got: %T", v)
		}
		if ordinal < 1 || int(ordinal) > len(col.EnumValues) {
			return nil, fmt.Errorf("enum ordinal out of range: %d when there are %d variants", ordinal, len(col.EnumValues))
		}
		return col.EnumValues[ordinal-1], nil
	case schema.TYPE_JSON:
		var raw []byte
		switch s := v.(type) {
		case string:
			raw = []byte(s)
		case []byte:
			raw = s
		default:
			return nil, fmt.Errorf("expected string value for json column got: %T", v)
		}
		if len(raw) == 0 {
			// An empty JSON document in the binlog.
			return nil, nil
		}
		var decoded any
		if err := json.Unmarshal(raw, &decoded); err != nil {
			return nil, err
		}
		return decoded, nil
	case schema.TYPE_STRING:
		// Blob types should come through as binary, but are marked type 5,
		// instead skip them here and have those fallthrough to the binary case.
		if !strings.Contains(col.RawType, "blob") {
			if s, ok := v.(string); ok {
				return s, nil
			}
			s, ok := v.([]byte)
			if !ok {
				return nil, fmt.Errorf("unexpected type for STRING column: %T", v)
			}
			return string(s), nil
		}
		fallthrough
	case schema.TYPE_BINARY:
		if s, ok := v.([]byte); ok {
			return s, nil
		}
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("unexpected type for BINARY column: %T", v)
		}
		return []byte(s), nil
	default:
		return v, nil
	}
}

// --- MySQL Canal handler methods end ----

// ---- Schema extraction methods ----

// getTableSchema retrieves the cached schema for a table, or extracts it if not yet cached.
func (i *mysqlStreamInput) getTableSchema(table *schema.Table) (any, error) {
	i.tableSchemasMu.RLock()
	if cached, exists := i.tableSchemas[table.Name]; exists {
		i.tableSchemasMu.RUnlock()
		return cached, nil
	}
	i.tableSchemasMu.RUnlock()

	// Extract schema from MySQL table
	commonSchema, err := mysqlTableToCommonSchema(table)
	if err != nil {
		return nil, fmt.Errorf("converting table schema for %s: %w", table.Name, err)
	}

	// Serialize to generic format for metadata
	serialized := commonSchema.ToAny()

	// Cache it
	i.tableSchemasMu.Lock()
	i.tableSchemas[table.Name] = serialized
	i.tableSchemasMu.Unlock()

	return serialized, nil
}

// getOrExtractTableSchemaByName attempts to retrieve a cached schema by table name.
// For snapshot messages, we may not have the canal Table object, so we return nil
// and let the schema be extracted later when we see CDC events for this table.
func (i *mysqlStreamInput) getOrExtractTableSchemaByName(tableName string) any {
	i.tableSchemasMu.RLock()
	defer i.tableSchemasMu.RUnlock()
	return i.tableSchemas[tableName]
}

// invalidateTableSchema removes a table's schema from the cache.
// This is called when a DDL change is detected via OnTableChanged.
func (i *mysqlStreamInput) invalidateTableSchema(tableName string) {
	i.tableSchemasMu.Lock()
	defer i.tableSchemasMu.Unlock()
	delete(i.tableSchemas, tableName)
}

// ---- Schema extraction methods end ----
