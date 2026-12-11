# LOB scenarios for `oracledb_cdc`

Each `*.txtar` file is one scenario. `TestIntegrationOracleDBCDCLOBScenarios`
(`integration_lob_scenarios_test.go`) runs every file against one shared Oracle
container and compares the events that the connector publishes to the file's
`want` section.

## File format

The text before the first `-- section --` marker is a comment. Say what the
scenario does and what the correct output is. Start a `# NOTE:` paragraph when
the recorded output looks wrong.

| Section | Required | Content |
|---|---|---|
| `config.yaml` | no | The matrix, see below. Default is `lob_enabled: true` and one storage. |
| `setup.sql` | no | Runs before the connector starts, with autocommit. Creates the table. Its rows are not part of the output. |
| `txn.sql` | yes | Runs on one dedicated session, after the connector is streaming. End each transaction with `COMMIT;` or `ROLLBACK;`. |
| `want.jsonl` | yes | One line per published event, in publish order. May be empty. |

Placeholders in `setup.sql` and `txn.sql`:

- `${SCHEMA}`: the schema of the test.
- `${TABLE}`: the table of this scenario and variant. Create it in `setup.sql`.
  The runner adds the supplemental logging that CDC needs.
- `${LOB_STORAGE}`: the storage clause of the variant, for
  `LOB (col) STORE AS ${LOB_STORAGE}`. You can write an explicit clause instead.

SQL syntax: a statement ends at `;`. A PL/SQL block (`BEGIN`, `DECLARE`, or
`CREATE` of a procedure, function, package, trigger or type) ends at a line with
a single `/`, and keeps its own final `;`. `--` comments are dropped, `/* */`
comments are not supported. The Oracle driver commits after each statement
outside a transaction, so the runner opens a transaction at the first statement
of `txn.sql` and ends it at a bare `COMMIT` or `ROLLBACK`. A `txn.sql` that
ends inside a transaction fails the test.

Bind parameters: `${BIND:fn(args)}` in `setup.sql` or `txn.sql` is replaced by
`:1`, `:2`, ... (numbered per statement), and the generated value is passed to
the Oracle driver as a bind argument, exactly as `db.Exec(sql, value)` does:

| Form | Value | Bound as |
|---|---|---|
| `${BIND:repeat(A,5000)}` | 5000 copies of the text `A` (no `,` `)` or quote in the text) | string |
| `${BIND:bytes(41,2000)}` | 2000 copies of the byte `0x41` | `[]byte` |
| `${BIND:hex(DEADBEEF)}` | the bytes of the hex string | `[]byte` |

Use a bind when the scenario stands for an application that writes through a
driver, because the driver sends a large value in its own way and Oracle logs
that in its own way. Use literals, `TO_CLOB(...) || TO_CLOB(...)` or PL/SQL
(`DBMS_LOB`) when the scenario stands for a SQL script or for explicit LOB
calls. Both are valid, and the redo of the same logical change can differ
between them (the order of `SELECT_LOB_LOCATOR` and `LOB_WRITE` records of
BasicFile differs in some cases), so say in the header which one the scenario
uses and why.

SQL string literals are limited to 4000 characters. Build longer LOB values with
`TO_CLOB(...) || TO_CLOB(...)`, or with `DBMS_LOB.WRITEAPPEND` in a PL/SQL block.

Table names must be at most 25 characters: the runner makes them that short.
An include list with a table name of 31 or more characters publishes no events
at all with this connector, see the notes in the scenario headers.

## Events in `want.jsonl`

```
{"operation":"update","table":"${TABLE}","data":{"BODY":{"len":8000,"sha256":"..."},"ID":"1"}}
```

- `operation` is the `operation` metadata of the message and `table` is the
  `table_name` metadata, with the table name of the scenario replaced by `${TABLE}`.
- `data` is the message payload. The connector publishes the row after the
  change and no old values, so there are none to compare.
- A string in `data` longer than 64 bytes is replaced by
  `{"len":N,"sha256":"..."}` (bytes of the string as published, so for a BLOB the
  base64 text). Shorter strings are literal.
- The SCN, timestamps, transaction ID, `rs_id`, `ssn` and schema name are not
  compared.

The runner knows the output is complete because it inserts a row into a marker
table after `txn.sql`, in another session, and collects events until the
connector publishes that row. The marker event is not part of `want`, so a
scenario that publishes nothing has an empty `want`.

## Matrix

`config.yaml` lists variants. Each value is a scalar or a list, and the runner
runs every combination, each with its own table and connector:

```yaml
lob_enabled: [true, false]   # the logminer.lob_enabled field
storage: [securefile_in_row, securefile_out_of_row, basicfile_in_row, basicfile_out_of_row]
```

`storage` names expand `${LOB_STORAGE}`, for example `securefile_out_of_row` is
`SECUREFILE (DISABLE STORAGE IN ROW)`. Without `storage`, the variant uses
`securefile_out_of_row`. Other storage options need an explicit clause in
`setup.sql`.

When the output differs per variant, a scenario has more than one `want`
section, named `want.lob_enabled=false.jsonl` or
`want.lob_enabled=true,storage=basicfile_in_row.jsonl`. A variant uses the
section whose key=value pairs all match it, preferring the most pairs, and
`want.jsonl` matches every variant.

## Run

The test needs Docker and the Oracle Free image. Run it from the repository root:

```sh
go test ./internal/impl/oracledb/ -run '^TestIntegrationOracleDBCDCLOBScenarios$' -v
# one scenario, one variant
go test ./internal/impl/oracledb/ -run '^TestIntegrationOracleDBCDCLOBScenarios$/^05_/lob_enabled=true,storage=securefile_in_row$' -v
```

A mismatch prints a diff of the want section (`-` want, `+` got).

## Update

`-update` rewrites the `want` sections from the actual output:

```sh
go test ./internal/impl/oracledb/ -run '^TestIntegrationOracleDBCDCLOBScenarios$' -update
```

It writes the smallest set of sections that describes all variants: one
`want.jsonl` when every variant publishes the same, otherwise one section per
value of the dimensions that matter. Read the diff in git. A changed `want` is
only correct if the new output is right. Put a `# NOTE:` in the header when it
is not, and keep the output as it is so that the test still catches a change.

## Not supported: several sessions

`txn.sql` is one session. To interleave sessions (a second transaction that
commits between the statements of the first), a scenario could name sessions in
`txn.sql`, for example `-- session a --` and `-- session b --` lines, and add a
`steps` section such as `a: 1-2`, `b: 1-3`, `a: 3`, where each step runs the
numbered statements of a session on its own connection and transaction. The
runner already holds one connection per transaction, so it would keep a map of
them. The marker row must still be inserted after the last step.
