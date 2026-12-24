# LOB scenarios

Each `*.txtar` file here is one regression test for how `oracledb_cdc` rebuilds
LOB values from LogMiner redo. A file holds the SQL of the scenario and the
rows that a real Oracle database wrote to V$LOGMNR_CONTENTS for it, for each
storage and logging combination the file records.

- `TestLOBScenarios` (`../../lob_scenarios_test.go`) replays the stored rows
  through the miner. It needs no database and runs with the unit tests.
- `TestIntegrationLOBScenarios` (`../../lob_scenarios_integration_test.go`) runs
  the SQL on a real database, reads the redo back through the miner's own
  LogMiner query and row reader, replays it, and checks that the database holds
  the values of `want.json`. It can also rewrite the recording in the file.
- `TestIntegrationLOBScenariosPipeline` (`../../../integration_lob_scenarios_test.go`,
  in package `oracledb`) runs the same files through a real `oracledb_cdc` input
  and compares what the connector publishes with the recording and `want.json`.
  See "Pipeline test" below.

The parser, the SQL expansion, the compact notation and the checks are in the
package `internal/impl/oracledb/lobscenario`, which both packages import. It is
not a `_test.go` file because a test of package `logminer` cannot import package
`oracledb` (which imports `logminer`), and the pipeline test cannot import test
helpers of `logminer`. Nothing in the production code imports it.

## Combinations

A combination is `<storage>.<logging>`, for example `securefile.allcols`. The
redo differs by both, so a file records the ones its scenario is worth running
on, and says which in a `record:` line.

| logging   | table logging                                                 |
|-----------|---------------------------------------------------------------|
| `keyonly` | `ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS` only         |
| `allcols` | `ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`                      |

In `allcols` mode the replay tells the miner that the table has ALL COLUMNS
logging, as the connector finds out at start. In `keyonly` mode it does not,
which makes the miner treat the table as key-only.

| storage             | what it is                                                                  |
|---------------------|-----------------------------------------------------------------------------|
| `securefile`        | `STORE AS SECUREFILE`                                                        |
| `basicfile`         | `STORE AS BASICFILE (DISABLE STORAGE IN ROW)`: no SELECT_LOB_LOCATOR in the redo |
| `basicfile_inrow`   | `STORE AS BASICFILE`                                                         |
| `securefile_cols`   | SECUREFILE, plus columns `created DATE`, `note`, `amount` that appear in WHERE clauses |
| `securefile_prefix` | SECUREFILE, and the transaction starts with an INSERT of an unrelated row into the table |

The variants are defined in `lob_scenarios_helpers_test.go` (`lobStorages`).

## File format

The file is a [txtar](https://pkg.go.dev/golang.org/x/tools/txtar) archive.

The text before the first section is a description, plus these lines:

- `record: <combo> <combo> ...` lists the combinations the file records. Required.
- `known-bug: <combo> <description>`, see below. Optional, one per combination.
- `lob-disabled: <combo> <combo> ...` lists the combinations that the file also
  records with `lob_enabled: false`, see "lob_enabled false" below. Optional.
- `lob-disabled-known-bug: <combo> <description>`, the same as `known-bug` for
  `lob_enabled: false`. Optional, one per combination.
- `lob-column: <column> <CLOB|BLOB>`, the LOB column of the table. Optional, the
  default is `CLOBCOL CLOB`.
- `recorded-on: <Oracle version>`. Written by the recorder, do not edit it.

Sections, in this order:

| section                        | content                                                                  |
|--------------------------------|--------------------------------------------------------------------------|
| `setup.sql`                    | creates the table and seeds rows; runs once per combination, statement by statement, each committed |
| `steps.sql`                    | the transaction under test; runs as one transaction that the test commits |
| `redo.<combo>.jsonl`           | the recorded redo rows of that transaction, one JSON object per line     |
| `messages.<combo>.jsonl`       | what the miner published for the recording, `{"op":..,"data":{..}}` per line |
| `nolob.<combo>.jsonl`          | optional: what the miner published for the recording with `lob_enabled: false`, for the combinations of `lob-disabled:` |
| `ops.<logging>.json`           | optional: the operations of the messages of each row ID, `{"1":["insert","update"]}` |
| `want.json`                    | the correct outcome, see below                                           |

### SQL sections

Statements end with a line that holds only `/`, so PL/SQL blocks work. A
trailing `;` is removed from a statement that is not a block. A statement that
is empty after the placeholders are expanded is dropped. Do not use a line of
the form `-- name --` in SQL, as txtar would read it as a section. The table is
`{{table}}`, with the key `ID` and the LOB column `CLOBCOL` (or the one of
`lob-column:`). Placeholders:

| placeholder               | expands to                                                            |
|---------------------------|-----------------------------------------------------------------------|
| `{{table}}`, `{{schema}}` | `<test schema>.LOBT`, `<test schema>`                                  |
| `{{lob_storage}}`         | the storage clause of the variant, as in `lob (clobcol) {{lob_storage}}` |
| `{{extra_columns}}`       | the extra columns of the variant, at the end of the column list        |
| `{{supplemental_logging}}`| the `ALTER TABLE ... ADD SUPPLEMENTAL LOG DATA` of the logging mode, put it in setup as a statement |
| `{{prefix_insert}}`       | an INSERT of an unrelated row for `securefile_prefix`, otherwise nothing; put it first in steps |
| `{{block_functions}}`     | creates `blk(k, n)` (CLOB) and `blkv(k, n)` (VARCHAR2, n up to 4000)   |
| `{{blob_function}}`       | creates `blkb(k, n)` (BLOB)                                            |
| `{{bind:VALUE}}`          | `:1`, `:2`, ... (numbered per statement), and VALUE is passed to the driver as a bind argument, a string |
| `{{bind_raw:VALUE}}`      | the same, and the argument is `[]byte`                                 |

The value functions give a value of `n` characters in blocks of 250 equal
characters, block `j` being the letter `k+j` of the alphabet (for `blkb`, bytes
`(37k+53j+17) mod 256`). A different `k` gives a different letter at every block,
so a stale or misplaced block shows in the result, and the values stay readable
in compact notation. Call them as `{{schema}}.blk(3, 5000)`.

### Bind arguments

Use `{{bind:...}}` and `{{bind_raw:...}}` when the scenario stands for an
application that writes through a driver: the driver sends a large value in its
own way, and the redo of the same logical change can differ from the redo of a
SQL literal or of `blk(k, n)` (the order of SELECT_LOB_LOCATOR and LOB_WRITE
rows of BasicFile differs in some cases). Use literals, `blk` or PL/SQL
(`DBMS_LOB`) when it stands for a SQL script or for explicit LOB calls. The
value is written in the compact notation of the golden files:

| notation                        | value                                                  |
|---------------------------------|--------------------------------------------------------|
| `{{bind:5000x'A'}}`             | 5000 copies of `A` (any count, also below 16)          |
| `{{bind:'text' + 20x'b'}}`      | segments joined with `+`, `\` and `\'` are escapes in quotes |
| `{{bind:blocks('a', 5000)}}`    | the value of `blk(0, 5000)` (blocks of 250, letter `a` first) |
| `{{bind_raw:2000x41 + 100x43}}` | 2000 bytes `0x41`, 100 bytes `0x43`                    |
| `{{bind_raw:deadbeef}}`         | the bytes of the hex string                            |
| `{{bind_raw:blocks(0x36, 4100)}}` | the value of `blkb(k, 4100)` whose first byte is `0x36` |

A bind works in `setup.sql` too (each statement commits as it is run), and in
`steps.sql` it is passed with the statement inside the scenario's transaction.

The scenarios migrated from the live-pipeline tests have their lengths over
4000 reduced to 4000 plus a fortieth of the excess (20000 becomes 4400). That keeps
the value out of row and in more than one LOB_WRITE, and keeps the order of the
lengths, but shrinks the redo. A value of 4000 or less is not changed.

### redo sections

The rows are what `queryLogMinerContents` hands to the miner, normalised so that
recording again does not change the file when the redo is the same:

- only the rows of the scenario's transaction, which is named `t1`;
- the schema is replaced by `SCEN`, also inside `sql_redo`;
- `scn` is 1 for START, 3 for COMMIT and 2 for the rows between (the real
  values change with the load on the database, the miner does not use them to
  rebuild values);
- `rs_id` is replaced by its rank among the distinct values (the miner only
  compares it for equality and order);
- `ssn` is kept; timestamps and user names are dropped;
- `sql_redo` is verbatim, continuation rows already joined.

### messages sections

The messages the replay publishes today. Long values are written in compact
notation: `blocks('a', 5600)` for the values of `blk`, otherwise runs of one
character as `NxC`, for example `7000x'b' + 8000x'a'`; for a BLOB
`blocks(0x36, 4100)` or runs as `NxHH` and other bytes as hex. They pin the
behaviour: a change in the miner that changes what it publishes fails the test,
and the diff shows how. They are a record of current behaviour, which may be
wrong, see `known-bug`.

### want.json

A JSON object from row ID to what the messages must deliver for it. The check is
the same in every combination. An entry is one of:

- a string: the last message that carries the LOB column under that ID carries
  this value (compact notation);
- `null`: it carries NULL;
- an object with these fields (`value` is the same string or `null`):
  - `value`: the value the row holds. The integration test compares it with the
    database. The delivery is checked against it unless `insert` or `anywhere`
    says where it is delivered;
  - `deleted`: the row is deleted, so the last message of the ID is a delete
    and the database has no such row;
  - `unwritten`: the row moved onto the ID and its LOB was not written, so the
    last message of the ID is an update that has no LOB value;
  - `insert`: `{"id":"150","nth":1}`, the value is delivered by the nth INSERT
    of another ID, as the row was inserted and moved in one transaction and a
    key update names no old key;
  - `anywhere`: the first character (or byte, in hex) of the value, the value is
    delivered by the last message of any ID whose value starts with it, for a
    row that moved and was rewritten;
  - `final`, `final_allcols`, `final_keyonly`: other columns, as `{"NAME":"x"}`.
    The non-NULL values of the messages of the ID, merged in order, must be
    these. `final` applies to both loggings, the others to one. Times are
    written `2026-12-14 17:03:29.73448`, a long string in compact notation. The
    integration test compares them with the database too (not for a deleted row).
    A `deleted` entry also requires that the DELETE carries no LOB value.
    With only these fields and no `value`, only the columns are checked.

The tests also check, for every file, that the parser reads the WHERE clause of
each SELECT_LOB_LOCATOR completely (no "Partially parsed WHERE clause" or
"Failed to parse SELECT_LOB_LOCATOR" log line), and replay every `allcols`
recording a second time through a miner that is not told the logging of the
table, which treats the table as key-only. That replay must deliver the same
`want.json`. It is what the connector does when it cannot find out the logging
of a table, and it keeps the coverage of ALL COLUMNS redo through the key-only
code path.

`ops.<logging>.json` adds a check of the shape of the output: the IDs in it are
all the IDs that have messages, and each has exactly those operations in order.
It is checked for the combinations of that logging.

## lob_enabled false

`lob_enabled: false` makes the miner drop SELECT_LOB_LOCATOR, LOB_WRITE and
LOB_TRIM rows from its query (see `NewMiner`), skip LOB handling, and, by the
documentation of the field, publish the LOB columns with no value. A file that
lists a combination in `lob-disabled:` records what the miner publishes for it
in this mode, in `nolob.<combo>.jsonl`. It has no redo of its own: the replay
takes the redo of `redo.<combo>.jsonl` without its LOB rows
(`lobscenario.WithoutLOBOps`), and the integration test checks that this is the
redo that the query of a miner with `lob_enabled: false` returns on a real
database (the `rs_id` rank is left out, as the removed rows shift it).

The checks are the golden messages, and that no message carries a LOB column
that is neither NULL nor empty, as the field says. A combination where one does
carries a `lob-disabled-known-bug:` line, and the test then asserts that one
still does. In practice these are the combinations where Oracle logs the value
inline in an UPDATE (a small value, or the first fragment of a BLOB), so the
miner cannot tell it from a column change.

It is on for the files ported from the live-pipeline tests (`app_*`, `bind_*`,
`trim*`, `blob_committed_row_update_empty_then_append`) and for a few
representative older ones: an insert, a LOB-only update of a committed row, a
column and LOB update, a write then delete, and trims. The sections are small
(the LOB columns are mostly empty), but a file that records them for all its
combinations grows by a few hundred bytes per combination.

## known-bug

`known-bug: <combo> <description>` says that the scenario is a known bug in that
combination: the miner does not deliver what `want.json` says. The test then
asserts the opposite, that it still does not. When a fix makes the replay
correct, the test fails with a message saying so; remove the line (and record
again, as the messages change). Without a `known-bug` line a combination must
deliver `want.json`. A mismatch of a known-bug combination is logged by the
integration test with the row ID, what was wanted and what was delivered.

## Pipeline test

`TestIntegrationLOBScenariosPipeline` runs each file through a real
`oracledb_cdc` input, built with the stream builder like the other
`integration_*_test.go` tests of package `oracledb`. For each file and each
combination it records (all storage variants), and once more with
`lob_enabled: false` for each combination of `lob-disabled:`, it creates the
table in its own schema, starts a connector for the table and for a marker table,
runs `steps.sql` as one transaction, then inserts a row into the marker table in
another session. The marker commits after the scenario, so the connector
publishes it after the scenario's messages, and the test collects messages until
it sees it. Up to six connectors run at the same time (737 connectors, all
combinations of all files, took 6.5 minutes on a laptop, container start
included). It reads the same files, there is no second
copy.

What it compares:

- The messages of the table with `messages.<combo>.jsonl` (`nolob.<combo>.jsonl`
  for `lob_enabled: false`): the operation and the data of each message, in
  order. Not comparable: the SCN, the transaction ID and the timestamps, which
  the recording normalises or drops. The connector adds a NULL for every column
  of the table that the redo does not carry (`batchPublisher.Publish`), so the
  columns that are NULL are left out of both sides first. This also means that
  an UPDATE under `keyonly` logging that changes only `TAG` reaches a consumer
  with `CLOBCOL: null`, which a consumer cannot tell from a LOB set to NULL.
- `want.json` (`lob_enabled: true`), on the connector's messages with those
  filler NULLs removed (`lobscenario.ShapeLike`), and for a `known-bug`
  combination that it still is not delivered. The recorded bugs are the miner's,
  and the connector shows each of them in the same combinations: the messages of
  the connector are the messages of the miner replay.
- With `lob_enabled: false`, that no LOB value is published
  (`lob-disabled-known-bug` combinations the opposite).

The test does not check the database: `TestIntegrationLOBScenarios` checks that
`want.json` is what the database holds. `LOB_SCENARIOS_ONLY` selects files as
for that test. `LOB_SCENARIOS_PIPELINE_STORAGES` selects storage variants: a
comma separated list of names, or `all` (default `all`).

```
TESTCONTAINERS_RYUK_DISABLED=true \
  go test -tags integration -run '^TestIntegrationLOBScenariosPipeline$' -v ./internal/impl/oracledb/
```

## Adding a scenario

1. Create `<name>.txtar` with a description, a `record:` line, `setup.sql`,
   `steps.sql` and `want.json`, as in the existing files. Add `known-bug` lines
   for the combinations where you know the connector is wrong.
2. Record it (below).
3. Check the diff of the file: `messages.*.jsonl` must show the behaviour you
   expect, wrong in a `known-bug` combination and right otherwise. The
   integration test has already checked that `want.json` is what the database
   holds.

## Recording

Docker is needed. The integration test starts the shared Oracle Free container.

```
TESTCONTAINERS_RYUK_DISABLED=true LOB_SCENARIOS_UPDATE=1 \
  go test -run '^TestIntegrationLOBScenarios$' -v ./internal/impl/oracledb/logminer/
```

This rewrites `redo.*`, `messages.*` and `recorded-on` of every scenario file.
Set `LOB_SCENARIOS_ONLY` to a comma separated list of substrings of file names
to record some of them, for example `LOB_SCENARIOS_ONLY=keyonly_`.
`LOB_SCENARIOS_UPDATE=nolob` writes only the `nolob.*` sections, from the redo
already stored in the file, and leaves `redo.*` and `messages.*` as they are:
use it to add `lob-disabled:` to an existing file without re-recording its redo. Without
`LOB_SCENARIOS_UPDATE` the same command only checks: it runs the SQL, replays
the fresh recording and applies the same assertions as the unit test. It logs,
and does not fail on, a difference between the fresh recording and the stored
one, because Oracle does not always write the chunks of a LOB in the same order.

## Hand-built redo

`lob_values_test.go` keeps the hand-built cases whose redo Oracle did not emit
for the SQL that was tried, or that are about the order of chunks or redo
positions, which a recording cannot pin. Where a recording of the SQL exists
(files `hb_*`) it is here, with the outcome it delivers. See the comments of
`TestLOBValues*`.

## What stays in Go

The live-pipeline tests in `internal/impl/oracledb` (`integration_lob_values_test.go`
and `integration_lob_random_test.go`) keep the random scenario generator and
these scenarios, which exercise the whole connector, including the batcher that
these files do not:

- the three scenarios with ten rows that differ in which of four columns are
  NULL, whose redo is ten times the size of a normal scenario;
- five scenarios that rewrite or move large values four or more times
  (`two rows interleaved updates`, `insert large then tag then rewrite then tag
  back then rewrite`, `key reused twice in one transaction`, and two rekey
  scenarios): recorded for all combinations they are 115 to 150 KB each;
- one BLOB scenario.

Keep a file under about 100 KB. The size is about the sum of the lengths of
the LOB values written, times the number of combinations.
