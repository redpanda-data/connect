# Schema scenarios for `oracledb_cdc`

Each `*.txtar` file is one scenario. `TestIntegrationOracleDBCDCSchemaScenarios`
(`integration_schema_scenarios_test.go`) runs every file against one shared
Oracle container and checks that the connector publishes the same schema and the
same values for a row in every phase. A scenario is a table (the columns of one
type family, or a wide table), one row, and optionally some changes to it.

The suite is the file-driven companion of the data type tests in
`integration_datatypes_test.go` and `integration_test.go`. It shares the txtar,
SQL splitting, matrix and `-update` code with the LOB suite (`testdata/lob`).

## Phases

For every variant of the scenario the runner makes a table of its own and does
this:

| Phase | What the runner does | Source of the schema |
|---|---|---|
| `snapshot` | Runs `rows.sql` with `${ID}` = 1 before the connector starts. The snapshot publishes the row. | Column metadata of the snapshot query |
| `insert` | Once streaming, runs `rows.sql` with `${ID}` = 2. LogMiner publishes the row. | The snapshot's schema, still cached in the process |
| `update`, `delete` | Then runs `changes.sql`, if the file has one, with `${ID}` = 2. A second event of the same operation is `update#2`. | The same cache |
| `restart` | Stops the connector once its checkpoint is written, starts it again (it does not snapshot) and runs `rows.sql` with `${ID}` = 3. | `ALL_TAB_COLUMNS`, because no snapshot seeds the cache |

The `restart` phase matters: within one process the streaming events reuse the
schema that the snapshot seeded, so the catalog mapping would never show in a
published message. A phase that publishes no event for the row is recorded as
`(no event published)`.

For each phase the runner records the `schema` metadata (without the
fingerprints of the nodes, with the table name replaced by `${TABLE}`) and its
root fingerprint. For `snapshot`, `insert` and `restart` it also records the
published row, without the `ID` column.

## File format

The text before the first `-- section --` marker is a comment. Say what the
scenario covers and what the correct output is (`Intended:`). Start a `# NOTE:`
paragraph when the recorded output is wrong or surprising.

| Section | Required | Content |
|---|---|---|
| `config.yaml` | no | The matrix, see below. |
| `setup.sql` | no | Runs once, before everything else, with autocommit. Creates the table. Must not use `${ID}`. |
| `rows.sql` | yes | Inserts one row. Runs once per phase with a different `${ID}`. Use fixed values (no `SYSDATE`), so that the values are comparable. |
| `changes.sql` | no | Runs once while streaming, with `${ID}` = 2. Usually an `UPDATE` and a `DELETE`. |
| `want.schema*.jsonl`, `want.values*.jsonl` | yes | The golden output, see below. |

Placeholders in `setup.sql`, `rows.sql` and `changes.sql`: `${SCHEMA}`,
`${TABLE}` (the table of this scenario and variant, create it in `setup.sql`),
and `${ID}` (the number of the phase, in `rows.sql` and `changes.sql`). The
runner enables supplemental logging for the table. The SQL syntax and the
`${BIND:...}` placeholders are the same as for the LOB scenarios, see
`testdata/lob/README.md`.

The column named `ID` is the key of the row. Its value is the phase number, so
the value comparison skips it. Name the key column `ID`. For a composite key,
make the other parts constant.

Table names must be at most 25 characters, and the runner makes them that
short.

## Matrix

`config.yaml` lists connector settings that change what is published. Each value
is a scalar or a list, and the runner runs every combination, each with its own
table:

```yaml
unbounded_number_handling: [precise, float64]   # the unbounded_number_handling field
lob_enabled: [true, false]                      # the logminer.lob_enabled field
```

An unknown key is an error. A setting that the file does not list has the
default of the connector.

## Golden sections: parity or divergence

Two kinds of section, `schema` and `values`. A section is named
`want.KIND[.PHASES][.SELECTOR].jsonl`.

- **One section per kind, no `PHASES`** (`want.schema.jsonl`,
  `want.values.jsonl`): every phase published the same thing. **This is
  parity.** A scenario that only has such sections has no divergence between
  snapshot and streaming.
- **Several sections for a kind, named by phases** (`want.values.snapshot.jsonl`
  and `want.values.insert+restart.jsonl`): the phases in each name published the
  same thing, and the groups differ. **This is a known divergence.** Review it
  as a defect of the connector, not as a feature. The same applies to a schema
  fingerprint that differs between phases that have the same schema text: the
  section is then split with identical content in both halves.
- `SELECTOR` (`unbounded_number_handling=float64`, or
  `unbounded_number_handling=float64,lob_enabled=false`) limits a section to the
  variants that match all its pairs. The most specific section wins. A file
  writes the smallest set of selectors that describes all variants.

The test fails when the phases of a variant differ and the header has no
`# NOTE:`, so a divergence cannot be recorded by `-update` without a comment
that explains it. The log of a variant lists each divergence field by field
(`DIVERGENCE [variant] schema snapshot -> insert: column X: ... vs ...`).

### Format of the sections

A `schema` section has one JSON line per schema node, parent first and children
indented by two spaces. A `values` section is one JSON line, with sorted keys.
Numbers stay numbers and strings stay strings, so a phase that publishes `1.5`
where another publishes `"1.5"` differs. A string longer than 64 bytes is
replaced by `{"len":N,"sha256":"..."}`.

## Run

The test needs Docker and the Oracle Free image. Run it from the repository root:

```sh
go test ./internal/impl/oracledb/ -run '^TestIntegrationOracleDBCDCSchemaScenarios$' -v
# one scenario, one variant
go test ./internal/impl/oracledb/ -run '^TestIntegrationOracleDBCDCSchemaScenarios$/^05_/lob_enabled=false$' -v
```

A mismatch prints a diff of the sections (`-` want, `+` got). The names of the
sections in the diff say which phases are meant.

## Update

`-update` rewrites the `want` sections of every file from the actual output
(this flag also rewrites the LOB scenarios, if they run):

```sh
go test ./internal/impl/oracledb/ -run '^TestIntegrationOracleDBCDCSchemaScenarios$' -update
```

Read the diff in git. A changed golden is only correct if the new output is
right. When it is not, keep the output as it is (so that the test still catches
a change) and put the explanation in a `# NOTE:`.

## What is not covered

- The columns the connector does not publish at all: `XMLTYPE` cannot be created
  in the Oracle Free Lite image (ORA-00600, XDB is missing), and `BFILE`,
  `VECTOR` and user-defined types are not tested.
- A change of the table while the connector runs (`ALTER TABLE`). See
  `TestIntegrationOracleDBCDCSchemaColumnAdded`.
- CDB mode (`pdb_name`). The scenarios run against the PDB the other suites use.
- Several rows per phase, and transactions that span phases.
- Whether the schema is compatible with a Schema Registry encoding.
