# lobscenario

Helpers for the file-driven LOB scenario tests of `oracledb_cdc`: the parser of
the scenario files, the SQL placeholders, the redo and message encoding, and the
checks. Only tests import this package.

The scenario files are in
[`../logminer/testdata/lob_scenarios`](../logminer/testdata/lob_scenarios). The
[README there](../logminer/testdata/lob_scenarios/README.md) describes the file
format and how to write a scenario. This page is about running the tests.

## The tests

Three tests read the same files:

| Test | Package | Needs Docker | What it checks | Time |
|---|---|---|---|---|
| `TestLOBScenarios` | `internal/impl/oracledb/logminer` | no | Replays the recorded redo through the miner and compares the messages with the recording and with `want.json`. | about 1 s |
| `TestIntegrationLOBScenarios` | `internal/impl/oracledb/logminer` | yes | Runs the SQL on Oracle, and checks that the redo still matches the recording and that `want.json` matches the database. | about 2.5 min |
| `TestIntegrationLOBScenariosPipeline` | `internal/impl/oracledb` | yes | Runs each scenario through a real `oracledb_cdc` input and compares what it publishes with the recording. | about 6.5 min |

Run every command below from the repository root.

## Unit replay

```sh
go test -count=1 -run '^TestLOBScenarios$' ./internal/impl/oracledb/logminer/
```

One scenario, or one storage and logging combination of it:

```sh
go test -count=1 -v -run '^TestLOBScenarios$/^trimonly_clob_to_100$' ./internal/impl/oracledb/logminer/
go test -count=1 -v -run '^TestLOBScenarios$/^trimonly_clob_to_100$/^securefile.keyonly$' ./internal/impl/oracledb/logminer/
```

The `lob_enabled: false` replays are subtests named
`lob_enabled=false/<storage>.<logging>`.

## Integration tests

Both need Docker. Each starts its own Oracle Free container and removes it at
the end. Both need the `integration` build tag and a `-run` filter that names
the test: without the filter the test is skipped.

Redo still matches Oracle:

```sh
TESTCONTAINERS_RYUK_DISABLED=true go test -tags integration -count=1 -v -timeout 60m \
  -run '^TestIntegrationLOBScenarios$' ./internal/impl/oracledb/logminer/
```

Real connector end to end:

```sh
TESTCONTAINERS_RYUK_DISABLED=true go test -tags integration -count=1 -v -timeout 60m \
  -run '^TestIntegrationLOBScenariosPipeline$' ./internal/impl/oracledb/
```

`TESTCONTAINERS_RYUK_DISABLED=true` is only needed where the testcontainers
cleanup container cannot start, which is common on a laptop.

## Environment variables

| Variable | Tests | Effect |
|---|---|---|
| `LOB_SCENARIOS_ONLY` | both integration tests | A comma separated list of substrings. Only the files whose name contains one of them run, for example `LOB_SCENARIOS_ONLY=trimonly_,bind_`. |
| `LOB_SCENARIOS_UPDATE=1` | `TestIntegrationLOBScenarios` | Stores the fresh redo and the messages it replays to in the file, instead of comparing. |
| `LOB_SCENARIOS_UPDATE=nolob` | `TestIntegrationLOBScenarios` | Writes only the `nolob.*` sections, from the redo already in the file. |
| `LOB_SCENARIOS_PIPELINE_STORAGES` | `TestIntegrationLOBScenariosPipeline` | A comma separated list of storage variants to run, or `all`, which is the default. The variants are `securefile`, `basicfile`, `basicfile_inrow`, `securefile_cols` and `securefile_prefix`. |

The unit replay reads none of them. Select scenarios there with `-run`.

A faster pipeline run, one storage variant and some of the files:

```sh
TESTCONTAINERS_RYUK_DISABLED=true LOB_SCENARIOS_PIPELINE_STORAGES=securefile LOB_SCENARIOS_ONLY=trim \
  go test -tags integration -count=1 -v -timeout 60m \
  -run '^TestIntegrationLOBScenariosPipeline$' ./internal/impl/oracledb/
```

## Recording a scenario

1. Write the `.txtar` file: the header, `setup.sql`, `steps.sql` and
   `want.json`. See the
   [format README](../logminer/testdata/lob_scenarios/README.md).
2. Record it on Oracle:

   ```sh
   TESTCONTAINERS_RYUK_DISABLED=true LOB_SCENARIOS_UPDATE=1 LOB_SCENARIOS_ONLY=my_new_case \
     go test -tags integration -count=1 -v -timeout 60m \
     -run '^TestIntegrationLOBScenarios$' ./internal/impl/oracledb/logminer/
   ```

3. Read the diff of the file in git. The recorded messages are what the
   connector does today, which is not always what is right: `want.json` is what
   the database holds, and a delivery that differs from it needs a `known-bug:`
   line.
4. Run the unit replay, then the pipeline test with `LOB_SCENARIOS_ONLY` set to
   the new file.

## When a test fails

- **`TestLOBScenarios` fails:** the miner now publishes something else for redo
  that has not changed. The failure prints a diff of the messages. If the new
  output is right, record the file again and check the diff. If the file has a
  `known-bug:` line and the delivery is now correct, remove the line.
- **`TestIntegrationLOBScenarios` fails on the redo:** Oracle now produces
  different redo for the same SQL, for example after an image update. Record
  again and read the diff of the `redo.*` sections.
- **`TestIntegrationLOBScenariosPipeline` fails while the other two pass:** the
  connector and the miner replay disagree, so the cause is outside the miner's
  handling of one transaction: mining windows, batching or publishing.
