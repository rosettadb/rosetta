# Rosetta V3: plan and progress

This file is the single place to see what V3 covers, what is done and what comes next.
Decisions taken along the way are in `V3_DECISIONS.md`.

**State: all phases are done.** Phases 0–6 (first round) were committed and pushed by the owner.
Phases 7–13 (second round, agreed 2026-12-25) are finished and sit in the working tree, not
committed. Open points that need a person are listed in `V3_DECISIONS.md` under "For you to check".

**To resume after an interruption:** read "Working rules", then go to "Status" and continue
from the first phase that is not marked DONE. Each phase lists its own steps with checkboxes.

## What V3 is

1. CLI: errors no longer shown as stack traces, cleaner output.
2. Java and build: newer Java, simpler and less error-prone build.
3. Drivers: updated to current versions (newer drivers must actually work on the bundled runtime).
4. Testcontainers: updated, plus new ones where a usable container exists.
5. New feature: `transfer`. Moves data from a source database to a target database with
   pluggable value converters (one default, specific overrides).

Out of scope, by agreement: Spark generation (`generate`), the legacy `dbt` command,
the AI/query part, automatic creation of target tables (run `apply` first).

## Working rules

- Git commands are not available to the assistant in this setup. Nothing is committed;
  all changes are left in the working tree on `develop` for review.
- Work only inside the project folder and the temp folder. Gradle's cache is redirected:
  `export GRADLE_USER_HOME="$TMPDIR/rosetta-v3/gradle-home"`.
- Always run Gradle with `--no-daemon` so no process is left behind.
- One test or app run at a time. Every run has a hard time limit (unit runs 5 minutes,
  container runs 15, builds 10). When a limit hits: kill the run, check no Gradle, Java or
  test container is left, read the log for the cause. Fix the cause and run once more, or
  write it down in `V3_DECISIONS.md` and move on. Never re-run a hung run blindly.
- Second round (phases 7–13) runs hands-free: no stopping to ask. Where a fallback is
  needed, take it and record it in `V3_DECISIONS.md`.
- Breaking changes are allowed in V3 (agreed 2026-12-25); backwards compatibility is not a reason to hold back.
- Any Gradle task that publishes (`publishToMavenLocal`) must be given
  `-Dmaven.repo.local="$TMPDIR/rosetta-v3/<folder>"`. Without it Gradle writes into the Maven
  folder of the home directory (this happened once in the third round, D70).
- No loops in tests or diagnostic scripts. Test fixtures are small and fixed.
- Stability over edge cases. Do not build what is not needed yet.

## Commands

```
export GRADLE_USER_HOME="$TMPDIR/rosetta-v3/gradle-home"
export JAVA_HOME="$TMPDIR/rosetta-v3/jdk21/jdk-21.0.13.1+2/Contents/Home"   # Java 21, unpacked in temp
./gradlew --no-daemon :<module>:test          # one module at a time
./gradlew --no-daemon :cli:test --tests '<class>'
./gradlew --no-daemon :binary:runtime         # bundled runtime for all four platforms
binary/build/image/binary-mac_aarch64/bin/rosetta --version
```

If the temp folder was wiped: download Temurin 21 for this machine into
`$TMPDIR/rosetta-v3/jdk21` again (any Java 17+ can start Gradle; it fetches Java 21 itself).

Tests are run with a small init script kept in the temp folder so that test side effects
stay out of the home folder:

```
export ROSETTA_V3_TEST_HOME="$TMPDIR/rosetta-v3/test-home"
./gradlew --no-daemon -I "$TMPDIR/rosetta-v3/init.gradle" :cli:test --tests '<class>'
```

If the temp folder was wiped, recreate `init.gradle` with:

```
allprojects { tasks.withType(Test).configureEach {
  def home = System.getenv('ROSETTA_V3_TEST_HOME'); if (home) { systemProperty 'user.home', home } } }
```

## Status

| Phase | Title | Status |
|---|---|---|
| 0 | Plan, decisions log, baseline | DONE |
| 1 | Java, Gradle and bundled runtime | DONE |
| 2 | Driver updates | DONE |
| 3 | Testcontainers | DONE |
| 4 | CLI errors and output | DONE |
| 5 | `transfer` module and command | DONE |
| 6 | Docs, CI, final verification | DONE |
| 7 | Quick fixes (AI query, Java 21 libraries, leftovers) | DONE |
| 8 | Drivers list (Kinetica latest, one list) | DONE |
| 9 | Driver loading: each driver as its own group | DONE |
| 10 | BigQuery: Google's driver against the emulator | DONE (switched) |
| 11 | Schema translation (precision, scale, length, narrowing rows) | DONE |
| 12 | Transfer (MySQL streaming, generated/identity columns, self-referencing keys) | DONE |
| 13 | Wrap-up: full test run, docs | DONE |
| 14 | Third round: setup scripts, Linux ARM, telemetry off, open translation decisions | DONE |
| 15 | Fourth round: what Rosetta Studio's Transfer screen needs | DONE |

## Phase 0: plan, decisions log, baseline

- [x] Write this plan and `V3_DECISIONS.md`
- [x] Record what builds and passes today, before any change (see "Baseline" below)

### Baseline

Recorded 2026-12-24 on the untouched code (Gradle 7.3.1, Java 11):

- Everything compiles.
- Unit tests pass: `ddl` 204 (10 skipped by design), `translator` 3, `queryhelper` 2,
  `cli` `EnvVariableTest` 2.
- Container tests cannot start: Testcontainers 1.17.5 is rejected by Docker 29
  (HTTP 400, its API version is below Docker's minimum). This is why they fail everywhere
  with a current Docker, not a problem in the tests themselves.
- `common`, `source`, `diff`, `test` have no tests of their own.

## Phase 1: Java, Gradle and bundled runtime

Goal: a current Java, a current Gradle, a bundled runtime that behaves like a normal Java
install so any driver dropped into `drivers/` works, and one place for the version number.

- [x] Look up current versions (Gradle, plugins, JDK builds for the four platforms)
- [x] Upgrade Gradle wrapper (7.3.1 → 9.9.4) and fix build scripts for it
- [x] Move the bundled runtime to Java 21 with a full module set (12 → 44 modules)
- [x] Bytecode level for the library modules: stays Java 11 (see D8)
- [x] Version number in one place (`build.gradle`), read by the CLI at run time
- [x] Clean up logging dependencies (one backend, only in `cli`)
- [x] All existing unit tests pass on the new setup (ddl 204, translator 3, queryhelper 2, cli config 2)
- [x] Runtime image builds for all four platforms; `rosetta --version` runs from it
- [x] Standalone jar runs; all modules publish locally with sources and docs jars

Left for Phase 6: CI workflows, `jitpack.yml` and `Dockerfile` still mention Java 11 / Gradle 7.5.

## Phase 2: driver updates

- [x] Look up current driver versions and verify every download link (all 12 return 200)
- [x] Update `cli/src/main/resources/drivers.yaml` (DuckDB and Databricks added at positions 11 and 12)
- [x] Update the bundled driver list in `binary/build.gradle`
- [x] Update the driver versions the tests compile against
- [x] Check each updated driver loads on the new bundled runtime (all 12 register, side by side)
- [x] Real connection through the built CLI: Postgres 16, MySQL 8.0, DuckDB, Spanner emulator

## Phase 3: Testcontainers

- [x] Update Testcontainers (1.17.5 → 2.0.5) and JUnit (5.7 → 5.14)
- [x] Postgres: 7 tests pass
- [x] MySQL: class re-enabled, 7 tests pass (including `testApply`, which had been switched off)
- [x] Oracle: moved to the `gvenzl/oracle-free` image (runs on Apple Silicon and Intel), 7 tests pass
- [x] SQL Server: 7 tests pass (Intel-only image, runs under emulation on this machine)
- [x] Redshift emulator test re-enabled, 7 tests pass. DB2 test is opt-in (`ROSETTA_TEST_DB2=true`), not run here (D35)
- [x] New: DuckDB extraction and transfer test (no container needed), 2 tests; it exposed and led to the DuckDB extractor fix (D34)
- [x] Spanner: checked by hand against the emulator through the built CLI; no permanent test (D36)
- [x] New: transfer tests between Postgres and MySQL (Phase 5)

## Phase 4: CLI errors and output

- [x] One central error handler (`ErrorHandler`): short message by default, stack trace only with `--verbose`
- [x] Clean log format (message only; warnings prefixed; detail only in verbose); quiet third-party noise
- [x] Command name shown as `rosetta` in help
- [x] Hint when no JDBC driver is installed for a connection
- [x] Unit tests for the error handler (5)
- [x] Checked by hand with the built CLI against a real Postgres container

## Phase 5: `transfer` module and command

Agreed design:

- New module `transfer`, depending only on `common`. Thin CLI command on top:
  `rosetta transfer -s <source> -t <target>`.
- The translation matrix is not involved. Converters are chosen from what the two live
  databases report: source database + column type, target database + column type.
- One default converter (plain JDBC). Overrides declare up to four things: source database,
  source type, target database, target type. Most specific match wins.
- An exact-pair override gets the source `ResultSet` and target `PreparedStatement` directly.
- Target tables must already exist (`apply` first). Table by table, streamed read, batched
  insert. No resume, no parallel tables, no append/merge.
- A value that does not fit stops that table and is reported with column, types and value.
- No converters shipped up front beyond the default; add only what tests show failing.

Steps:

- [x] Module skeleton, converter interface, annotation, registry with the lookup order
- [x] Default converter
- [x] Transfer engine (`DefaultTransfer`)
- [x] CLI command `transfer` in `Cli.java` (`rosetta transfer -s <source> -t <target> [--batch-size N]`)
- [x] Unit tests (37): registry order and rules, engine against in-memory H2, built-in converters
- [x] Integration tests with real databases in containers: `cli/src/test/java/integration/TransferIntegrationTest.java` (Postgres 16 → MySQL 8.4 and back, 2 tests)
- [x] Converters for the cases the real runs showed failing (in `transfer/.../converters/`): Postgres money; Postgres inet → MySQL INT UNSIGNED; MySQL YEAR; MySQL BIT → Postgres bit
- [x] Default converter hardened after the real runs: numbers go to the database unchanged, lost decimal places are refused, meaningless combinations (date into number) are refused, plain timestamps are read as date-and-time
- [x] Tried by hand through the built CLI in both directions with one table per column type (31 Postgres types, 28 MySQL types); results are in `V3_DECISIONS.md`

Files: `transfer/src/main/java/com/adaptivescale/rosetta/transfer/` (`Transfer`, `TransferFactory`,
`DefaultTransfer`, `TransferOptions`, `TransferResult`, `TableTransferResult`) and its
`converter/` package (`ValueConverter`, `DefaultValueConverter`, `RosettaConverter`,
`ConverterRegistry`, `ColumnConverter`, `ColumnInfo`). Tests are in
`transfer/src/test/java/com/adaptivescale/rosetta/tests/transfer/`.

## Phase 6: docs, CI, final verification

- [x] `docs/markdowns/transfer.md` (new), README, `drivers.md`, `download_drivers.md`
- [x] CI workflows use `./gradlew` and Java 21; `jitpack.yml` asks for Java 21
- [x] Dockerfile moved to a glibc base image; built and run locally (D37)
- [x] Full test pass, module by module: ddl 204 (10 skipped by design), translator 3,
      queryhelper 2, transfer 37, cli 54 (47 passed, 7 DB2 tests skipped as opt-in)
- [x] Release zips for all four platforms and a with-drivers bundle build; names match the release script
- [x] Library publishing path (what JitPack runs) works without `cli` and `binary`
- [x] End-to-end run of the built CLI (help, drivers, validate, extract, apply, diff, transfer)
- [x] Final summary at the top of `V3_DECISIONS.md`

Not done, on purpose: nothing was committed (git is not available to the assistant here).

## Second round (phases 7–13)

Agreed 2026-12-25 after review of the first round. Each phase ends with its own test before
the next one starts.

## Phase 7: quick fixes

- [x] AI query: a non-SELECT statement is returned to the user, not executed; the connection is closed
- [x] Library modules compile for Java 21 (same as the bundled runtime)
- [x] Gradle 10 deprecation warning in the with-drivers bundle task (gone; two remain from inside the runtime plugin)
- [x] CI action versions (`checkout`, `setup-java`, `docker/login-action`)
- [x] README install links follow the release version

## Phase 8: drivers list

- [x] Kinetica: latest 7.2 driver; tried against the Kinetica developer image
      (fallback if the image will not start here: driver updated, checked that it loads, recorded)
- [x] `drivers.yaml` is the only driver list; the with-drivers bundle build reads it

## Phase 9: driver loading

Design: each driver loads as its own group. A group is one jar in the drivers folder, or one
subfolder with the driver jar and its dependency jars. Nothing is hardcoded: any jar that
carries the standard JDBC driver marker is found, and the driver that accepts the URL is used.

- [x] Loader for the drivers folder (groups, discovery, lookup by URL)
- [x] Launcher scripts no longer put driver jars on the classpath
- [x] `drivers --download` and the with-drivers bundle put each driver in its own subfolder
- [x] Library use stays as it is (drivers on the application classpath still work)
- [x] Unit test for the loader
- [x] Each of the 12 drivers tried through the built CLI
      (fallback for a driver that fails in its own group and cannot be fixed: it keeps loading the old way)

## Phase 10: BigQuery

- [x] Try Google's own JDBC driver against the BigQuery emulator image
- [x] If it works: switch, adapt extraction and the BigQuery matrix rows. If not: stay on Simba (recorded)

## Phase 11: schema translation

- [x] Generated DDL carries precision, scale and length for every target, capped at the target's limits
- [x] Matrix rows that narrow a type are fixed; every changed row is listed in `V3_MATRIX_CHANGES.md`
- [x] `cidr`, `inet`, `interval` and the Postgres geometric types go to text; the `inet` converter is removed
- [x] ddl tests updated to the new output

## Phase 12: transfer

- [x] MySQL source streams row by row without any URL setting (one ordinary small-table test, no stress test)
- [x] Generated columns are left out of the insert
- [x] Identity columns: Postgres, SQL Server, Oracle
- [x] Self-referencing and circular foreign keys: dropped, loaded, re-created (using the DDL module)

## Phase 13: wrap-up

- [x] Full test run, module by module, one process at a time, each with a time limit
- [x] Docs updated (`transfer.md`, `drivers.md`, `download_drivers.md`, README)
- [x] `V3_PLAN.md` and `V3_DECISIONS.md` updated; table of every run with result and time


### Every build and test run of the second round

Each run had a hard time limit (unit runs 5 minutes, container runs 15, builds 10 to 25).
None reached its limit, hung or was killed.

| Run | What | Result | Time |
|---|---|---|---|
| p7-qh | `:queryhelper:test` | passed | 5s |
| p9-compile | `compileJava compileTestJava` | passed | 8s |
| p9-common-test | `:common:test` | passed | 3s |
| p9-runtime | `:binary:runtime` | passed | 21s |
| p9-runtime2 | `:binary:runtime` | passed | 7s |
| p9-runtime3 | `:binary:runtime` | passed | 7s |
| p8-runtime | `:binary:runtime` | passed | 6s |
| p8-bundle | `:binary:runtimeZipWithDrivers_mac_aarch64 --warning-mode all` | passed | 10s |
| p11-compile | `:ddl:compileJava` | passed | 3s |
| p11-ddl-test1 | `:ddl:test` | failed as expected: 23 expectations still had the old unsized output | 3s |
| p11-ddl-test2 | `:ddl:test` | failed: 3 expectations left to update by hand | 4s |
| p11-ddl-test3 | `:ddl:test` | passed | 3s |
| p11-ddl-test4 | `:ddl:test --tests *ColumnSizeTest` | passed | 3s |
| p11-unit | `:translator:test :ddl:test :transfer:test :common:test` | passed | 5s |
| p11-transfer-it | `:cli:test --tests integration.TransferIntegrationTest` | passed | 11s |
| p11-runtime | `:binary:runtime` | passed | 6s |
| p11-ddl-test5 | `:ddl:test` | passed | 4s |
| p11-runtime2 | `:binary:runtime` | passed | 6s |
| p11-unit2 | `:translator:test :ddl:test :transfer:test` | passed | 3s |
| p11-runtime3 | `:binary:runtime` | passed | 6s |
| p12-compile | `:transfer:compileJava` | passed | 4s |
| p12-transfer-test1 | `:transfer:test` | passed | 3s |
| p12-unit2 | `:common:test :transfer:test` | passed | 4s |
| p12-transfer-it | `:cli:test --tests integration.TransferIntegrationTest` | passed | 11s |
| p12-runtime | `:binary:runtime` | passed | 6s |
| p12-unit3 | `:transfer:test` | passed | 3s |
| p12-runtime2 | `:binary:runtime` | passed | 6s |
| p13-unit | `clean :common:test :translator:test :ddl:test :queryhelper:test :transfer:test` | passed | 9s |
| p13-cli | `:cli:test` | passed | 81s |
| p13-zips | `:binary:runtimeZip :binary:runtimeZipWithDrivers_mac_aarch64 :cli:jar --warning-mode all` | passed | 49s |
| p13-zips2 | `:binary:runtimeZip :binary:runtimeZipWithDrivers_mac_aarch64 --info` | passed | 68s |
| p13-runtime-again | `:binary:runtime` | passed | 2s |
| p13-jitpack | `JITPACK=true publishToMavenLocal` | passed | 6s |
| p13-zips2 | `:binary:runtimeZip :binary:runtimeZipWithDrivers_mac_aarch64 (from clean)` | passed | 68s |

Runs of the built CLI against the throwaway databases (connect, extract, apply, diff, transfer)
are described in `V3_DECISIONS.md` (D45, D47, D49, D53) and were each a few seconds.

Final totals: common 12, translator 3, ddl 210 (10 skipped by design), queryhelper 4,
transfer 43, cli 55 (7 skipped: the opt-in DB2 tests).

### Machine state after the second round

- Removed: the throwaway containers `rosetta-v3-pg`, `rosetta-v3-mysql`, `rosetta-v3-mssql`,
  `rosetta-v3-oracle`, `rosetta-v3-spanner`, `rosetta-v3-bq`, `rosetta-v3-kinetica`, and the test
  image `rosetta-v3-check`. No Gradle or Java process is left. The owner's own containers were not touched.
- Left in place, can be deleted at any time:
  - Docker images pulled for the tests. New in this round: `kinetica/kinetica-cpu` (6.8 GB) and
    `ghcr.io/goccy/bigquery-emulator` (0.5 GB).
  - `$TMPDIR/rosetta-v3` (about 2.6 GB): Gradle cache, Java 21, downloaded drivers, test projects,
    logs, the Kinetica data folder (`kinetica-persist`) and Kinetica's installer script.
  - `binary/build` in the project (about 2.5 GB): the four platform Java downloads and the packages.
- Nothing was written to the home folder.

## Phase 14: third round (owner's decisions on the open items)

- [x] Setup scripts in the repo (`scripts/install`), version filled in and uploaded by `scripts/github_release.sh` (D60)
- [x] `rosetta init` no longer crashes when its input has ended (D60)
- [x] Linux ARM package `linux-aarch64`: build, with-drivers bundle, release script, docs (D61)
- [x] Driver usage reporting off for Databricks and BigQuery (D62)
- [x] Postgres `bit`, `interval` → Oracle `varchar2` (D63)
- [x] Postgres `varchar` → MySQL `varchar`, `text` without a usable length (D64)
- [x] Decimals → Kinetica `decimal`, `double` without a limit (D65)
- [x] Kinetica: table created without a refused foreign key, with a warning (D66)
- [x] Found on the way and fixed: Postgres bit fields into MySQL and Postgres (D67), index extraction recomputing statistics (D69)
- [x] Docs (`transfer.md`, `drivers.md`, `installation.md`, README), `V3_MATRIX_CHANGES.md`, `V3_DECISIONS.md`

### Every build and test run of the third round

No run reached its time limit, hung or was killed.

| Run | Command | Result | Time |
|---|---|---|---|
| r3-compile | `compileJava compileTestJava` | passed | 6s |
| r3-unit1 | `:common:test :translator:test :ddl:test :queryhelper:test :transfer:test` | passed | 5s |
| r3-runtime | `:binary:runtime` (first build with Linux ARM) | passed | 33s |
| r3-runtime2 … r3-runtime5 | `:binary:runtime` (rebuilds of the CLI after code changes) | passed | 6–12s each |
| r3-transfer-test | `:transfer:test` | passed | 4s |
| r3-transfer-test2 | `:transfer:test :binary:runtime` | **failed**: one assertion of a new test was wrong (it expected the default reader where the new converter is chosen); the assertion was removed | 3s |
| r3-transfer-test3 | `:transfer:test :binary:runtime` | passed | 7s |
| r3-transfer-it | `:cli:test --tests integration.TransferIntegrationTest` | passed | 13s |
| r3-final-unit | `clean :common:test :translator:test :ddl:test :queryhelper:test :transfer:test` | passed | 9s |
| r3-final-cli | `:cli:test` | passed | 85s |
| r3-final-zips | `:binary:runtimeZip :binary:runtimeZipWithDrivers_linux-aarch64 :cli:jar --warning-mode all` (from clean) | passed | 97s |
| r3-final-jitpack | `publishToMavenLocal -PJITPACK=true` | passed, but **wrote into `~/.m2`** (D70) | 7s |
| r3-final-jitpack2 | `JITPACK=true publishToMavenLocal -Dmaven.repo.local=$TMPDIR/rosetta-v3/m2-jitpack3` | passed, 8 modules | 2s |

Runs outside Gradle, each once unless noted, each with a time limit:

| What | Result |
|---|---|
| Linux ARM package in an ARM Debian container: `--version`, `transfer --help` | ran |
| Setup script on this Mac, temp folder as home | installed 2.10.1, PATH line written; `init` of 2.10.1 crashed on ended input (fixed for V3, D60) |
| Setup script with a stand-in platform check: Linux ARM | picks `linux-aarch64`; download fails cleanly (no such file in 2.10.1) |
| Setup script with a stand-in platform check: Linux x64 | downloads and unpacks `linux-x64`, PATH line written |
| Release script, local steps only (version filled in, package renamed), in temp | worked |
| `init` of the new CLI with ended input, and with empty answers | both skip the driver questions and finish |
| Postgres → MySQL: extract, compile, apply, transfer | worked; `varchar(40)` primary key, unlimited `varchar` as `text`. First transfer showed D67; second, after the fix, exact |
| Postgres → Oracle: extract, compile, apply, transfer | first apply failed on the test setup (schema not created); after creating it: worked, values exact |
| Postgres → Postgres: transfer of bit columns | first run failed with the new clear message, second on empty values, third worked (D67) |
| MySQL → Kinetica and Oracle → Kinetica: extract, compile | DDL as intended; the first Oracle extract failed (wrong schema name in the test config), the second showed D69 |
| Postgres → Kinetica: validate, extract, compile, apply, transfer | worked; foreign key left out with a warning; decimals exact. The table with `bit(8)` fails as described in D68 |
| Telemetry switch: BigQuery emulator, Databricks, old Simba driver | accepted or ignored, as described in D62 |
| Kinetica container start | first two attempts failed on my arguments (wrong option name; then default ports, one of which is used by the owner's `rosetta-api-1`, which was not affected); third started |

Final totals: common 17, translator 3, ddl 213 (10 skipped by design), queryhelper 4,
transfer 45, cli 55 (7 skipped: the opt-in DB2 tests).

### Machine state after the third round

- Removed: the throwaway containers of this round (`rosetta-v3-pg`, `rosetta-v3-mysql`,
  `rosetta-v3-oracle`, `rosetta-v3-kinetica`, `rosetta-v3-bq`, `rosetta-v3-arm`). No Gradle or
  Java process is left. The owner's own containers were not touched.
- Left in place, can be deleted at any time:
  - Docker images: as after the second round, plus `debian:stable-slim` (0.2 GB).
  - `$TMPDIR/rosetta-v3` (about 3 GB), now also holding the test projects of this round (`r6`,
    `setup-test`, `init-test`, `release-dry`) and the 2.10.1 packages the setup script test downloaded.
  - `binary/build` in the project (about 4.9 GB): five platform Java downloads and the packages.
- **Written to the home folder by mistake**: `~/.m2/repository/com/adaptivescale/<module>/2.10.1`
  for ten modules (D70). Not removed; the command is in `V3_DECISIONS.md` under "For you to check".

## Phase 15: fourth round (what Rosetta Studio's Transfer screen needs)

- [x] `rosetta capabilities`: what this version can do, as JSON (D71)
- [x] `transfer --progress-json`, behind it a `TransferListener`; rows counted only then (D72)
- [x] `apply --safe-mode` and `apply --dry-run` (D73)
- [x] `driver:` on a connection; DuckDB 1.5.6.0 next to 2.0.1.0, newest by default (D74)
- [x] DuckDB and SQLite DDL: generator, executor, change comparator, change finder (D75, D76)
- [x] 1462 translation rows for DuckDB and SQLite (D77, `V3_MATRIX_CHANGES.md`)
- [x] DuckDB extraction fixes; SQLite extractor and converters; SQLite driver in the list (D78–D80)
- [x] Schemas between databases with and without them (D81)
- [x] Docs: `capabilities.md` (new), `transfer.md`, `apply.md`, `drivers.md`, `download_drivers.md`, README

Runs of this round (logs in `$TMPDIR/rosetta-studio-transfer`), one at a time, none hung:

| Run | What | Result | Time |
|---|---|---|---|
| t1 | `:common:test` | passed | 4s |
| t2 | `:cli:compileJava :transfer:test` | passed | 5s |
| t4 | `:ddl:test :translator:test :common:test` | 1 failed: a decimal whose size changes gave no ALTER (fixed) | 4s |
| t5 | the same | passed | 5s |
| t6–t9 | `:cli:test --tests integration.DuckDbTransferIntegrationTest` | 3 failures that were real (nullable, quote in a type name, HUGEINT digits, MySQL `tinyint(1)`), then passed | 12s each |
| t10–t12 | `:cli:test --tests integration.SqliteTransferIntegrationTest` | failures that were real (time text, rounded decimal), then passed | 12–15s each |
| t13 | `:binary:runtime` | passed | 6s |
| t14 | `:common:test :translator:test :ddl:test :queryhelper:test :transfer:test :cli:test` | passed | 99s |
| t15 | `compileJava compileTestJava` | passed | 5s |
| t16 | the tests of t14 again, after `apply --dry-run` and the two tests rewritten without a loop | passed: `:ddl:test` and `:cli:test` ran, the other four were up to date (nothing they read had changed since t14) | 96s |
| t17 | `:binary:runtime` | passed | 6s |

With the image of t17, by hand in the temp folder (DuckDB 1.5.6 file into a new SQLite file):
`capabilities` (`applyDryRun: true`), `extract`, `apply --dry-run` (prints `Changes: 1, drops: 0`
and the two CREATE TABLE statements; the target stays empty), `apply --safe-mode`,
`apply --dry-run` again (no changes), `transfer --progress-json`; then a table added to the
target by hand: `apply --dry-run` prints `Changes: 1, drops: 1` with the DROP, `apply --safe-mode`
ends with exit code 1 and the table is still there. Studio's transfer service was then run
against the same image (DuckDB to SQLite, SQLite to DuckDB), and the DuckDB file it wrote was
opened with the DuckDB 1.5.2 that Studio ships.

Totals: common 21, translator 3, ddl 221 (10 skipped), queryhelper 4, transfer 47, cli 69 (7 skipped).

- [x] Pre-releases from CI (D83): `release.yml`, `scripts/prerelease_check.sh` (new),
      `scripts/version.sh`, `scripts/github_release.sh`, `scripts/docker.sh`, README "Releasing".
      Checked by a dry run of the scripts without network or git; no Gradle run was needed (no
      build file or source changed). Not run on GitHub.

## Progress log

- 2026-12-24: Plan written. Machine: Apple Silicon (arm64), Java 11 (Temurin 11.0.32),
  Docker 29.9 (minimum API 1.40). Two unrelated containers are running on this machine
  (`rosetta-api-1`, `rosetta-postgres-1`); they are not touched.
- 2026-12-24: Phase 0 done (baseline recorded). Phase 1 done: Gradle 9.9.4, Java 21 runtime
  with full module set, single version list, refreshed libraries. All unit tests pass.
- 2026-12-24: Phase 4 done ahead of 2 and 3 (independent work while driver research ran).
  Also fixed: the runtime-image build failed on every second run because it re-unpacked Java
  over read-only files (`overwrite = false` now).
  A throwaway container `rosetta-v3-pg` (Postgres on 127.0.0.1:55432) and a test project in
  `$TMPDIR/rosetta-v3/e2e` are used for manual checks. Stop it with `docker stop rosetta-v3-pg`.
- 2026-12-24: Phase 2 done: all drivers updated and loading on the bundled Java 21.
  Phase 3: Postgres, MySQL, Oracle, SQL Server integration tests pass (28 tests).
  Phase 5: transfer module written, 24 unit tests pass. Next: CLI command, then container tests.
  All 12 downloaded drivers are in `$TMPDIR/rosetta-v3/drv-all` (use as `ROSETTA_DRIVERS`).
- 2026-12-24: Phase 5 done. `transfer` command works end to end through the built CLI
  (Postgres ↔ MySQL 8.0 and 8.4). Throwaway containers in use for manual checks:
  `rosetta-v3-pg` (127.0.0.1:55432) and `rosetta-v3-mysql80` (127.0.0.1:53306); test projects in
  `$TMPDIR/rosetta-v3/e2e2` (pg → mysql) and `e2e3` (mysql → pg). Stop them with
  `docker stop rosetta-v3-pg rosetta-v3-mysql80` when done.
  Remaining: Phase 3 leftovers (DB2, Redshift, DuckDB, Spanner tests), Phase 6.
- 2026-12-24: Phases 3 and 6 done; all phases complete. The throwaway containers
  (`rosetta-v3-pg`, `rosetta-v3-mysql80`, `rosetta-v3-spanner`) were stopped and removed.
  Left in place: downloaded Docker images, and `$TMPDIR/rosetta-v3` (Gradle cache, Java 21,
  downloaded drivers, test projects, logs), which can be deleted at any time.
- 2026-12-25: First round committed and pushed by the owner. Second round agreed (phases 7–13),
  started hands-free.
- 2026-12-25: Phase 7 done (queryhelper tests 4 pass). Phases 8 and 9 written together:
  `common/.../DriverFolder.java` is the loader, `DriverManagerDriverProvider` asks it first.
  Through the built CLI with all 12 drivers in one folder (`$TMPDIR/rosetta-v3/drv2`, test project
  `$TMPDIR/rosetta-v3/r2`): Postgres, MySQL, Spanner emulator, DuckDB, SQL Server, Oracle connect;
  Snowflake, Databricks, Redshift, DB2 reach the network step. Left: Kinetica (developer image
  being installed with Kinetica's own script into `$TMPDIR/rosetta-v3/kinetica-persist`,
  container `rosetta-v3-kinetica`), BigQuery (Phase 10), the with-drivers bundle build.
  Throwaway containers running: `rosetta-v3-pg` (55432), `rosetta-v3-mysql` (53306), `rosetta-v3-spanner` (59010).
- 2026-12-25: Phases 8, 9, 10 done (see D45–D49). Extra throwaway containers:
  `rosetta-v3-kinetica` (59191, started by `$TMPDIR/rosetta-v3/kinetica-script/kinetica.sh`),
  `rosetta-v3-bq` (BigQuery emulator, 59050). Phase 11 started: `ddl/.../targets/SizedTypeName.java`
  is the shared sizing rule; next step is wiring it into each target's type-name class, then the
  matrix audit, then updating the ddl tests.
- 2026-12-25: Phase 11 done (D50–D53). Matrix audit scripts are in `$TMPDIR/rosetta-v3/matrix/`
  (`classify.py` lists rows that still narrow; `fix.py` and `add_rows.py` were run once and must
  not be run again). Test projects: `$TMPDIR/rosetta-v3/r3` (Postgres source, all targets),
  `r4` (MySQL source). Containers running: `rosetta-v3-pg`, `rosetta-v3-mysql`, `rosetta-v3-mssql`
  (51433), `rosetta-v3-oracle` (51521); stopped: `rosetta-v3-kinetica`, `rosetta-v3-bq`, `rosetta-v3-spanner`.
  Phase 12 started: transfer changes in `transfer/.../DefaultTransfer.java`.
- 2026-12-25: Phase 12 done (D54–D57). Phase 13 done: full test run green, docs updated,
  packages rebuilt from a clean state. The clean rebuild exposed a first-round mistake in the
  Java downloads for the platform packages (D58), now fixed and verified. All containers removed.
- 2026-12-25: Phase 14 done (third round, D60–D70): setup scripts automated, Linux ARM package,
  driver usage reporting off, six matrix rows, Kinetica foreign-key fallback, and three defects
  found on the way (bit fields, Oracle index extraction, `init` without a terminal). Full test
  run green, packages rebuilt from a clean state, all containers removed. One check wrote into
  `~/.m2` by mistake (D70).
- 2026-12-25: Phase 15 done (fourth round, D71–D82), for the Transfer screen of Rosetta Studio:
  `capabilities`, `transfer --progress-json`, `apply --safe-mode` and `--dry-run`, `driver:` on
  a connection with DuckDB 1.5.6 back next to 2.0.1, and DuckDB and SQLite as source and target
  (DDL, 1462 matrix rows, extractor fixes, converters). Full test run green. Throwaway
  containers were started and removed by the tests themselves; the owner's two were not touched.
