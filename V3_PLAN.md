# Rosetta V3: plan and progress

This file is the single place to see what V3 covers, what is done and what comes next.
Decisions taken along the way are in `V3_DECISIONS.md`.

**State: all six phases are done.** Open points that need a person are listed in
`V3_DECISIONS.md` under "For you to check".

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
- One test or app run at a time. If a run hangs, times out or is killed: stop, check no
  process is left, write it down here, and do not retry or start another run.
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
