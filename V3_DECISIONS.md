# Rosetta V3: decisions log

Decisions taken while working unattended, each with the reason. Newest at the bottom.
Anything that needs your attention is under "For you to check" at the end.

## Summary

All six phases of `V3_PLAN.md` are done. Nothing is committed; every change is in the working tree.

- **Build**: Gradle 9.9.4 through the wrapper, Java 21 for the build and the bundled runtime,
  library modules still usable from Java 11, one list of dependency versions.
- **Bundled runtime**: now a full standard Java runtime (44 modules, was 12), so drivers no
  longer fail on missing parts of Java. All 12 updated drivers load on it.
- **Drivers**: all updated except Kinetica (kept on purpose) and BigQuery (kept on Simba, newer
  version). DuckDB and Databricks added to the downloadable list.
- **CLI**: errors are one or two readable lines, stack traces only with `--verbose`; log lines
  are plain messages; driver and library chatter is gone.
- **Tests**: Testcontainers 2.0.5. Postgres, MySQL, Oracle, SQL Server and the Redshift emulator
  run again (35 tests); new DuckDB and transfer tests. Totals in the final run: ddl 204,
  translator 3, queryhelper 2, transfer 37, cli 54 (7 of those are the opt-in DB2 tests, skipped).
- **New `transfer` command and module**: copies data table by table with a default converter and
  specific overrides. Tried for real between Postgres and MySQL in both directions, and DuckDB.

Found and fixed along the way, beyond the plan: the DuckDB extractor returned nothing with the
new driver (D34); the Docker image could not run the CLI at all (D37); the SQL Server driver
download saved an unusable file (D16); every second local runtime build failed (D21); the
Kinetica driver made every command print logging internals (D18).

Could not be verified here: the cloud databases (no accounts), DB2 (Intel-only image), the CI
workflows and JitPack. Details under "For you to check".

## Decisions

**D1. No commits, no branch.** Git commands are blocked for the assistant in this setup,
so all V3 work is left as uncommitted changes on `develop`. You decide how to branch and commit.

**D2. Gradle cache and helper files live in the temp folder**, not in the home folder
(`$TMPDIR/rosetta-v3`). Nothing outside the project and temp folders is written.

**D3. Plan and decisions are two files in the project root** (`V3_PLAN.md`, `V3_DECISIONS.md`)
so they are easy to find. Delete or move them when V3 ships.

**D4. Version number is not bumped by hand.** The existing release flow sets it from the
`release-x.y.z` branch name, so a `release-3.0.0` branch will do it.

**D5. Not touched in V3:** Spark generation, the legacy `dbt` command, the AI/query code,
the unused `translations/*.json` files. None of them were part of the agreed scope.

**D6. Bundled Java is 21 (Temurin 21.0.13), not 25.** Java 21 is the newest long-term
release that old and new JDBC drivers all run on without extra switches. Java 24+ adds
warnings and restrictions (native access, internal memory access) that several drivers trip
over, and the runtime-image plugin does not yet fully support the way Temurin 24+ is packaged.

**D7. The bundled runtime now carries the same modules as a standard Java runtime.**
Before, it had a hand-picked list of 12. Drivers are loaded from a folder at run time, so the
build cannot know what they need; anything outside the list failed with a class-not-found
(this matches the "Socket missing" reports: `jdk.net` and `java.net.http` were not included).
The download gets somewhat larger; in return any driver that works on normal Java works here.

**D8. The library modules still produce Java 11 classes.** The build itself uses Java 21,
but `common`, `source`, `ddl` and the others are also used as libraries by other products,
and nothing in V3 needs newer language features. Raising it later is one line in `build.gradle`.

**D9. Gradle 9.9.4, with the wrapper as the single source of the Gradle version.**
The wrapper said 7.3.1 while CI installed 7.5 separately. Gradle also downloads Java 21 by
itself when it is missing, so a developer or CI machine needs no special setup.

**D10. One list of dependency versions** (`gradle/libs.versions.toml`) instead of the same
version repeated in nine build files. Shared build settings moved into the root `build.gradle`;
module build files now only list their own dependencies.

**D11. Libraries refreshed within their current major version** where the old version has
published security issues or does not run on Java 21: Jackson 2.13.3 → 2.23.1 (this also
replaces the YAML parser version that security scanners flag), Thymeleaf 3.1.0 → 3.1.8,
commons-io, commons-text, commons-lang3, Logback, SLF4J, picocli, Lombok, JUnit 5.7 → 5.14.
Not changed: the AI libraries (out of scope), jsqlparser, Reflections (already latest).

**D12. JUnit stays on the 5.x line (5.14.5), not 6.** The helper library the config test
uses for environment variables has no final release for JUnit 6 yet.

**D13. Modules no longer ship their own logging backend.** `source`, `ddl` and `test`
pulled in `slf4j-simple 1.7`, which clashed with the Logback used by the CLI. They now depend
only on the logging API; the CLI provides the backend. A product using these modules as
libraries must have its own logging backend, which is the normal arrangement.

**D14. `diff`, `test` and `queryhelper` no longer override the version** (they said 0.0.1
and 2.1.3). Every module now has the one project version.

**D15. The CLI reads its version from a file the build generates**, so the release script
no longer edits `Cli.java`. `scripts/update_version.sh` was shortened accordingly.

**D16. Driver versions.** Everything moved to the current release, with these exceptions and notes:
- *Kinetica stays on 7.1.7.7.* The 7.2 drivers dropped support for 7.1 servers (their changelog
  says so), which matches the earlier revert in this repo. A newer 7.1 driver exists (7.1.10.6).
- *BigQuery stays on the Simba driver* (now 1.9.0). Google's own new driver reports different
  type names, and the extraction code and the translation matrix are built on Simba's names.
- *Oracle uses `ojdbc11`* (tested here against Oracle 23 Free); it is certified for Java 21.
- *MySQL is 26.10.0*: the vendor changed to year-based version numbers after 9.7; this is the
  current line. It officially supports MySQL 8.4 and newer.
- SQL Server, DB2 and Oracle now download from Maven Central. The old SQL Server link saved a
  file without a `.jar` name, so that driver was never actually picked up.

**D17. `drivers.yaml` keeps its order**; DuckDB and Databricks were added at the end (11, 12)
because users type the position number. The bundled-driver list in `binary/build.gradle` is
still a second list; both now carry a comment pointing at the other.

**D18. The CLI pins its own logging setup at start.** The Kinetica driver jar contains its own
logging config; with it installed every command printed about 40 lines of logging internals.
The config file is now `rosetta-logback.xml` and `Main` points the logger at it.

**D19. Testcontainers 2.0.5** (the current line; 1.x could not talk to current Docker at all).
The older tests keep their JUnit 4 style assertions; JUnit 4 is now an explicit test dependency
instead of arriving by accident through Testcontainers.

**D20. Oracle tests run on `gvenzl/oracle-free`** instead of `gvenzl/oracle-xe`, because the XE
image is Intel-only and the Free image runs on both Intel and Apple Silicon.

**D21. Runtime-image build no longer re-unpacks Java every time** (`overwrite = false`).
Every second local build failed on read-only files inside the Java archive.

**D22. Transfer: one transaction per table.** If a table fails, it is rolled back and left
empty, so a second run is possible without cleaning up. Databases without transactions get
plain batched inserts.

**D23. Transfer only fills empty target tables.** A target table that already has rows is
skipped with a message. This prevents silent duplicates on a second run (append/merge were
agreed to be out of scope).

**D24. Transfer orders tables parents-first using the foreign keys in the target model.**
Tables that reference each other cannot be ordered; they are copied in model order with a
warning, and the database decides whether that works.

**D25. Tables come from the models, columns and types from the live databases.**
Which tables to copy is read from `./<source>/model.yaml` and `./<target>/model.yaml`
(matched by name). Columns are matched by name, ignoring case, from what both databases report.

**D26. Converters outside the repo are supported in the simplest way that needed no new
mechanism:** put the jar in the drivers folder and name its package in the environment
variable `ROSETTA_CONVERTER_PACKAGES`. The same scan that finds the built-in ones finds them.

**D27. A converter may name a column type only together with its database**, and two
converters for exactly the same columns are rejected at start-up with a clear message.

**D28. Transfer tests live in `com.adaptivescale.rosetta.tests.transfer`**, outside the package
that is scanned for converters, so the sample converters in the tests are never picked up as real ones.

**D29. The default converter never lets a value change silently.** The first real
Postgres ↔ MySQL runs showed three ways plain JDBC quietly corrupts data, so the default now:
- hands numbers to the database unchanged instead of asking the driver to convert them
  (the MySQL driver turned 9007199254740993 into 1 when the target column was a smaller integer);
- refuses a number with more decimal places than the target column keeps
  (databases round those without any error);
- refuses combinations that have no meaning, such as a date into a number column
  (the Postgres driver stored a MySQL YEAR as -1038416512).
In each case the table stops with a message naming the column, both types and the value.

**D30. Plain timestamps are read as date-and-time values, not as the classic JDBC timestamp.**
With the classic class, either plain timestamps or time-zone-aware ones came out shifted by the
time zone difference between this machine and the MySQL server, depending on the driver setting.
Now plain timestamps are always exact. Time-zone-aware ones are exact when the MySQL URL has
`connectionTimeZone=SERVER` (this is documented in `docs/markdowns/transfer.md`).

**D31. Four converters are shipped**, each for a case that failed in the real runs:
- Postgres `money` (any target): the Postgres driver cannot read amounts of 1,000 or more.
- Postgres `inet` → MySQL `INT UNSIGNED`: stores an IPv4 address the way MySQL's `INET_ATON` does.
- MySQL `YEAR` (any target): read as the year number.
- MySQL `BIT` (also how `TINYINT(1)` flags arrive) → Postgres `bit`.
They also serve as examples of the two styles: source-type converters and exact-pair converters.

**D32. Not given a converter, on purpose** (each fails with a clear message): Postgres `cidr`
(the matrix sends it to a number, which cannot hold a network range), `interval` → timestamp,
geometric types → MySQL geometry. No sensible conversion exists without deciding what the
data should mean, which is your call.

**D33. The schema side was not changed.** The transfer makes some long-standing gaps of the
translation visible (listed under "For you to check"). Fixing them means changing generated DDL
or matrix rows that current users rely on, which is outside what we agreed.

**D34. DuckDB extractor changed to work with the new driver.** The DuckDB 2.0 driver calls an
ordinary table "TABLE"; 1.3 called it "BASE TABLE", and the extractor asked only for that name,
so with the new driver extraction returned no tables at all. The extractor now accepts both and
keeps writing "BASE TABLE" into the model, so existing models stay identical. A DuckDB test was
added (it had none), which is how this was found.

**D35. Redshift test re-enabled, DB2 test made opt-in.** The Redshift emulator test passes as
it is. The DB2 image exists only for Intel processors, is several gigabytes and slow to start,
and could not be run on this Apple Silicon machine, so its test now runs only when
`ROSETTA_TEST_DB2=true` is set. It compiles against the new driver but was not executed.

**D36. No permanent Spanner container test.** The Spanner driver would add roughly eighty
libraries to the test classpath of the CLI module. Instead I ran the built CLI against the
Spanner emulator once by hand: connect, apply and diff work with driver 2.53.0.

**D37. Dockerfile moved from Alpine to Debian slim.** The image could not run the CLI: the
bundled Java needs a standard (glibc) Linux and Alpine is not one. The separately installed
Java 11 package was dropped because the CLI brings its own Java. `rosetta` is now on the PATH
inside the image. Built and run here to confirm.

**D38. CI uses the Gradle wrapper and Java 21.** The workflows no longer install a separate
Gradle (7.5); they call `./gradlew`. `jitpack.yml` asks for Java 21. The action versions
(`checkout@v3`, `setup-java@v3`) were left as they are.

**D39. Driver chatter is silenced unless `--verbose` is used.** Drivers that log through Java's
built-in logging (Spanner prints about 25 lines on every connection) are limited to warnings.

**D40. Readable message for clashing driver libraries.** With every driver in one folder, the
BigQuery and Spanner drivers clash (both carry gRPC in different versions). The error now names
the problem and suggests keeping only the needed drivers in the folder.

## For you to check

- **Cloud drivers could not be tried against a real service** (no accounts here): Snowflake 4.4.2,
  Databricks 3.5.0, BigQuery Simba 1.9.0, Redshift 2.3.1, Spanner 2.53.0, Kinetica, DB2 12.1.5.
  What was checked: each downloads, loads and registers on the bundled Java 21. Two are major
  version jumps (Snowflake 3 → 4, Databricks 2 → 3) and deserve a real run before release.
- **Snowflake**: independent of the driver, Snowflake is blocking plain password logins during
  2026; connections may need a programmatic access token in place of the password.
- **Databricks 3.x and Google BigQuery drivers send usage telemetry by default**
  (`EnableTelemetry=0` in the URL turns it off for Databricks). Worth a note for customers.
- **Redshift 2.3 checks the server certificate hostname by default** (currently only a warning).
- **MySQL 26.10 officially supports server 8.4+.** Older servers are expected to work but are no
  longer covered by the vendor; I check 8.0 in the end-to-end run.
- **Kinetica**: decide whether to offer the 7.2 driver for customers on 7.2 servers.
- **Schema translation gaps that transfers now expose** (the transfer refuses the affected
  values instead of altering them, so these show up as failed tables with a clear reason):
  - *Decimal places are not carried into generated DDL* for most targets. Postgres `numeric(12,3)`
    becomes MySQL `DECIMAL(10,0)`; MySQL `DECIMAL(12,3)` becomes Postgres `numeric(12)`. Any value
    with decimals then fails to transfer until the target column is adjusted.
  - *Lengths are dropped for some types*: MySQL `CHAR(3)` → Postgres `character` (length 1),
    `BIT(8)` → `bit` (1 bit).
  - *Some matrix rows narrow the type*: Postgres `int8` → MySQL `int`, `float8` → MySQL `float`,
    `money` → MySQL `float` (about 7 significant digits), MySQL `DOUBLE` → Postgres `decimal`,
    MySQL unsigned integers → same-size signed Postgres integers, MySQL `TIME` → Postgres `timestamp`.
  These decide whether real data fits, so they are worth a pass before promoting `transfer`.
- **Transfer limits to be aware of**: tables that reference each other, or a table that references
  itself, depend on row order and may be rejected by the target's foreign keys; SQL Server identity
  columns and generated columns are not handled; MySQL as a source reads a whole table into memory
  unless `useCursorFetch=true` is in its URL.
- **CI and JitPack changes could not be run from here.** The workflow files, `jitpack.yml` and the
  release scripts were edited and the same Gradle commands pass locally, but the first real CI run,
  JitPack build and release will be the actual test. CI now runs the container tests again
  (Postgres, MySQL, Oracle, SQL Server, Redshift emulator); they need Docker on the runner.
- **Drivers share one folder and one classpath.** BigQuery and Spanner cannot be installed together
  (library clash, confirmed). The with-drivers bundle does not contain Spanner, so it is not
  affected by this pair, but I could not connect to the cloud services to rule out other clashes
  inside the bundle (BigQuery, Snowflake, Databricks, Redshift all carry large libraries).
- **DuckLake was not run.** It uses the DuckDB driver that changed (D34); its main path does not
  depend on the changed behaviour and its fallback goes through the fixed extractor, but it needs
  a real DuckLake setup to confirm.
- **Docker image**: the base changed to Debian slim (D37). If anything downstream relied on Alpine
  tools (`apk`), it needs adjusting.
- **The version is still 2.10.1.** A `release-3.0.0` branch sets it through the existing script.
  The README install links also still say v2.10.0.
- **One build warning remains**: the with-drivers bundle task in `binary/build.gradle` uses a
  Gradle feature that will stop working in Gradle 10. It works on Gradle 9.
- **Machine state**: the downloaded Docker images (Oracle, SQL Server, MySQL, Postgres, Redshift
  emulator, Spanner emulator) and the temp folder `$TMPDIR/rosetta-v3` are still there. Nothing
  was written to the home folder; your two running containers were not touched.
