# Rosetta V3: decisions log

Decisions taken while working unattended, each with the reason. Newest at the bottom.
Anything that needs your attention is under "For you to check" at the end.

## Summary

Four rounds. The first round (phases 0–6, decisions D1–D40) was committed and pushed by the
owner. The second round (phases 7–13, decisions D41–D59), the third round (phase 14,
decisions D60–D70) and the fourth round (phase 15, decisions D71–D82, what Rosetta Studio's
Transfer screen needs) are in the working tree, not committed.

**Read D70 as well**: one check of the third round wrote build results into the Maven folder of
the home directory by mistake. Nothing in the project depends on it, but it needs your eyes.

**Read D58 first**: a mistake from the first round would have put the wrong Java into the
release packages built on CI. It is fixed in the second round; do not release from the first commit.

First round:
- **Build**: Gradle 9.9.4 through the wrapper, Java 21 for the build and the bundled runtime,
  one list of dependency versions.
- **Bundled runtime**: a full standard Java runtime (44 modules, was 12), so drivers no longer
  fail on missing parts of Java.
- **CLI**: errors are one or two readable lines, stack traces only with `--verbose`; plain log lines.
- **Tests**: Testcontainers 2.0.5; Postgres, MySQL, Oracle, SQL Server and the Redshift emulator run again.
- **New `transfer` command and module**: copies data table by table with a default converter and
  specific overrides.

Second round (breaking changes allowed):
- **Drivers load each on their own** (D47), so BigQuery and Spanner work side by side. Nothing
  is hardcoded; any JDBC driver dropped into the folder works. All 12 were tried: 8 with a real
  connection, 4 as far as the network.
- **Kinetica is on 7.2.3.36** (D45) and **BigQuery on Google's own driver** (D49), tried against
  the Kinetica developer image and the BigQuery emulator. One driver list (D46).
- **Generated DDL keeps precision, scale and length** (D50) and **192 matrix rows that narrowed a
  type are fixed** (D51, `V3_MATRIX_CHANGES.md`). Postgres → MySQL now copies 31 of 31 test
  tables and MySQL → Postgres 30 of 30 (first round: 26 and 24).
- **Transfer** reads MySQL as a stream, handles identity and computed columns, and tables that
  reference themselves or each other (D54–D56).
- **Fixed on the way**: AI query ran statements that were not a SELECT (D41); Kinetica 7.2
  could not extract (D45); SQL Server DDL made every text column one character long and MySQL
  DDL wrote a length MySQL rejects (D50); two logging settings of the first round made the
  Snowflake and Kinetica drivers print errors (D48).
- **Tests in the final run**: common 12, translator 3, ddl 210 (10 skipped by design),
  queryhelper 4, transfer 43, cli 55 (7 of those are the opt-in DB2 tests, skipped).

Third round (the items left open after the second, decided by the owner):
- **Setup scripts are in the repo and released automatically** (D60), and there is a
  **Linux ARM package** (D61).
- **Driver usage reporting is off** for Databricks and Google's BigQuery driver (D62).
- **Six more matrix rows** (D63–D65): Postgres `bit` and `interval` go to Oracle as text,
  Postgres `varchar` goes to MySQL `varchar` (`text` only without a length), decimals go to
  Kinetica as `decimal` (`double` only without a limit).
- **Kinetica**: a table whose foreign key Kinetica refuses is created without it, with a warning (D66).
- **Found and fixed on the way**: a Postgres bit field arrived in MySQL as a single 1 without
  any message (D67); extracting from Oracle recomputed table statistics and failed on tables
  with lower case names (D69); `init` crashed when run without a terminal (D60).
- **Tests in the final run**: common 17, translator 3, ddl 213 (10 skipped by design),
  queryhelper 4, transfer 45, cli 55 (7 of those are the opt-in DB2 tests, skipped).

Could not be verified here: Snowflake, Databricks, Redshift and DB2 against a real service,
real BigQuery, the CI workflows and JitPack. Details under "For you to check".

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

## Second round (2026-12-25)

Agreed after review of the first round: breaking changes are allowed in V3, so the points that
were held back for compatibility are now done. Decisions D8, D16 (Kinetica, BigQuery), D17 (two
lists), D33 and D40 above are replaced by the ones below.

**D41. AI query: a statement that is not a SELECT is no longer executed.** The code built the
"execute on your own will" answer and then ran the statement anyway. It now returns that answer.
The database connection it opened is closed. (`queryhelper/.../AIService.java`, 2 new tests.)

**D42. Library modules now need Java 21**, the same version as the bundled runtime (replaces D8).

**D43. CI actions moved to their current major versions**: `checkout@v7`, `setup-java@v6`,
`docker/login-action@v4`. Not run from here.

**D44. README install links point at the latest release** (`releases/latest/download/...`), so
they no longer go stale. The two setup scripts are not in this repo and not uploaded by the
release script; they are attached to each release by hand and carry their own version number.
(Changed in the third round, D60: they are in the repo and uploaded by the release script.)

**D45. Kinetica driver is 7.2.3.36** (replaces the Kinetica part of D16), the
`jar-with-dependencies` packaging the project used before. Tried against the Kinetica developer
image (`kinetica/kinetica-cpu` 7.2.3): connect, apply, extract and diff work. Two things came up:
- The 7.2 driver refuses the standard foreign-key metadata call, which stopped every Kinetica
  extract. The shared column extractor now treats "not supported" as "no keys from metadata";
  the Kinetica extractor already reads foreign keys its own way.
- With 7.2 the connection needs `databaseName: kinetica`; with an empty name no tables are found.

**D46. `drivers.yaml` is the only driver list** (replaces D17). Entries marked `bundled: true`
go into the with-drivers downloads; `binary/build.gradle` reads the file. This also removed the
last Gradle 10 warning.

**D47. Each driver is loaded as its own group** (replaces D40). `common/.../DriverFolder.java`:
a jar directly in the drivers folder is one driver, a subfolder is one driver with all its jars.
Nothing is hardcoded: a driver is found through the standard JDBC marker in its jar and chosen
by asking it whether it accepts the URL. The launcher scripts no longer put driver jars on the
classpath. Details:
- A driver group sees the application's own libraries and itself, not the other drivers.
- Lookups through the thread's class loader see the drivers that are in use.
- If no driver in the folder accepts the URL, the old lookup (drivers on the application
  classpath) is used. Products that use the modules as libraries are not affected at all.
- `drivers --download` puts a `.jar` straight into the folder and unpacks a `.zip` into a
  subfolder of its own.
- A jar with value converters (D26) is found in the drivers folder as before.
Result through the built CLI with all 12 drivers in one folder: Postgres, MySQL, SQL Server,
Oracle, DuckDB, Spanner emulator, BigQuery emulator and Kinetica connect and work; Snowflake,
Databricks, Redshift and DB2 get as far as the network (no server to answer). BigQuery and
Spanner now work side by side. No driver needed the old way of loading.

**D48. Logging settings are no longer passed through system properties.** Two settings from the
first round (`slf4j.provider`, `logback.configurationFile`) were picked up by the private logging
copies inside the Snowflake and Kinetica drivers and made them print errors. The CLI now sets up
its own logging through Logback's extension point (`LogbackConfigurator`). Driver output through
Java's own logging is fully off unless `--verbose` is used (the Snowflake driver prints several
"SEVERE" lines on every command when it is not running in a cloud).

**D49. BigQuery moved to Google's own driver, 1.13.1** (replaces the BigQuery part of D16).
Tried against the BigQuery emulator (`ghcr.io/goccy/bigquery-emulator`): connect, apply, extract
and diff work, and the type names it reports are the ones already in the translation matrix, so
neither the extraction code nor the matrix needed changes. It is one jar from Maven Central and
uses the same `jdbc:bigquery://` URL and option names as Simba. The Simba driver could not be
pointed at the emulator at all (it only accepts Google's own endpoints). Users who keep the Simba
jars in a subfolder can continue to use them. Not tried against real BigQuery.

**D50. Generated DDL carries precision, scale and length for every target** (replaces D33).
One shared rule (`ddl/.../targets/SizedTypeName.java`); each target declares which of its types
take a size, its limits, and what to write when the source has no limit:
- A size beyond the target's limit, or no size at all, becomes the target's widest form:
  MySQL `DECIMAL(65,30)`, SQL Server `decimal(38,18)` and `varchar(max)`, Snowflake and Redshift
  `(38,18)`, DB2 `(31,15)`, Oracle `varchar2(4000)`; Postgres and Oracle `numeric`/`NUMBER` stay
  without a size because that means "unlimited" there.
- Found and fixed on the way: SQL Server DDL wrote `varchar`, `nvarchar`, `char` without a
  length, which SQL Server reads as one character. MySQL DDL wrote `varchar(65535)` for an
  unlimited source, which MySQL always rejects; the cap is now 16383, the real maximum.
- Kinetica decimals get their scale and are capped at 28 digits (checked on the developer image).
- BigQuery and Spanner are unchanged: their plain `NUMERIC`/`STRING` are already the widest form.
- 23 expectations in the ddl tests changed to the sized output; a new test covers the rule
  for each target (`ColumnSizeTest`).

**D51. The translation matrix was audited for rows that narrow a type**: 192 rows changed,
35 rows added, 18 looked at and left. Every row is listed in `V3_MATRIX_CHANGES.md`. In short:
- integers go to a type that is wide enough (Postgres `int8` went to MySQL `int`, and to
  Kinetica `int8`, which is 8 bits); unsigned integers go to the next wider type;
- a double stays a double, a float no longer becomes a decimal without decimal places;
- Postgres `money` becomes a decimal (19,2) and no longer a float;
- a time of day stays a time, an interval becomes text (BigQuery keeps `INTERVAL`),
  Oracle `DATE` becomes a timestamp because it carries the time;
- Postgres `inet` and `cidr` become text, and so do the Postgres geometric types (agreed);
  the `inet` converter from the first round is removed, it is not needed any more.
Snowflake and BigQuery integer alias names (`smallint`, `int`, ...) are still mapped by what the
name says, although those databases store them wider.

**D52. Kinetica tables are created parents first.** Kinetica writes foreign keys inside
`CREATE TABLE`, so a child table created before its parent failed. Shared helper:
`common/.../helpers/TableOrder.java`.

**D53. Results with real databases after D50 and D51**, same tables as in the first round
(one table per column type):
- Postgres → MySQL: 31 of 31 tables copied (was 26). MySQL → Postgres: 30 of 30 (was 24).
  All values that failed before arrive exactly.
- Postgres → SQL Server: 30 of 30. Postgres → Oracle: DDL accepted, 27 of 30 copied; `bit`,
  `interval` and `uuid` fail with a clear reason (D55 adds the `uuid` case).
- Postgres → Kinetica: 30 of 31; the one left has a foreign key that Kinetica refuses
  because of its shard-key rule.
- Postgres → BigQuery emulator: DDL accepted. Copying into it could not be tried: Google's
  driver asks the server how many parameters a statement has and the emulator does not answer.
- Spanner refuses source tables that have a schema (existing rule), so its DDL was not run.

**D54. Transfer got a second extension point, for what a database needs done differently
around the rows** (`transfer/.../dialect/TransferDialect.java`): a default that does nothing
special, and a class per database registered with `@RosettaModule(..., TRANSFER_DIALECT)`, the
same pattern as the extractors. Four exist, each for something a real run needed:
- MySQL as a source is read row by row without any URL setting. The driver otherwise loads the
  whole table into memory. Tested with an ordinary small table only, as agreed; no stress test.
- SQL Server: `IDENTITY_INSERT` is switched on for a table with an identity column and off again.
- Postgres: `OVERRIDING SYSTEM VALUE` for identity columns, and the sequence is moved past the
  largest copied value.
- Oracle: a `GENERATED ALWAYS` identity column is switched to `BY DEFAULT` while the table is
  filled and back afterwards, and the counter restarts after the largest copied value.
Which columns are identity columns is read from the live target database, not from the model.

**D55. Columns the target computes are left out of the copy.** They are found through standard
JDBC metadata, so this needs nothing per database.

**D56. Foreign keys that no order of rows can satisfy are dropped and created again**: a table
that references itself, and tables that reference each other in a circle
(`transfer/.../SuspendedForeignKeys.java`). The statements come from the DDL module, so the
`transfer` module now depends on `ddl`. Details:
- If a key cannot be created again, the command reports it as a failure and prints the
  statement to run by hand.
- A key over several columns is left in place: the model stores it once per column and it
  cannot be written back as one key from that.
- A database without a DDL generator (DuckDB) keeps the old behaviour: a warning, and the
  database decides.

**D57. One more converter: Postgres `uuid` → Oracle `RAW`**, because that failed in the real
run (Oracle wants the 16 bytes, not the text with dashes). Postgres `bit` and `interval` into
Oracle still fail with a clear message; what they should become there is your call.

**D58. A release-breaking mistake from the first round, found and fixed.** In the first round I
set `overwrite = false` on the Java downloads for the four platform packages (D21). Together
with the `pathToHome` line that was already there, the build plugin then assumes the Java is
downloaded without looking. On a clean build, which is every CI build, nothing was downloaded
and **all four packages silently got the Java of the build machine**: the Windows and macOS
packages built on CI would have contained Linux Java. My own check in the first round did not
catch it because the downloads from earlier builds were still on disk. The `pathToHome` lines are
removed, so the plugin looks for the unpacked Java and downloads it when missing. Checked from
a clean state: each package has its own platform's Java. **This was in the commit you pushed;
no release should be built from it.**

**D59. Things tried and left as they are in the second round:**
- (Replaced by D64 in the third round.) Postgres `varchar` still becomes MySQL `text` (existing matrix row). No data is lost, but a
  Postgres `varchar` primary key then fails at `apply`, because MySQL cannot index `text`
  without a length. Changing the row to `varchar` breaks tables with several unlimited
  `varchar` columns instead (MySQL's row size limit), so it needs a rule that looks at the
  length, which the matrix cannot express.
- (Replaced by D66 in the third round.) Kinetica refuses a foreign key between two tables
  unless their shard keys match. A model from another database can carry such keys; `apply`
  then fails on that table.
- Postgres array types have no matrix rows for BigQuery, Spanner, SQL Server, DB2 and Redshift.

## Third round (2026-12-25)

The owner's decisions on what the second round had left open: automate the setup scripts,
turn driver telemetry off, take the recommended option for each of the four open translation
questions, add a Linux ARM package. D59's first two points are replaced by D64 and D66.

**D60. The setup scripts are in the repo and attached to each release by the release script.**
`scripts/install/rosetta_setup.sh` and `.bat` carry a placeholder instead of a version;
`scripts/github_release.sh` writes the version in and uploads both with the packages. A copy
without a version refuses to run and says where to get the released one. Changes to the scripts
themselves, compared with the ones published with 2.10.1:
- The Linux package is asked for by the name the release script uploads (`linux-x64`). The
  published script asked for `linux_x64`, a second copy that was uploaded by hand.
- Linux on ARM is recognised (`aarch64`) and gets the new package (D61).
- The download uses `curl`, and `wget` only where there is no `curl`. The published script
  needed `wget`, which macOS does not have.
- The PATH line goes into the settings file of the shell the user works in (`~/.zshrc` for zsh,
  `~/.bashrc` for bash). The published script always took `~/.bashrc`, also on a Mac with zsh,
  because the check it used can never be true inside a bash script. The settings file is no
  longer loaded into the script; the script sets PATH for itself.
- Windows: `rosetta init` is started with `call`, without which a batch file ends at that line,
  and the PATH of the running window now gets the real folder (the published script used a
  name that was never set). `setx` is left as it was.
- Download addresses use `rosettadb/rosetta`, like the README and the release script.
Checked here: the `.sh` on this Mac with a temp folder as home (download, unpack, PATH line,
old Rosetta line replaced, other lines kept), and with a stand-in for the platform check as
Linux x64 and Linux ARM. Not checked: the `.bat` (no Windows here) and the upload (needs the
release token). `rosetta init` crashed with a NullPointerException when its input had ended,
as when it is started from a script without a terminal; it now takes that as "skip", reads both
answers through one reader, and the second question says "target" (it said "source" twice).

**D61. Linux ARM package** (`linux-aarch64`): one more platform in `binary/build.gradle`, in
the with-drivers bundles and in the release script. Built from a clean state, the package
carries an ARM Linux Java, and `rosetta --version` and `transfer --help` run in an ARM Debian
container. The Docker image of the project is still built from the x64 package only.

**D62. Driver usage reporting is turned off.** Databricks 3.5.0 sends telemetry by default
(`EnableTelemetry`, default 1 in the jar that ships; the public documentation says 0), and
Google's BigQuery driver sends "diagnostic telemetry" by default (`EnableDiagnosticTelemetry`).
`JDBCUtils.setJDBCAuth`, the one place every connection gets its properties, now adds the
switch with the value 0 for `dbType` databricks and bigquery, unless the URL sets that switch
itself. Other and unknown drivers get nothing extra. How it was checked:
- read in both drivers' code that a connection property is honoured and what the value means;
- Google's driver connects to the emulator with the switch; Databricks gets as far as the network;
- the old Simba BigQuery driver, which does not know the switch, ignores it.
Not checked: watching the network of a real Databricks or BigQuery connection.

**D63. Postgres `bit` and `interval` go to Oracle as `varchar2`** (rows 1960 and 904). Oracle
has no bit type, and a Postgres interval mixes months and days, which neither Oracle interval
type holds. Tried against Oracle Free: `bit(8)` arrives as `10110001`, `bit(1)` as `1`/`0`,
the interval as Postgres writes it. No converter was needed.

**D64. Postgres `varchar` goes to MySQL `varchar`** (row 413, replaces the first point of D59).
A `varchar` with a length keeps it and can be a primary key or foreign key; one without a
length, or longer than MySQL accepts, is written as `text`. The size rules of the DDL got the
option "another type when there is no usable size" for this (`SizedTypeName.lengthOrType`).
It applies to every source that goes to a MySQL `varchar`: before, such a column got
`varchar(16383)`, and a table with two of them was refused by MySQL for its row size.

**D65. Decimals go to Kinetica as `decimal`** (rows 148, 397, 1798), with the precision and
scale of the source up to Kinetica's 28 digits. Differs in one point from what was announced
("`double` when there is no size or it is wider than 28"):
- no limit at all (Oracle `NUMBER` without a size, Postgres `NUMERIC` without a size) → `double`, as announced;
- more than 28 digits but a real size (38 in Snowflake, BigQuery, SQL Server) → `decimal(28,scale)`,
  not `double`. That is what the other Kinetica `decimal` rows already did, it keeps such values
  exact up to 28 digits, and a value that does not fit fails with a message instead of being rounded.
Known edge: a MySQL `decimal(65,30)` becomes `decimal(28,28)`, which has no room before the
decimal point. MySQL only has such a column when it was itself created from an unlimited decimal.

**D66. A Kinetica table whose foreign key is refused is created without it** (replaces the
second point of D59). Kinetica writes foreign keys inside `CREATE TABLE` and accepts them only
when the shard keys of both tables line up. When a `CREATE TABLE` with foreign keys fails,
`apply` runs it again without them and prints a warning naming each key and Kinetica's reason.
A table that fails without its keys too is still an error. A later `apply` of the same model
will try to add the key again and Kinetica will refuse it again.

**D67. A Postgres bit field arrived in MySQL as a single 1, with no message.** Found while
checking D64; it was like this in the first two rounds (the table counted as copied). The
Postgres driver hands `bit(8)` over as the text `10110001`, and the MySQL driver turns any
text sent to a `BIT` column into true. Three changes:
- The default converter no longer lets a driver decide what text means in a true/false column:
  text that says true or false is passed on as such, anything else stops the table with a message.
- New converter Postgres `bit` → MySQL `BIT`, which sends the number the bits spell.
- New converter for a Postgres `bit` target from any source. Postgres → Postgres `bit(8)`
  failed before as well.
Tried with real databases: Postgres → MySQL and Postgres → Postgres carry `bit(8)`, `bit(1)`,
`varbit` and empty values exactly. The Postgres → MySQL container test now checks it.

**D68. Postgres `bit` to the other targets is left as it is.** The matrix sends it to Kinetica
`int8`, SQL Server `bit`, BigQuery and Spanner `int64`, Snowflake `binary` and DB2 `blob`.
A single bit fits. A field of several bits does not: into Kinetica it fails with a message
(seen here), into SQL Server it now fails with a message through D67 (not run here); for the
other four it was not tried. Text, as for Oracle and Redshift, would hold any bit field, but
would also turn single-bit flags into text; that is a decision for the owner.

**D69. Extracting indexes no longer makes the database recompute statistics.** The extractor
asked the driver for exact index figures. The Oracle and SQL Server drivers answer that by
recomputing the statistics of every table that is read: a change to the database being
extracted, extra rights needed, and on Oracle a failure for tables with lower case names,
which is what `apply` creates there from a Postgres or MySQL model. It now asks for approximate
figures; only the index definitions are used. The `cardinality` written into the model for an
index is then whatever the database last computed. The DB2 extractor has its own copy of the
call and was not changed, because DB2 cannot be run here.

**D70. A mistake of mine in the third round: one check wrote into the home directory.**
The last publishing check was started without the option that sends its output to the temp
folder, so Gradle published ten modules (`binary`, `cli`, `common`, `ddl`, `diff`,
`queryhelper`, `source`, `test`, `transfer`, `translator`, version 2.10.1) into the default
Maven folder, `~/.m2/repository/com/adaptivescale/`. If those folders held a 2.10.1 before,
they were overwritten with builds of this working tree. Nothing was deleted, and the folder
was not read or cleaned up afterwards, because it is outside the project and temp folders.
The check was then run again correctly into the temp folder.

## Fourth round (2026-12-25): what Rosetta Studio needs to offer `transfer`

Agreed with the owner while the Transfer screen of Rosetta Studio was designed: a command
that says what this version can do, progress a program can read, a way to look before
`apply` changes a database, DuckDB 1.x back next to 2.x, and DuckDB and SQLite as source
and target of a transfer.

**D71. New command `rosetta capabilities`.** Prints JSON: version, commands, options that were
added over time (`features`), per `dbType` what is there for it, and the transfer pairs. It
is built from the registered modules, the translation matrix and `drivers.yaml`
(`CapabilitiesService`), so it can not drift from the code. A pair is listed when the source
translates into the target (or both are the same kind) and the target has a DDL generator,
executor and change comparator. The only hand-kept list is `transfer_verified.yaml`: the pairs
that were run end to end. `drivers.yaml` got an optional `dbType` per driver for this.
The format has a `schemaVersion`; fields are only added.

**D72. `transfer --progress-json`.** One JSON object per line with an `event` field, between
the ordinary messages: the plan, and per table start, counting, count, rows after every
batch, end. Behind it is a `TransferListener` in the `transfer` module, so library users get
the same without the CLI. The rows are counted (`SELECT COUNT(*)`) only when the option is
given, after the check that the target table is empty, so a skipped table costs no count.
The count has its own "counting" event because it can take long on a large table.

**D73. `apply --safe-mode` and `apply --dry-run`.** `apply` drops what is in the database but
not in the model, and `safeMode` is false unless the model says otherwise. `--safe-mode`
forces it for one run and ends with an error (exit code 1) when something would be dropped:
a program must not take "nothing was changed" for success. The model's own `safeMode: true`
keeps its old behaviour (a message, exit code 0). `--dry-run` prints `Changes: N, drops: M`
and the statements, and changes nothing. `diff` was not usable for this: it reports the
differences in how a driver spells a type (`integer` against `INTEGER`) as changes.

**D74. A connection can name its driver; DuckDB 1.5.6.0 is back next to 2.0.1.0.** Two drivers
that accept one URL used to mean a warning and "the first by name". Now the newest by name is
used (`duckdb_jdbc-2.0.1.0.jar` before `duckdb_jdbc-1.5.6.0.jar`; digits compared as numbers),
and a connection picks another with `driver: <part of the file or folder name>`. A name that
matches nothing is an error that lists the drivers that accept the URL. The message about two
drivers is now only shown with `--verbose`, since two versions side by side are intended.
Tried with the built CLI: a file created by 1.5.6 is read and written by 2.0.1 and stays
readable for 1.5.6; **a file created by 2.0.1 can not be opened by 1.5.6** (storage version 69,
1.5.6 reads 64 to 68). Rosetta Studio ships DuckDB 1.5, so it sets `driver: duckdb_jdbc-1`.
DuckDB 1 is appended to `drivers.yaml` (position 13) and bundled.

**D75. DuckDB and SQLite can be created and changed (`compile`, `apply`).** Both take a foreign
key only inside CREATE TABLE. One generator for that (`InlineForeignKeyDDLGenerator`), with a
small subclass each: keys are written inside CREATE TABLE (a key over several columns as one
key again), tables are created referenced tables first, and a key that would have to be
added to, changed on or removed from an existing table is left alone with a warning.
DuckDB: no `ON DELETE` rules (it refuses them); a key to the table itself or between tables
that reference each other is left out with a warning, because DuckDB checks a key against the
rows from before the statement and such a table could never be filled; a decimal without a
size becomes `DECIMAL(38,10)`. SQLite: no schemas, no change of a column's type or of the
primary key afterwards. Statements are run one by one in one transaction
(`StatementByStatementExecutor`): the SQLite driver runs only the first statement of a text.

**D76. Change finders for DuckDB and SQLite compare what the database can tell apart.** DuckDB
reports `DECIMAL(12,3)` and `VARCHAR`, a model says `decimal` and `text`; SQLite reports a size
of 2000000000. Compared field by field, every existing table looked changed on every `apply`.
`DefaultChangeFinder` got two protected methods (`sameColumn`, `findChangesForForeignKeys`,
behaviour unchanged) and `InlineForeignKeyChangeFinder` overrides them: type names by their
base name (`DuckDbTypeNames`), decimals by precision and scale, no foreign key changes on
existing tables. A second `apply` of the same model now finds nothing.

**D77. Translation rows for DuckDB and SQLite: 1462 new rows, built through Postgres.** Both are
close to Postgres in their types. A row "other → DuckDB" is the Postgres type the other
database's type already goes to, then that type in DuckDB; "DuckDB → other" is the Postgres
type of the DuckDB type, then the existing Postgres row for the other database. The two hand
written tables (Postgres ↔ DuckDB, Postgres ↔ SQLite) and the exceptions are in
`V3_MATRIX_CHANGES.md`. `sapiq` has no rows to Postgres and got none.

**D78. DuckDB extraction: two defects fixed.** Every column came out as NOT NULL: the extractor
read `IS_NULLABLE` ("YES"/"NO") with `getBoolean`, which DuckDB's driver answers with false.
And a type DuckDB reports with what it was declared with (`DECIMAL(12,3)`, `ENUM('a', 'b')`,
`INTEGER[]`) found no translation row; such a column now carries the base name of its type as
`fallbackType` (`decimal`, `enum`, `list`), which the translator already uses. The type name
itself is unchanged, so existing models differ only in `nullable` and the added fallback.
A type name with a quote in it also broke the translation lookup (the query was built by
pasting the name in); quotes are now doubled.

**D79. SQLite: an extractor and two converters.** The SQLite driver reports nullability only as
text, a size of 2000000000 for "none", and for `DECIMAL(12,3)` a size of 15 (both parts added
up); `SqliteColumnsExtractor` corrects these and gives a column with a type name of its own
the type it behaves like (SQLite's type affinity) as `fallbackType`. Writing: dates and times
go in as the text SQLite's date functions read, because the driver stores the older Java date
classes as milliseconds. Reading: a date, time or timestamp from its text, a decimal from its
text form, 1 and 0 of a `BOOLEAN` column as true and false.

**D80. A decimal SQLite would round is refused.** SQLite has no exact decimal: a number in a
`DECIMAL` column becomes a floating point number, also when it is handed over as text, as soon
as its first 15 digits survive that. `12345678901234567890.1234567891` arrived as
`1.2345678901234567e+19`. The converter checks whether the value survives and stops the table
with a message when it does not, like every other value that does not fit.

**D81. Between a database with schemas and one without, the model's schema is adjusted.**
`extract -t` keeps the schemas of the source. Going to SQLite they are taken off; coming from
SQLite the tables get the schema of the target connection (`schemaName`) when it names one.
Without this `apply` could not match the tables it had created and tried to create them again.

**D82. Smaller things found on the way.** A failed batch on a wide table lost its reason: the
first message repeats the whole statement and filled the 600 characters; it is now cut to half
of that so the reason that follows stays. `SuspendedForeignKeys` no longer tries to run the
empty statement a generator returns for a key it can not drop. DuckLake connections pass their
`driver` on to the DuckDB connection they open.

**Tests of this round.** common 21 (was 17), ddl 221 (213), transfer 47 (45), cli 69 (55, 7
skipped): `DuckDbTransferIntegrationTest` (Postgres → DuckDB, DuckDB → Postgres, MySQL → DuckDB
→ MySQL), `SqliteTransferIntegrationTest` (extract, Postgres ↔ SQLite, MySQL → SQLite → MySQL,
SQLite ↔ DuckDB, the refused decimal), `CapabilitiesServiceTest`. Run with the built CLI in a
temp folder: `capabilities`, `extract`, `apply --safe-mode` (also refused), `apply --dry-run`,
`transfer --progress-json`, and the DuckDB driver choice in both directions.

**D83. Pre-releases are published by CI from the branch name** (asked for after the fourth
round, so that Rosetta Studio can be tried against a v3 CLI before 3.0.0 is out). A branch
`release-<version>` whose version has a suffix (`release-3.0.0-beta.1`) is published by
`release.yml` as a GitHub pre-release with the same files as a release: the workflow now sets the
version before it builds the packages (the tests still run first), and `scripts/prerelease_check.sh`
lets the tag and release steps run only for a version with a suffix whose tag does not exist yet.
`scripts/github_release.sh` marks such a version as a pre-release wherever it is run, and
`scripts/docker.sh` does not push it as `latest`; no Docker image is pushed for a pre-release
branch. A plain `release-x.y.z` branch and `main` work as before. Studio already lists
pre-releases when its version list is set to "all" and never installs one as "latest".
Checked without network or git: the suffix rule, the version read from the branch name, and the
request `github_release.sh` sends (`"prerelease": true` for `3.0.0-beta.1`, `false` for `3.0.0`).

## For you to check

- **The pre-release workflow has not run** (D83): GitHub Actions cannot be run from here. The
  first push of a `release-3.0.0-beta.1` branch is the real test. What it relies on and could not
  be checked: the workflow's token may push the version commit and the tag (the `main` workflow
  already pushes tags, the release workflow already pushes the version commit), and
  `secrets.GITHUBTOKEN` is available to runs on release branches.
- **Fourth round, not tried against real services**: the DuckDB and SQLite rows for BigQuery,
  DB2, Kinetica, Oracle, Redshift, Snowflake, Spanner and SQL Server come from the same
  construction as the tested ones (D77) but were only run for Postgres and MySQL; those pairs
  are `"verified": false` in `rosetta capabilities`.
- **Fourth round, `--safe-mode` is all or nothing** (D73): one change that drops something
  stops every change of that run, including the tables that would only be created.
- **Fourth round, the with-drivers downloads grow** by DuckDB 1.5.6 (about 85 MB) and SQLite
  (about 12 MB).

- **The Maven folder in your home directory** (D70). Another project on this machine that takes
  `com.adaptivescale:<module>:2.10.1` from the local Maven folder now gets builds of this
  working tree. To remove them:
  `rm -rf ~/.m2/repository/com/adaptivescale/{binary,cli,common,ddl,diff,queryhelper,source,test,transfer,translator}/2.10.1`
- **Setup scripts** (D60): the Windows script and the upload step of the release script could
  not be run here. The first release will show whether both scripts appear among its files.
  The copies uploaded by hand (`rosetta_setup.*`, `rosetta-<version>-linux_x64.zip`) are no
  longer needed.
- **Postgres bit fields of several bits** to Kinetica, SQL Server, BigQuery, Spanner, Snowflake
  and DB2 (D68).

- **Do not release from the commit you pushed** (D58). Take the fix in this round first.
- **Nothing in this round is committed.** Git is not available to the assistant; the changes are
  in the working tree. `V3_MATRIX_CHANGES.md` is new and lists every matrix row touched.
- **Cloud drivers were not tried against a real service** (no accounts here): Snowflake 4.4.2,
  Databricks 3.5.0, Redshift 2.3.1, DB2 12.1.5. Each loads on its own in the new driver loading
  and gets as far as the network. Snowflake 3 → 4 and Databricks 2 → 3 are major version jumps.
- **BigQuery was only tried against the emulator** (D49): connect, apply, extract and diff work.
  Not tried: real BigQuery, its sign-in methods, and copying data into it (the emulator cannot
  answer the driver's parameter lookup, D53).
- **Snowflake**: independent of the driver, Snowflake is blocking plain password logins during
  2026; connections may need a programmatic access token in place of the password.
- **Databricks 3.x and Google's BigQuery driver send usage telemetry by default.** Rosetta now
  turns it off (D62); products that use the modules as libraries and open connections through
  `JDBCUtils.setJDBCAuth` get the same. Not confirmed by watching a real connection.
- **Redshift 2.3 checks the server certificate hostname by default** (currently only a warning).
- **MySQL 26.10 officially supports server 8.4+.** It was run here against 8.4.
- **Kinetica**: existing connection configs need `databaseName: kinetica` with the 7.2 driver (D45).
  Applying a translated model to Kinetica a second time tries to change columns Kinetica does
  not let change (seen with a primary key column) and stops with Kinetica's message.
- **Translation changes are breaking** (D50, D51): generated DDL and many type mappings differ
  from 2.x. A `diff` on a target created with 2.x will show changes. `V3_MATRIX_CHANGES.md` has
  every row; the Snowflake, DB2 and Redshift rows could only be checked against documentation.
- **Library users**: the modules now need Java 21 (D42), and `transfer` pulls in `ddl` (D56).
- **CI and JitPack changes could not be run from here.** The workflow files (including the new
  action versions, D43), `jitpack.yml` and the release scripts were edited and the same Gradle
  commands pass locally, but the first real CI run, JitPack build and release will be the actual
  test. CI runs the container tests (Postgres, MySQL, Oracle, SQL Server, Redshift emulator);
  they need Docker on the runner.
- **DuckLake was not run.** **The DB2 test was never executed** (opt-in with
  `ROSETTA_TEST_DB2=true`, Intel-only image).
- **Docker image**: the base changed to Debian slim (D37). If anything downstream relied on Alpine
  tools (`apk`), it needs adjusting.
- **The version is still 2.10.1.** A `release-3.0.0` branch sets it through the existing script.
- **Build warnings**: two Gradle 10 deprecation warnings remain; both come from inside the
  runtime-image plugin (`org.beryx.runtime` 2.0.1), not from this build's own scripts.
- **Machine state**: see the end of `V3_PLAN.md` for the containers, Docker images and temp
  folders that were created and what was removed.
