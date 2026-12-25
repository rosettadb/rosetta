## Copy table data from a source database to a target database

### Command: transfer
The transfer command copies the rows of every table in the source model into the table with the same name in the target database. Values are converted from the source column type to the target column type on the way.

    rosetta [-c, --config CONFIG_FILE] transfer [-h, --help] [-s, --source CONNECTION_NAME] [-t, --target CONNECTION_NAME] [--batch-size ROWS] [--progress-json]

Parameter | Description
--- | ---
-h, --help | Show the help message and exit.
-c, --config CONFIG_FILE | YAML config file. If none is supplied it will use main.conf in the current directory if it exists.
-s, --source CONNECTION_NAME | The connection to read from.
-t, --target CONNECTION_NAME | The connection to write to.
--batch-size ROWS (Optional) | Number of rows read and written at a time. Default is `1000`.
--progress-json (Optional) | Also print the progress as one JSON object per line, for a program that shows it. See "Progress for programs" below.

##### Before you run it
The target tables must already exist and be empty. The usual sequence is:

    rosetta extract -s pg -t mysql
    rosetta apply -s mysql
    rosetta transfer -s pg -t mysql

`transfer` reads `./<source>/model.yaml` and `./<target>/model.yaml` to know which tables to copy. Columns and their types are taken from the two live databases, and columns are matched by name (upper and lower case do not matter).

##### Example Output:
```
Copying 3 tables from pg to mysql.
customer: 2 rows copied
account_order: 2 rows copied
ERROR: note: failed, column "body" (postgres text to mysql VARCHAR): value 'A long text that ...' could not be converted: Data truncation: Data too long for column 'body' at row 1
Transfer finished: 2 tables copied (4 rows), 0 skipped, 1 failed.
Error: 1 of 3 tables could not be copied. The reason for each is listed above.
```

##### How it behaves
- **One table at a time, one transaction per table.** If a table fails, it is rolled back and left empty, and the remaining tables are still copied. The command ends with an error when at least one table failed.
- **Only empty tables are filled.** A target table that already contains rows is skipped, so running the command twice does not duplicate data.
- **Parents before children.** Tables are ordered by the foreign keys in the target model, so a referenced table is filled before the table that references it.
- **Tables that reference themselves or each other.** No order of tables or rows satisfies such foreign keys while the data arrives. They are dropped on the target before the tables are filled and created again afterwards. If one cannot be created again (the copied data does not satisfy it), the command says so and prints the statement to create it by hand. A foreign key over several columns is left in place.
- **Columns the target numbers by itself** (identity, auto-increment, serial) receive the values of the source, and the counter continues after the largest copied value. This is handled for PostgreSQL, SQL Server and Oracle; MySQL does it on its own.
- **Columns the target computes** from other columns are left out of the copy.
- **Rows are read as a stream.** A large table is never loaded into memory as a whole; for MySQL this needs no setting in the JDBC URL.
- **Nothing is changed silently.** A value that does not fit the target column stops that table with a message naming the column, both types and the value. This includes numbers that are too large, numbers with more decimal places than the target column keeps, combinations with no meaning (a date into a number column), and text going into a true/false column unless it says true or false (`1`, `0`, `true`, `false`, `t`, `f`, `yes`, `no`, `y`, `n`, `on`, `off`).

##### Progress for programs
With `--progress-json` the command prints, between its ordinary messages, one JSON object per line that says what it is doing. A program reads the lines that are a JSON object with an `event` field and shows the rest as text.

```
{"event":"transfer.plan","source":"pg","target":"mysql","tables":["customer","account_order"]}
{"event":"table.start","table":"customer"}
{"event":"table.count.start","table":"customer"}
{"event":"table.count","table":"customer","total":2500}
{"event":"table.rows","table":"customer","rows":1000,"total":2500}
{"event":"table.rows","table":"customer","rows":2000,"total":2500}
{"event":"table.rows","table":"customer","rows":2500,"total":2500}
{"event":"table.end","table":"customer","status":"copied","rows":2500,"message":null}
{"event":"transfer.end","copied":2,"skipped":0,"failed":0,"rows":2504}
```

Event | When | Fields
--- | --- | ---
`transfer.plan` | Once, before the first table. | `source`, `target`, `tables` in the order they are copied.
`table.start` | The copy of a table begins. | `table`
`table.count.start` | The rows of the source table are being counted. On a large table this takes a while; show that it is counting. | `table`
`table.count` | The count is there. | `table`, `total` (null when the source could not say)
`table.rows` | A batch was written, so once per `--batch-size` rows. | `table`, `rows` written so far, `total`
`table.end` | The table is done. | `table`, `status` (`copied`, `skipped`, `failed`), `rows`, `message` (why it was skipped or failed)
`transfer.end` | Once, after the last table. | `copied`, `skipped`, `failed` tables and `rows` in total

The rows of `table.rows` are written but not final: a table is one transaction, and a table that fails afterwards is left empty. Its `table.end` then says `failed` with 0 rows.

The rows are counted only with this option (one `SELECT COUNT(*)` per table before it is copied). A table that is skipped because the target already has rows is not counted. A source table that has no table to go into is reported with a `table.end` right after `transfer.plan`.

##### Converters
Every column is handled by a default converter that uses plain JDBC. A specific converter is only needed where that is not enough. These are included:

Source | Target | What it does
--- | --- | ---
PostgreSQL `money` | any | Reads the amount as an exact decimal number.
PostgreSQL `uuid` | Oracle `RAW` | Writes the 16 bytes of the UUID.
MySQL `YEAR` | any | Reads the year as a number.
MySQL `BIT`, `TINYINT(1)` | PostgreSQL `bit` | Writes the bits as PostgreSQL expects them.
PostgreSQL `bit` | MySQL `BIT` | Writes the bits as the number they spell, which is how MySQL takes them.
any | PostgreSQL `bit` | Writes bits and true/false values as PostgreSQL expects them.
any | SQLite | Writes dates and times as the text SQLite's date functions read (`2024-02-29 13:14:15`), and refuses a decimal SQLite would round.
SQLite | any | Reads what a column was declared for: a date, time or timestamp from its text, a decimal exactly, 1 and 0 of a `BOOLEAN` column as true and false.

##### Writing your own converter
A converter is a class that extends `DefaultValueConverter`, overrides what it needs, and declares which columns it is for:

```java
@RosettaConverter(sourceDb = "postgres", sourceTypes = "money")
public class PostgresMoneyConverter extends DefaultValueConverter {
    @Override
    public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
        String text = source.getString(index);
        return text == null ? null : parse(text);
    }
}
```

`@RosettaConverter` takes up to four things: `sourceDb`, `sourceTypes`, `targetDb`, `targetTypes`. Anything left out means "any". Database names are the `dbType` values of the config file; type names are written the way the database reports them (the error message of a failed column shows both names). For each column the most specific converter wins:

1. source type and target type (an exact pair)
2. source type, any target
3. any source, target type
4. a whole source database, or a whole target database
5. the default converter

A converter that names both a source type and a target type can override `transfer(...)` and work on the source row and the target statement directly.

To use a converter that is not part of Rosetta, put its jar into the drivers folder and name its package in the `ROSETTA_CONVERTER_PACKAGES` environment variable (several packages are separated by commas):

    export ROSETTA_CONVERTER_PACKAGES=com.example.converters

A converter that needs classes of a JDBC driver goes into the same subfolder as that driver (see [drivers](drivers.md)).

##### What a database needs done differently
Besides converters for values there is one more extension point, for the few things a database needs done differently around the rows: how to read as a stream, how to write into identity columns. The default does nothing special. A database gets its own class by implementing `TransferDialect` and registering it for its `dbType`:

```java
@RosettaModule(name = "mysql", type = RosettaModuleTypes.TRANSFER_DIALECT)
public class MySqlTransferDialect implements TransferDialect {
    @Override
    public void streamRows(Statement select, int batchSize) throws SQLException {
        select.setFetchSize(Integer.MIN_VALUE);
    }
}
```

##### Additional Notes
- **Time zones with MySQL**: timestamps without a time zone are always copied exactly. For timestamps with a time zone (PostgreSQL `timestamptz`), add `connectionTimeZone=SERVER` to the MySQL JDBC URL when the MySQL server and the machine running rosetta are in different time zones; otherwise the values are shifted by the difference.
- **The target column types decide whether the data fits.** The tables `compile` and `apply` create keep the precision, scale and length of the source, so data normally fits. A table you created or changed by hand with narrower columns is reported as failed and left empty.
- **Types without a counterpart**: a few combinations have no converter and fail with a message, for example a PostgreSQL `bit` field of several bits into a SQL Server `bit` or a Kinetica `int8`, which hold a single bit and a small number. A PostgreSQL `bit` or `interval` going to Oracle becomes text (`VARCHAR2`) and is copied as it is written.
- **Kinetica as the target**: Kinetica accepts a foreign key only between tables whose shard keys line up. When it refuses one, `apply` creates the table without that key and prints a warning naming it, so the table can still be filled.
- **DuckDB as the target**: DuckDB takes a foreign key only when the table is created, and checks it against the rows that were there before each statement. A table that references itself, or tables that reference each other, could not be filled that way, so `apply` creates them without that key and prints a warning naming it. Other foreign keys are created with the table, without `ON DELETE` rules (DuckDB has none). A decimal column without a size becomes `DECIMAL(38,10)`.
- **DuckDB as the source**: nested types (`STRUCT`, `MAP`, `LIST`, arrays, `UNION`) and `INTERVAL` are copied as text. Foreign keys are not read from DuckDB, so the target tables come without them. A `VARCHAR` has no length in DuckDB; in MySQL it becomes `text`, which can not be a primary key there.
- **DuckDB 1.x and 2.x**: when programs on DuckDB 1.x open the same database file, give the connection `driver: duckdb_jdbc-1` (see [drivers](drivers.md)).
- **SQLite as the target**: SQLite has no schemas, so the tables are created by their name alone, whatever schema they had in the source. It has no exact decimal type: a decimal is kept as a floating point number of about 15 digits, and a value with more digits stops its table with a message. Dates and times are written as text (`1990-05-17`, `2024-02-29 13:14:15`, `08:30:00`), a time with a time zone, a uuid and JSON as text as well. Of an existing table only columns can be added or dropped.
- **SQLite as the source**: the tables have no schema; on a target that has schemas they go into the schema named in the target connection (`schemaName`), or the target's default schema when it names none. A column can be declared with any type name; one that rosetta does not know is treated as SQLite treats it (its "type affinity").
- **MySQL `TINYINT(1)`** goes to DuckDB and SQLite as a true/false column. A MySQL `BIT` of several bits does not fit there and stops its table with a message.
- **Not covered**: creating the target tables, appending to or merging with existing rows, resuming an interrupted run, copying several tables in parallel.
