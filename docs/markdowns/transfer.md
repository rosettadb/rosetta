## Copy table data from a source database to a target database

### Command: transfer
The transfer command copies the rows of every table in the source model into the table with the same name in the target database. Values are converted from the source column type to the target column type on the way.

    rosetta [-c, --config CONFIG_FILE] transfer [-h, --help] [-s, --source CONNECTION_NAME] [-t, --target CONNECTION_NAME] [--batch-size ROWS]

Parameter | Description
--- | ---
-h, --help | Show the help message and exit.
-c, --config CONFIG_FILE | YAML config file. If none is supplied it will use main.conf in the current directory if it exists.
-s, --source CONNECTION_NAME | The connection to read from.
-t, --target CONNECTION_NAME | The connection to write to.
--batch-size ROWS (Optional) | Number of rows read and written at a time. Default is `1000`.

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
- **Not covered**: creating the target tables, appending to or merging with existing rows, resuming an interrupted run, copying several tables in parallel.
