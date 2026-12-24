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
ERROR: big_number: failed, the target database rejected rows 1 to 1: Data truncation: Out of range value for column 'amount' at row 1
Transfer finished: 2 tables copied (4 rows), 0 skipped, 1 failed.
Error: 1 of 3 tables could not be copied. The reason for each is listed above.
```

##### How it behaves
- **One table at a time, one transaction per table.** If a table fails, it is rolled back and left empty, and the remaining tables are still copied. The command ends with an error when at least one table failed.
- **Only empty tables are filled.** A target table that already contains rows is skipped, so running the command twice does not duplicate data.
- **Parents before children.** Tables are ordered by the foreign keys in the target model, so a referenced table is filled before the table that references it.
- **Nothing is changed silently.** A value that does not fit the target column stops that table with a message naming the column, both types and the value. This includes numbers that are too large, numbers with more decimal places than the target column keeps, and combinations with no meaning (a date into a number column).

##### Converters
Every column is handled by a default converter that uses plain JDBC. A specific converter is only needed where that is not enough. These are included:

Source | Target | What it does
--- | --- | ---
PostgreSQL `money` | any | Reads the amount as an exact decimal number.
PostgreSQL `inet` | MySQL `INT UNSIGNED` | Stores an IPv4 address as the number MySQL's `INET_ATON` produces.
MySQL `YEAR` | any | Reads the year as a number.
MySQL `BIT`, `TINYINT(1)` | PostgreSQL `bit` | Writes the bits as PostgreSQL expects them.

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

##### Additional Notes
- **Time zones with MySQL**: timestamps without a time zone are always copied exactly. For timestamps with a time zone (PostgreSQL `timestamptz`), add `connectionTimeZone=SERVER` to the MySQL JDBC URL when the MySQL server and the machine running rosetta are in different time zones; otherwise the values are shifted by the difference.
- **Large MySQL tables as a source**: add `useCursorFetch=true` to the MySQL JDBC URL so that rows are read as a stream and not loaded into memory at once.
- **Check the target column types first**: the generated target schema decides whether the data fits. For example, a decimal column created without decimal places cannot take values that have them; `transfer` reports such a table as failed and leaves it empty.
- **Foreign keys within the data**: tables that reference each other, or a table that references itself, depend on the order of the rows and may be rejected by the target database.
- **Not covered**: creating the target tables, appending to or merging with existing rows, resuming an interrupted run, copying several tables in parallel.
