## List and manage supported database JDBC drivers

### Command: drivers
This command can list drivers that are listed in a `drivers.yaml` file and by choosing a driver you can download it to the `ROSETTA_DRIVERS` directory which will be automatically ready to use.

    rosetta drivers [-h, --help] [-f, --file] [--list] <indexToDownload> [-dl, --download]

Parameter | Description
--- | ---
-h, --help | Show the help message and exit.
-f, --file DRIVERS_FILE | YAML drivers file path.  If none is supplied it will use drivers.yaml in the current directory and then fallback to our default one.
--list | Used to list all available drivers.
-dl, --download | Used to download selected driver by index.
indexToDownload | Chooses which driver to download depending on the index of the driver.


***Example*** (drivers.yaml)

```yaml
- name: MySQL 26.10.0
  dbType: mysql
  link: https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.jar
- name: Postgresql 42.7.15
  dbType: postgres
  link: https://jdbc.postgresql.org/download/postgresql-42.7.15.jar
```

The list that ships with Rosetta is `cli/src/main/resources/drivers.yaml`. In that file `bundled: true` marks the drivers that are packaged into the `*-with-drivers` downloads, and `dbType` says which connections a driver is for (optional; `rosetta capabilities` reports it).

### The drivers folder
Drivers are loaded from the drivers folder: the `drivers` folder next to `bin` and `lib` of the installation, or the folder named in the `ROSETTA_DRIVERS` environment variable.

Each driver is loaded on its own, separate from the other drivers, so two drivers that bring different versions of the same library do not get in each other's way:

- **A `.jar` file placed directly in the folder is one driver.** Most drivers are a single jar.
- **A subfolder is one driver.** A driver that is made of several jars needs all of them together in one subfolder.

Any JDBC driver works, also one that is not in the list above: Rosetta finds a driver through the standard JDBC marker inside its jar and uses the one that accepts the connection URL.

`rosetta drivers <index> --download` follows this layout: a `.jar` link is saved straight into the folder, a `.zip` link is unpacked into a subfolder of its own.

If a driver reports that it cannot find one of its own classes, it is made of several jars that are not together: move them into one subfolder.

### Two versions of one driver
Two versions of a driver can be in the folder at the same time. Both accept the same connection URL, so rosetta has to pick one:

- Without anything else, the newest one by name is used: `duckdb_jdbc-2.0.1.0.jar` before `duckdb_jdbc-1.5.6.0.jar`.
- A connection can name the one it wants with `driver`: the name, or a part of the name, of the jar file or subfolder.

```yaml
connections:
  - name: warehouse
    dbType: duckdb
    databaseName: warehouse
    url: jdbc:duckdb:/data/warehouse.duckdb
    driver: duckdb_jdbc-1
```

When no driver with that name accepts the URL, the command ends with an error that lists the ones that do.

**DuckDB 1.x and 2.x.** The driver list has both, and the `*-with-drivers` downloads contain both. DuckDB 2 reads and writes a database file made by DuckDB 1 and leaves it readable for DuckDB 1. A file that DuckDB 2 creates can not be opened by DuckDB 1 ("Trying to read a database file with version number 69"). So when other programs that are still on DuckDB 1.x open the same file, and rosetta may be the one to create it, give the connection `driver: duckdb_jdbc-1`.

### Usage reporting of the drivers
Two drivers report usage data to their vendor unless told otherwise: Databricks (3.x) and Google's BigQuery driver. Rosetta turns this off on every connection it opens, by passing the driver's own switch:

Database | Switch | Value Rosetta sets
--- | --- | ---
Databricks | `EnableTelemetry` | `0`
BigQuery | `EnableDiagnosticTelemetry` | `0`

To turn it back on, set the switch in the connection URL (for example `;EnableTelemetry=1`); a switch that is present in the URL is left alone. Other drivers get nothing extra.
