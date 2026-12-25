## Ask rosetta what it can do

### Command: capabilities
The capabilities command prints what the installed version of rosetta can do, as JSON. It is meant for programs that drive rosetta (an IDE, a pipeline) and need to know what to offer before they run anything: whether a command or option exists in this version, what is supported for each database, and which pairs of databases `transfer` works for.

    rosetta capabilities [-h, --help]

It needs no config file and connects to nothing. Everything in the answer is read from the build itself (the parts registered for each database, the translation matrix, the driver list), so it always matches the version that answers. The one list kept by hand is which transfer pairs were run against real databases (`cli/src/main/resources/transfer_verified.yaml`).

A version of rosetta that has no `capabilities` command ends with an error; a program takes that as "an older version, none of this is available".

##### Example Output (shortened):
```json
{
  "schemaVersion" : 1,
  "version" : "3.0.0",
  "commands" : [ "apply", "capabilities", "compile", "diff", "drivers", "extract", "transfer", "validate" ],
  "features" : {
    "transfer" : true,
    "transferProgressJson" : true,
    "applySafeMode" : true,
    "applyDryRun" : true,
    "connectionDriver" : true,
    "connectionTables" : true
  },
  "databases" : {
    "duckdb" : {
      "extract" : "dedicated",
      "apply" : true,
      "translatesTo" : [ "bigquery", "mysql", "postgres", "sqlite" ],
      "transferDialect" : "default",
      "drivers" : [
        { "name" : "DuckDB 2.0.1.0", "file" : "duckdb_jdbc-2.0.1.0.jar", "bundled" : true },
        { "name" : "DuckDB 1.5.6.0", "file" : "duckdb_jdbc-1.5.6.0.jar", "bundled" : true }
      ]
    }
  },
  "transfer" : {
    "pairs" : [
      { "source" : "duckdb", "target" : "postgres", "verified" : true },
      { "source" : "duckdb", "target" : "snowflake", "verified" : false }
    ]
  },
  "driversFolder" : {
    "path" : "/opt/rosetta/drivers",
    "installed" : [ "duckdb_jdbc-1.5.6.0.jar", "duckdb_jdbc-2.0.1.0.jar", "postgresql-42.7.15.jar" ]
  }
}
```

##### What the fields mean

Field | Meaning
--- | ---
`schemaVersion` | The version of this format. Fields are only ever added; the number is raised when a field changes its meaning or goes away.
`version` | The version of rosetta, as `rosetta --version` prints it.
`commands` | The commands this version has.
`features` | Options that were added over time. A program checks the one it wants to use: `transferProgressJson` is `transfer --progress-json`, `applySafeMode` is `apply --safe-mode`, `applyDryRun` is `apply --dry-run`, `connectionDriver` is the `driver` key of a connection, `connectionTables` is its `tables` list.
`databases` | One entry per `dbType`.
`databases.<type>.extract` | `dedicated` when rosetta has its own way of reading this database, `generic` when it reads it through plain JDBC. Every database can be extracted.
`databases.<type>.apply` | Whether rosetta can create and change tables on this database (`compile`, `apply`). A database without it can not be the target of a transfer.
`databases.<type>.translatesTo` | The databases this database's column types can be translated into (`extract -t`, `compile`). The database itself is not listed: the same kind of database on both sides needs no translation.
`databases.<type>.transferDialect` | `dedicated` when `transfer` does something special for this database (streaming, identity columns), `default` otherwise.
`databases.<type>.drivers` | The drivers of the driver list for this database: the name in `rosetta drivers --list`, the file it has in the drivers folder, and whether the `*-with-drivers` downloads contain it.
`transfer.pairs` | Every source and target for which `extract -t`, `apply` and `transfer` have what they need: the source's types can be translated into the target's, and the target's tables can be created. `verified` is true for the pairs that were run end to end against real databases; the others are built from the same parts but were not run.
`driversFolder` | The drivers folder in use and the drivers that are in it right now (jar files and subfolders).
