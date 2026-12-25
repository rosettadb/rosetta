## Downloading Drivers
You need the JDBC drivers to connect to the sources/targets that you will use with the rosetta tool.
The JDBC drivers for the rosetta supported databases can be downloaded from the following URLs:

- [BigQuery JDBC 1.13.1](https://repo1.maven.org/maven2/com/google/cloud/google-cloud-bigquery-jdbc/1.13.1/google-cloud-bigquery-jdbc-1.13.1-all.jar)
- [Snowflake JDBC 4.4.2](https://repo1.maven.org/maven2/net/snowflake/snowflake-jdbc/4.4.2/snowflake-jdbc-4.4.2.jar)
- [Postgresql JDBC 42.7.15](https://jdbc.postgresql.org/download/postgresql-42.7.15.jar)
- [MySQL JDBC 26.10.0](https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.jar)
- [Kinetica JDBC 7.2.3.36](https://repo1.maven.org/maven2/com/kinetica/kinetica-jdbc/7.2.3.36/kinetica-jdbc-7.2.3.36-jar-with-dependencies.jar)
- [Google Cloud Spanner JDBC 2.53.0](https://repo1.maven.org/maven2/com/google/cloud/google-cloud-spanner-jdbc/2.53.0/google-cloud-spanner-jdbc-2.53.0-single-jar-with-dependencies.jar)
- [SQL Server JDBC 13.6.3](https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/13.6.3.jre11/mssql-jdbc-13.6.3.jre11.jar)
- [DB2 JDBC 12.1.5.0](https://repo1.maven.org/maven2/com/ibm/db2/jcc/12.1.5.0/jcc-12.1.5.0.jar)
- [Oracle JDBC 23.26.4.0.0](https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/23.26.4.0.0/ojdbc11-23.26.4.0.0.jar)
- [Redshift JDBC 2.3.1](https://s3.amazonaws.com/redshift-downloads/drivers/jdbc/2.3.1/redshift-jdbc42-2.3.1.jar)
- [DuckDB JDBC 2.0.1.0](https://repo1.maven.org/maven2/org/duckdb/duckdb_jdbc/2.0.1.0/duckdb_jdbc-2.0.1.0.jar)
- [Databricks JDBC 3.5.0](https://repo1.maven.org/maven2/com/databricks/databricks-jdbc/3.5.0/databricks-jdbc-3.5.0.jar)
- [DuckDB JDBC 1.5.6.0](https://repo1.maven.org/maven2/org/duckdb/duckdb_jdbc/1.5.6.0/duckdb_jdbc-1.5.6.0.jar), for database files that programs on DuckDB 1.x open as well (see [drivers](drivers.md), "Two versions of one driver")
- [SQLite JDBC 3.55.0.0](https://repo1.maven.org/maven2/org/xerial/sqlite-jdbc/3.55.0.0/sqlite-jdbc-3.55.0.0.jar)

Put a driver that is a single `.jar` straight into the drivers folder. A driver made of several jars goes into a subfolder of its own. Each driver is loaded separately, so drivers that bring their own copies of the same libraries (for example BigQuery and Google Cloud Spanner) can be installed side by side. See [drivers](drivers.md).

The BigQuery driver is Google's own JDBC driver. It uses the same connection strings as the Simba driver that was listed here before; the Simba driver still works when its jars are kept together in one subfolder.

### Example connection string configurations for databases

### BigQuery (service-based authentication OAuth 0)
```
url: jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;ProjectId=<PROJECT-ID>;AdditionalProjects=bigquery-public-data;OAuthType=0;OAuthServiceAcctEmail=<EMAIL>;OAuthPvtKeyPath=<SERVICE-ACCOUNT-PATH>
```

### BigQuery (pre-generated token authentication OAuth 2)
```
jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;OAuthType=2;ProjectId=<PROJECT-ID>;OAuthAccessToken=<ACCESS-TOKEN>;OAuthRefreshToken=<REFRESH-TOKEN>;OAuthClientId=<CLIENT-ID>;OAuthClientSecret=<CLIENT-SECRET>;
```

### BigQuery (application default credentials authentication OAuth 3)
```
jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;OAuthType=3;ProjectId=<PROJECT-ID>;
```

### Snowflake
```
url: jdbc:snowflake://<HOST>:443/?db=<DATABASE>&user=<USER>&password=<PASSWORD>
```

### PostgreSQL
```
url: jdbc:postgresql://<HOST>:5432/<DATABASE>?user=<USER>&password=<PASSWORD>
```

### MySQL
```
url: jdbc:mysql://<USER>:<PASSWORD>@<HOST>:3306/<DATABASE>
```

### Kinetica
```
url: jdbc:kinetica:URL=http://<HOST>:9191;CombinePrepareAndExecute=1
```
With the 7.2 driver the connection also needs `databaseName: kinetica` in the config file; with an empty database name no tables are found.

### Google Cloud Spanner
```
url: jdbc:cloudspanner:/projects/my-project/instances/my-instance/databases/my-db;credentials=/path/to/credentials.json
```

### Google CLoud Spanner (Emulator)
```
url: jdbc:cloudspanner://localhost:9010/projects/test/instances/test/databases/test?autoConfigEmulator=true
```

### SQL Server
```
url: jdbc:sqlserver://<HOST>:1433;databaseName=<DATABASE>
```

### DB2
```
url: jdbc:db2://<HOST>:50000;<DATABASE>
```

### ORACLE
```
url: jdbc:oracle:thin:<HOST>:1521:<SID>
```