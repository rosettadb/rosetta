## Downloading Drivers
You need the JDBC drivers to connect to the sources/targets that you will use with the rosetta tool.
The JDBC drivers for the rosetta supported databases can be downloaded from the following URLs:

- [BigQuery JDBC 4.2 (Simba 1.9.0)](https://storage.googleapis.com/simba-bq-release/jdbc/SimbaJDBCDriverforGoogleBigQuery42_1.9.0.1001.zip)
- [Snowflake JDBC 4.4.2](https://repo1.maven.org/maven2/net/snowflake/snowflake-jdbc/4.4.2/snowflake-jdbc-4.4.2.jar)
- [Postgresql JDBC 42.7.15](https://jdbc.postgresql.org/download/postgresql-42.7.15.jar)
- [MySQL JDBC 26.10.0](https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.jar)
- [Kinetica JDBC 7.1.7.7](https://github.com/kineticadb/kinetica-client-jdbc/archive/refs/tags/v7.1.7.7.zip)
- [Google Cloud Spanner JDBC 2.53.0](https://repo1.maven.org/maven2/com/google/cloud/google-cloud-spanner-jdbc/2.53.0/google-cloud-spanner-jdbc-2.53.0-single-jar-with-dependencies.jar)
- [SQL Server JDBC 13.6.3](https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/13.6.3.jre11/mssql-jdbc-13.6.3.jre11.jar)
- [DB2 JDBC 12.1.5.0](https://repo1.maven.org/maven2/com/ibm/db2/jcc/12.1.5.0/jcc-12.1.5.0.jar)
- [Oracle JDBC 23.26.4.0.0](https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/23.26.4.0.0/ojdbc11-23.26.4.0.0.jar)
- [Redshift JDBC 2.3.1](https://s3.amazonaws.com/redshift-downloads/drivers/jdbc/2.3.1/redshift-jdbc42-2.3.1.jar)
- [DuckDB JDBC 2.0.1.0](https://repo1.maven.org/maven2/org/duckdb/duckdb_jdbc/2.0.1.0/duckdb_jdbc-2.0.1.0.jar)
- [Databricks JDBC 3.5.0](https://repo1.maven.org/maven2/com/databricks/databricks-jdbc/3.5.0/databricks-jdbc-3.5.0.jar)

Put only the drivers you use into the drivers folder. Some drivers bring their own copies of the same libraries (for example BigQuery and Google Cloud Spanner), and those can clash when both are present.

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