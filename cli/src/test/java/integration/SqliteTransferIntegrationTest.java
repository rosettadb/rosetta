package integration;

import com.adaptivescale.rosetta.common.DriverManagerDriverProvider;
import com.adaptivescale.rosetta.common.helpers.DatabaseTraits;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.ddl.DDLFactory;
import com.adaptivescale.rosetta.ddl.change.model.Change;
import com.adaptivescale.rosetta.transfer.TableTransferResult;
import com.adaptivescale.rosetta.transfer.TableTransferResult.Status;
import com.adaptivescale.rosetta.transfer.TransferFactory;
import com.adaptivescale.rosetta.transfer.TransferResult;
import com.adaptivescale.rosetta.translator.TranslatorFactory;
import com.adataptivescale.rosetta.source.core.SourceGeneratorFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SQLite as the source and as the target of a transfer, against PostgreSQL and MySQL in
 * containers and against DuckDB. Every test does what the commands do one after another:
 * extract the source, translate the model, create the tables on the target the way apply
 * does, copy the rows. SQLite and DuckDB run inside the test process, on a file per test.
 */
@Testcontainers
public class SqliteTransferIntegrationTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4").withUsername("root");

    @TempDir
    Path directory;

    @Test
    @DisplayName("Extract from SQLite: declared types, sizes, NOT NULL, primary and foreign key, a type name of its own")
    void extractFromSqlite() throws Exception {
        Connection sqlite = sqliteConnection("extract");
        run(sqlite, "CREATE TABLE customer (id INTEGER PRIMARY KEY, name VARCHAR(50) NOT NULL, balance DECIMAL(12,3),"
                + " note TEXT, rating STARS)");
        run(sqlite, "CREATE TABLE account_order (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customer(id))");

        Database model = extract(sqlite);

        assertEquals("sqlite", model.getDatabaseType());
        Table customer = table(model, "customer");
        assertNull(customer.getSchema());
        Column name = column(customer, "name");
        assertEquals("VARCHAR", name.getTypeName());
        assertEquals(50, name.getPrecision());
        assertFalse(name.isNullable());
        Column balance = column(customer, "balance");
        assertEquals(12, balance.getPrecision());
        assertEquals(3, balance.getScale());
        assertTrue(balance.isNullable());
        assertEquals(0, column(customer, "note").getPrecision());
        assertTrue(column(customer, "id").isPrimaryKey());
        // Any name is a type in SQLite; the translation goes by what the column behaves like.
        assertEquals("numeric", column(customer, "rating").getFallbackType());
        assertNull(name.getFallbackType());
        assertEquals("customer", column(table(model, "account_order"), "customer_id").getForeignKeys().get(0).getPrimaryTableName());
    }

    @Test
    @DisplayName("Postgres to SQLite: dates and times as text, exact decimals, large numbers, bytes and a foreign key")
    void postgresToSqlite() throws Exception {
        Connection postgres = postgresConnection("to_sqlite");
        Connection sqlite = sqliteConnection("from_postgres");
        runOnPostgres("CREATE SCHEMA to_sqlite;"
                + "CREATE TABLE to_sqlite.customer (id int PRIMARY KEY, name varchar(50) NOT NULL, balance money,"
                + " price numeric(12,3), exact numeric(30,10), ratio double precision, big bigint, active boolean, born date,"
                + " seen timestamp, seen_at timestamptz, opens time, note text, photo bytea, settings json, uid uuid);"
                + "CREATE TABLE to_sqlite.account_order (id int PRIMARY KEY, customer_id int NOT NULL REFERENCES to_sqlite.customer(id), items int);"
                + "INSERT INTO to_sqlite.customer VALUES (1, 'Ada', 1234.50, 10.125, 1234567.1234567, 0.5,"
                + " 9007199254740993, true, '1990-05-17', '2024-02-29 13:14:15', '2024-02-29 13:14:15+00', '08:30:00', 'first',"
                + " '\\xcafe', '{\"plan\": \"pro\"}', '6f1c2f6e-2b1a-4b0e-9c57-0d3b5f1e2a11');"
                + "INSERT INTO to_sqlite.customer (id, name) VALUES (2, 'Bob');"
                + "INSERT INTO to_sqlite.account_order VALUES (10, 1, 3), (11, 2, 1);");

        Database sourceModel = extract(postgres);
        Database targetModel = TranslatorFactory.translator("postgres", "sqlite").translate(sourceModel);
        // What the extract command does for a target without schemas.
        DatabaseTraits.removeSchemas(targetModel);
        createTables(sqlite, targetModel);

        TransferResult result = TransferFactory.transfer(postgres, sqlite, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        assertCopied(result, "customer", 2);
        assertCopied(result, "account_order", 2);
        assertEquals("Ada|1234.5|10.125|1234567.1234567|0.5|9007199254740993|1|1990-05-17"
                        + "|2024-02-29 13:14:15|08:30:00|first|CAFE|pro|6f1c2f6e-2b1a-4b0e-9c57-0d3b5f1e2a11",
                single(sqlite, "SELECT name || '|' || balance || '|' || price || '|' || exact || '|' || ratio || '|' || big"
                        + " || '|' || active || '|' || born || '|' || seen || '|' || opens || '|' || note || '|' || hex(photo)"
                        + " || '|' || json_extract(settings, '$.plan') || '|' || uid FROM customer WHERE id = 1"));
        // SQLite's own date functions read what was written.
        assertEquals("2024-03-01 13:14:15", single(sqlite, "SELECT datetime(seen, '+1 day') FROM customer WHERE id = 1"));
        assertEquals("text|text|real", single(sqlite,
                "SELECT typeof(born) || '|' || typeof(seen) || '|' || typeof(exact) FROM customer WHERE id = 1"));
        assertEquals("1", single(sqlite, "SELECT count(*) FROM customer WHERE id = 2 AND balance IS NULL AND price IS NULL"
                + " AND active IS NULL AND born IS NULL AND seen IS NULL AND opens IS NULL AND photo IS NULL AND uid IS NULL"));
        assertEquals("4", single(sqlite, "SELECT sum(items) FROM account_order"));
        assertTrue(single(sqlite, "SELECT sql FROM sqlite_master WHERE name = 'account_order'")
                .contains("REFERENCES \"customer\"(\"id\")"));
        // A second apply has nothing to do.
        assertEquals(List.of(), changesFor(sqlite, targetModel));
    }

    @Test
    @DisplayName("Postgres to SQLite: a decimal with more digits than SQLite keeps is refused, not rounded")
    void aDecimalSqliteWouldRoundIsRefused() throws Exception {
        Connection postgres = postgresConnection("too_exact");
        Connection sqlite = sqliteConnection("too_exact");
        runOnPostgres("CREATE SCHEMA too_exact;"
                + "CREATE TABLE too_exact.ledger (id int PRIMARY KEY, amount numeric(30,10));"
                + "INSERT INTO too_exact.ledger VALUES (1, 12345678901234567890.1234567891);");

        Database sourceModel = extract(postgres);
        Database targetModel = TranslatorFactory.translator("postgres", "sqlite").translate(sourceModel);
        DatabaseTraits.removeSchemas(targetModel);
        createTables(sqlite, targetModel);

        TransferResult result = TransferFactory.transfer(postgres, sqlite, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        TableTransferResult ledger = result.getTables().get(0);
        assertEquals(Status.FAILED, ledger.getStatus());
        assertTrue(ledger.getMessage().contains("would be rounded"), ledger.getMessage());
        assertEquals("0", single(sqlite, "SELECT count(*) FROM ledger"));
    }

    @Test
    @DisplayName("SQLite to Postgres: text dates become dates, decimals stay exact, 1 and 0 become true and false")
    void sqliteToPostgres() throws Exception {
        Connection sqlite = sqliteConnection("to_postgres");
        Connection postgres = postgresConnection("from_sqlite");
        runOnPostgres("CREATE SCHEMA from_sqlite");
        run(sqlite, "CREATE TABLE item (id INTEGER PRIMARY KEY, name VARCHAR(40) NOT NULL, price DECIMAL(12,3),"
                + " exact NUMERIC(30,10), ratio REAL, big BIGINT, active BOOLEAN, born DATE, seen DATETIME, opens TIME,"
                + " note TEXT, photo BLOB, rating STARS)");
        run(sqlite, "INSERT INTO item VALUES (1, 'Lamp', 10.125, 1234567.1234567, 0.5, 9007199254740993, 1,"
                + " '1990-05-17', '2024-02-29 13:14:15', '08:30:00', 'first', x'CAFE', 4.5)");
        run(sqlite, "INSERT INTO item (id, name) VALUES (2, 'Desk')");

        Database sourceModel = extract(sqlite);
        Database targetModel = TranslatorFactory.translator("sqlite", "postgres").translate(sourceModel);
        // What the extract command does for a source without schemas.
        DatabaseTraits.moveToSchema(targetModel, postgres.getSchemaName());
        createTables(postgres, targetModel);

        TransferResult result = TransferFactory.transfer(sqlite, postgres, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        assertCopied(result, "item", 2);
        assertEquals("Lamp|10.125|1234567.1234567000|0.5|9007199254740993|t|1990-05-17|2024-02-29 13:14:15"
                        + "|08:30:00|first|cafe|4.5",
                onPostgres("SELECT concat_ws('|', name, price, exact, ratio, big, active, born, seen, opens, note,"
                        + " encode(photo, 'hex'), rating) FROM from_sqlite.item WHERE id = 1"));
        assertEquals("character varying|numeric|boolean|date|timestamp without time zone", onPostgres(
                "SELECT string_agg(data_type, '|' ORDER BY ordinal_position) FROM information_schema.columns"
                        + " WHERE table_schema = 'from_sqlite' AND table_name = 'item'"
                        + " AND column_name IN ('born', 'seen', 'price', 'active', 'name')"));
        assertEquals("1", onPostgres("SELECT count(*) FROM from_sqlite.item WHERE id = 2 AND price IS NULL AND active IS NULL"
                + " AND born IS NULL AND seen IS NULL AND photo IS NULL"));
        assertEquals(List.of(), changesFor(postgres, targetModel).stream()
                .filter(change -> change.getStatus() != Change.Status.ALTER).collect(Collectors.toList()));
    }

    @Test
    @DisplayName("MySQL to SQLite and back into a second MySQL database")
    void mySqlToSqliteAndBack() throws Exception {
        Connection mysql = mysqlConnection(MYSQL.getDatabaseName());
        Connection sqlite = sqliteConnection("from_mysql");
        runOnMySql("CREATE TABLE gadget (id int PRIMARY KEY, name varchar(40) NOT NULL, in_stock tinyint(1),"
                + " created datetime, born date, price decimal(12,3), ratio double, picture blob, opens time)");
        runOnMySql("INSERT INTO gadget VALUES (1, 'Lamp', 1, '2024-02-29 13:14:15', '1990-05-17', 10.125, 0.5, x'CAFE', '13:14:15')");
        runOnMySql("INSERT INTO gadget (id, name) VALUES (2, 'Desk')");

        Database mysqlModel = extract(mysql);
        Database sqliteModel = TranslatorFactory.translator("mysql", "sqlite").translate(mysqlModel);
        DatabaseTraits.removeSchemas(sqliteModel);
        createTables(sqlite, sqliteModel);
        TransferResult intoSqlite = TransferFactory.transfer(mysql, sqlite, new DriverManagerDriverProvider())
                .transfer(mysqlModel, sqliteModel);

        assertCopied(intoSqlite, "gadget", 2);
        assertEquals("Lamp|1|2024-02-29 13:14:15|1990-05-17|10.125|0.5|CAFE|13:14:15",
                single(sqlite, "SELECT name || '|' || in_stock || '|' || created || '|' || born || '|' || price || '|' || ratio"
                        + " || '|' || hex(picture) || '|' || opens FROM gadget WHERE id = 1"));

        runOnMySql("CREATE DATABASE back_from_sqlite");
        Connection back = mysqlConnection("back_from_sqlite");
        Database fromSqlite = extract(sqlite);
        Database backModel = TranslatorFactory.translator("sqlite", "mysql").translate(fromSqlite);
        DatabaseTraits.moveToSchema(backModel, "back_from_sqlite");
        createTables(back, backModel);
        TransferResult intoMySql = TransferFactory.transfer(sqlite, back, new DriverManagerDriverProvider())
                .transfer(fromSqlite, backModel);

        assertCopied(intoMySql, "gadget", 2);
        assertEquals("Lamp|1|2024-02-29 13:14:15|1990-05-17|10.125|0.5|CAFE|13:14:15",
                onMySql("SELECT CONCAT_WS('|', name, in_stock, created, born, price, ratio, HEX(picture), opens)"
                        + " FROM back_from_sqlite.gadget WHERE id = 1"));
        assertEquals("1", onMySql("SELECT COUNT(*) FROM back_from_sqlite.gadget WHERE id = 2 AND price IS NULL AND born IS NULL"));
    }

    @Test
    @DisplayName("SQLite to DuckDB and DuckDB to SQLite")
    void sqliteAndDuckDb() throws Exception {
        Connection sqlite = sqliteConnection("to_duck");
        Connection duckdb = duckDbConnection("from_sqlite");
        run(sqlite, "CREATE TABLE item (id INTEGER PRIMARY KEY, name VARCHAR(40) NOT NULL, price DECIMAL(12,3),"
                + " active BOOLEAN, born DATE, seen TIMESTAMP, photo BLOB)");
        run(sqlite, "INSERT INTO item VALUES (1, 'Lamp', 10.125, 1, '1990-05-17', '2024-02-29 13:14:15', x'CAFE')");
        run(sqlite, "INSERT INTO item (id, name) VALUES (2, 'Desk')");

        Database sqliteModel = extract(sqlite);
        Database duckModel = TranslatorFactory.translator("sqlite", "duckdb").translate(sqliteModel);
        DatabaseTraits.moveToSchema(duckModel, "main");
        createTables(duckdb, duckModel);
        TransferResult intoDuckDb = TransferFactory.transfer(sqlite, duckdb, new DriverManagerDriverProvider())
                .transfer(sqliteModel, duckModel);

        assertCopied(intoDuckDb, "item", 2);
        assertEquals("Lamp|10.125|true|1990-05-17|2024-02-29 13:14:15|cafe", single(duckdb,
                "SELECT concat_ws('|', name, price, active, born, seen, lower(hex(photo))) FROM main.item WHERE id = 1"));

        Connection back = sqliteConnection("from_duck");
        Database fromDuck = extract(duckdb);
        Database backModel = TranslatorFactory.translator("duckdb", "sqlite").translate(fromDuck);
        DatabaseTraits.removeSchemas(backModel);
        createTables(back, backModel);
        TransferResult intoSqlite = TransferFactory.transfer(duckdb, back, new DriverManagerDriverProvider())
                .transfer(fromDuck, backModel);

        assertCopied(intoSqlite, "item", 2);
        assertEquals("Lamp|10.125|1|1990-05-17|2024-02-29 13:14:15|CAFE", single(back,
                "SELECT name || '|' || price || '|' || active || '|' || born || '|' || seen || '|' || hex(photo) FROM item WHERE id = 1"));
        assertEquals("1", single(back, "SELECT count(*) FROM item WHERE id = 2 AND price IS NULL AND born IS NULL"));
    }

    private static void assertCopied(TransferResult result, String table, long rows) {
        List<String> names = result.getTables().stream().map(TableTransferResult::getTableName).collect(Collectors.toList());
        TableTransferResult tableResult = result.getTables().get(names.indexOf(table));
        assertEquals(Status.COPIED, tableResult.getStatus(), tableResult.getMessage());
        assertEquals(rows, tableResult.getRows());
    }

    private static Table table(Database model, String name) {
        return model.getTables().stream().filter(table -> table.getName().equals(name)).findFirst().orElseThrow();
    }

    private static Column column(Table table, String name) {
        return table.getColumns().stream().filter(column -> column.getName().equals(name)).findFirst().orElseThrow();
    }

    private Connection sqliteConnection(String name) {
        Connection connection = new Connection();
        connection.setName(name);
        connection.setDbType("sqlite");
        connection.setUrl("jdbc:sqlite:" + directory.resolve(name + ".sqlite"));
        return connection;
    }

    private Connection duckDbConnection(String name) {
        Connection connection = new Connection();
        connection.setName(name);
        connection.setDbType("duckdb");
        connection.setDatabaseName(name);
        connection.setUrl("jdbc:duckdb:" + directory.resolve(name + ".duckdb"));
        return connection;
    }

    private static Connection postgresConnection(String schema) {
        Connection connection = new Connection();
        connection.setName("postgres");
        connection.setDbType("postgres");
        connection.setDatabaseName(POSTGRES.getDatabaseName());
        connection.setSchemaName(schema);
        connection.setUrl(POSTGRES.getJdbcUrl());
        connection.setUserName(POSTGRES.getUsername());
        connection.setPassword(POSTGRES.getPassword());
        return connection;
    }

    private static Connection mysqlConnection(String database) {
        Connection connection = new Connection();
        connection.setName("mysql");
        connection.setDbType("mysql");
        connection.setDatabaseName(database);
        connection.setUrl(MYSQL.getJdbcUrl().replace("/" + MYSQL.getDatabaseName(), "/" + database));
        connection.setUserName(MYSQL.getUsername());
        connection.setPassword(MYSQL.getPassword());
        return connection;
    }

    private static Database extract(Connection connection) throws Exception {
        return SourceGeneratorFactory.sourceGenerator(connection).generate(connection);
    }

    /** The changes the apply command would make for a model. */
    private static List<Change<?>> changesFor(Connection target, Database model) throws Exception {
        return DDLFactory.changeFinderForDatabaseType(target.getDbType()).findChanges(model, extract(target));
    }

    /** Creates the tables of a model on a database, the way the apply command does. */
    private static void createTables(Connection target, Database model) throws Exception {
        String ddl = DDLFactory.changeHandler(target.getDbType()).createDDLForChanges(changesFor(target, model));
        DDLFactory.executor(target, new DriverManagerDriverProvider()).execute(ddl);
    }

    /** Runs a statement on a SQLite or DuckDB file. */
    private static void run(Connection connection, String statement) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(connection.getUrl());
             Statement jdbcStatement = jdbc.createStatement()) {
            jdbcStatement.execute(statement);
        }
    }

    /** First column of the first row of a query on a SQLite or DuckDB file. */
    private static String single(Connection connection, String query) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(connection.getUrl())) {
            return firstValue(jdbc, query);
        }
    }

    private static void runOnPostgres(String statements) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement statement = jdbc.createStatement()) {
            statement.execute(statements);
        }
    }

    private static String onPostgres(String query) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            return firstValue(jdbc, query);
        }
    }

    private static void runOnMySql(String statement) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement jdbcStatement = jdbc.createStatement()) {
            jdbcStatement.execute(statement);
        }
    }

    private static String onMySql(String query) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword())) {
            return firstValue(jdbc, query);
        }
    }

    private static String firstValue(java.sql.Connection jdbc, String query) throws SQLException {
        try (Statement statement = jdbc.createStatement(); ResultSet rows = statement.executeQuery(query)) {
            assertTrue(rows.next(), "no row returned by: " + query);
            return rows.getString(1);
        }
    }
}
