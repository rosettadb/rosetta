package integration;

import com.adaptivescale.rosetta.common.DriverManagerDriverProvider;
import com.adaptivescale.rosetta.common.helpers.DatabaseTraits;
import com.adaptivescale.rosetta.common.models.Database;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DuckDB as the source and as the target of a transfer, against PostgreSQL and MySQL in
 * containers. Every test does what the commands do one after another: extract the source,
 * translate the model, create the tables on the target the way apply does, copy the rows.
 * DuckDB runs inside the test process, on its own file per test.
 */
@Testcontainers
public class DuckDbTransferIntegrationTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4").withUsername("root");

    @TempDir
    Path directory;

    @Test
    @DisplayName("Postgres to DuckDB: common types, decimals, money, time zones, uuid, json, bytes and a foreign key")
    void postgresToDuckDb() throws Exception {
        Connection postgres = postgresConnection("to_duck");
        Connection duckdb = duckDbConnection("from_postgres");
        runOnPostgres("CREATE SCHEMA to_duck;"
                + "CREATE TABLE to_duck.customer (id int PRIMARY KEY, name varchar(50) NOT NULL, balance money,"
                + " price numeric(12,3), ratio double precision, small smallint, big bigint, active boolean, born date,"
                + " seen timestamp, seen_at timestamptz, opens time, note text, photo bytea, settings json, uid uuid,"
                + " ip inet, code char(3));"
                + "CREATE TABLE to_duck.account_order (id int PRIMARY KEY, customer_id int NOT NULL REFERENCES to_duck.customer(id), items int);"
                + "INSERT INTO to_duck.customer VALUES (1, 'Ada', 1234.50, 10.125, 0.5, 7, 9007199254740993, true, '1990-05-17',"
                + " '2024-02-29 13:14:15', '2024-02-29 13:14:15+00', '08:30:00', 'first', '\\xcafe', '{\"plan\": \"pro\"}',"
                + " '6f1c2f6e-2b1a-4b0e-9c57-0d3b5f1e2a11', '192.168.1.10', 'abc');"
                + "INSERT INTO to_duck.customer (id, name) VALUES (2, 'Bob');"
                + "INSERT INTO to_duck.account_order VALUES (10, 1, 3), (11, 2, 1);");

        Database sourceModel = extract(postgres);
        Database targetModel = TranslatorFactory.translator("postgres", "duckdb").translate(sourceModel);
        createTables(duckdb, targetModel);

        TransferResult result = TransferFactory.transfer(postgres, duckdb, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        List<String> processed = names(result);
        assertTrue(processed.indexOf("customer") < processed.indexOf("account_order"), processed.toString());
        assertCopied(result, "customer", 2);
        assertCopied(result, "account_order", 2);
        assertEquals("Ada|1234.50|10.125|0.5|7|9007199254740993|true|1990-05-17|2024-02-29 13:14:15|08:30:00|first|cafe|pro"
                        + "|6f1c2f6e-2b1a-4b0e-9c57-0d3b5f1e2a11|192.168.1.10|abc",
                onDuckDb(duckdb, "SELECT concat_ws('|', name, balance, price, ratio, small, big, active, born, seen, opens, note,"
                        + " lower(hex(photo)), settings->>'plan', uid, ip, code) FROM to_duck.customer WHERE id = 1"));
        assertEquals("2024-02-29 13:14:15", onDuckDb(duckdb,
                "SELECT strftime(seen_at AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M:%S') FROM to_duck.customer WHERE id = 1"));
        assertEquals("1", onDuckDb(duckdb, "SELECT count(*) FROM to_duck.customer WHERE id = 2 AND balance IS NULL"
                + " AND price IS NULL AND active IS NULL AND born IS NULL AND seen IS NULL AND seen_at IS NULL"
                + " AND opens IS NULL AND note IS NULL AND photo IS NULL AND settings IS NULL AND uid IS NULL"));
        assertEquals("4", onDuckDb(duckdb, "SELECT sum(items) FROM to_duck.account_order"));
        // The table is as the model says: the key is part of it, and a second apply has nothing to do.
        assertEquals("1", onDuckDb(duckdb, "SELECT count(*) FROM duckdb_constraints()"
                + " WHERE table_name = 'account_order' AND constraint_type = 'FOREIGN KEY'"));
        assertEquals(List.of(), changesFor(duckdb, targetModel));
    }

    @Test
    @DisplayName("DuckDB to Postgres: common types, large and unsigned numbers, uuid, json, bytes, a list and an enum")
    void duckDbToPostgres() throws Exception {
        Connection duckdb = duckDbConnection("to_postgres");
        Connection postgres = postgresConnection("main");
        runOnDuckDb(duckdb, "CREATE TABLE item (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, price DECIMAL(12,3),"
                + " ratio DOUBLE, tiny TINYINT, big BIGINT, huge HUGEINT, unsigned_big UBIGINT, active BOOLEAN, born DATE,"
                + " seen TIMESTAMP, seen_at TIMESTAMPTZ, opens TIME, photo BLOB, settings JSON, uid UUID,"
                + " tags VARCHAR[], kind ENUM('small', 'large'))");
        runOnDuckDb(duckdb, "INSERT INTO item VALUES (1, 'Lamp', 10.125, 0.5, 7, 9007199254740993,"
                + " 170141183460469231731687303715884105727, 18446744073709551615, TRUE, DATE '1990-05-17',"
                + " TIMESTAMP '2024-02-29 13:14:15', TIMESTAMPTZ '2024-02-29 13:14:15+00', TIME '08:30:00', '\\xCA\\xFE'::BLOB,"
                + " '{\"plan\": \"pro\"}', '6f1c2f6e-2b1a-4b0e-9c57-0d3b5f1e2a11', ['a', 'b'], 'large')");
        runOnDuckDb(duckdb, "INSERT INTO item (id, name) VALUES (2, 'Desk')");

        Database sourceModel = extract(duckdb);
        Database targetModel = TranslatorFactory.translator("duckdb", "postgres").translate(sourceModel);
        createTables(postgres, targetModel);

        TransferResult result = TransferFactory.transfer(duckdb, postgres, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        assertCopied(result, "item", 2);
        assertEquals("Lamp|10.125|0.5|7|9007199254740993|170141183460469231731687303715884105727|18446744073709551615|t"
                        + "|1990-05-17|2024-02-29 13:14:15|08:30:00|cafe|pro|6f1c2f6e-2b1a-4b0e-9c57-0d3b5f1e2a11|[a, b]|large",
                onPostgres("SELECT concat_ws('|', name, price, ratio, tiny, big, huge, unsigned_big, active, born, seen, opens,"
                        + " encode(photo, 'hex'), settings->>'plan', uid, tags, kind) FROM main.item WHERE id = 1"));
        assertEquals("2024-02-29 13:14:15", onPostgres(
                "SELECT to_char(seen_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') FROM main.item WHERE id = 1"));
        assertEquals("1", onPostgres("SELECT count(*) FROM main.item WHERE id = 2 AND price IS NULL AND huge IS NULL"
                + " AND active IS NULL AND seen IS NULL AND photo IS NULL AND settings IS NULL AND uid IS NULL AND tags IS NULL"));
    }

    @Test
    @DisplayName("MySQL to DuckDB and back into a second MySQL database")
    void mySqlToDuckDbAndBack() throws Exception {
        Connection mysql = mysqlConnection(MYSQL.getDatabaseName());
        Connection duckdb = duckDbConnection("from_mysql");
        runOnMySql("CREATE TABLE gadget (id int PRIMARY KEY, name varchar(40) NOT NULL, made year, in_stock tinyint(1),"
                + " created datetime, price decimal(12,3), ratio double, big bigint unsigned, picture blob,"
                + " kind enum('small','large'), opens time)");
        runOnMySql("INSERT INTO gadget VALUES (1, 'Lamp', 2024, 1, '2024-02-29 13:14:15', 10.125, 0.5,"
                + " 18446744073709551615, x'CAFE', 'large', '13:14:15')");
        runOnMySql("INSERT INTO gadget (id, name) VALUES (2, 'Desk')");

        Database mysqlModel = extract(mysql);
        Database duckModel = TranslatorFactory.translator("mysql", "duckdb").translate(mysqlModel);
        createTables(duckdb, duckModel);
        TransferResult intoDuckDb = TransferFactory.transfer(mysql, duckdb, new DriverManagerDriverProvider())
                .transfer(mysqlModel, duckModel);

        assertCopied(intoDuckDb, "gadget", 2);
        String schema = "\"" + MYSQL.getDatabaseName() + "\"";
        assertEquals("Lamp|2024|true|2024-02-29 13:14:15|10.125|0.5|18446744073709551615|cafe|large|13:14:15",
                onDuckDb(duckdb, "SELECT concat_ws('|', name, made, in_stock, created, price, ratio, big, lower(hex(picture)),"
                        + " kind, opens) FROM " + schema + ".gadget WHERE id = 1"));

        // And out of DuckDB again, into a MySQL database of its own.
        runOnMySql("CREATE DATABASE back");
        Connection duckSource = duckDbConnection("from_mysql");
        duckSource.setSchemaName(MYSQL.getDatabaseName());
        Database fromDuck = extract(duckSource);
        DatabaseTraits.moveToSchema(fromDuck, "back");
        Database backModel = TranslatorFactory.translator("duckdb", "mysql").translate(fromDuck);
        Connection back = mysqlConnection("back");
        createTables(back, backModel);
        DatabaseTraits.moveToSchema(fromDuck, MYSQL.getDatabaseName());
        TransferResult intoMySql = TransferFactory.transfer(duckSource, back, new DriverManagerDriverProvider())
                .transfer(fromDuck, backModel);

        assertCopied(intoMySql, "gadget", 2);
        assertEquals("in_stock=tinyint(1),name=text,price=decimal(12,3)", onMySql("SELECT GROUP_CONCAT(CONCAT(column_name, '=', column_type)"
                + " ORDER BY column_name) FROM information_schema.columns WHERE table_schema = 'back'"
                + " AND table_name = 'gadget' AND column_name IN ('in_stock', 'name', 'price')"));
        assertEquals("Lamp|2024|1|2024-02-29 13:14:15|10.125|0.5|18446744073709551615|CAFE|large|13:14:15",
                onMySql("SELECT CONCAT_WS('|', name, made, in_stock, created, price, ratio, big, HEX(picture), kind, opens)"
                        + " FROM back.gadget WHERE id = 1"));
        assertEquals("1", onMySql("SELECT COUNT(*) FROM back.gadget WHERE id = 2 AND made IS NULL AND price IS NULL"
                + " AND picture IS NULL"));
    }

    private static void assertCopied(TransferResult result, String table, long rows) {
        TableTransferResult tableResult = result.getTables().get(names(result).indexOf(table));
        assertEquals(Status.COPIED, tableResult.getStatus(), tableResult.getMessage());
        assertEquals(rows, tableResult.getRows());
    }

    private static List<String> names(TransferResult result) {
        return result.getTables().stream().map(TableTransferResult::getTableName).collect(Collectors.toList());
    }

    private Connection duckDbConnection(String name) {
        Connection connection = new Connection();
        connection.setName(name);
        connection.setDbType("duckdb");
        // DuckDB names the catalog after the database file.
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

    private static void runOnDuckDb(Connection duckdb, String statement) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(duckdb.getUrl());
             Statement jdbcStatement = jdbc.createStatement()) {
            jdbcStatement.execute(statement);
        }
    }

    private static String onDuckDb(Connection duckdb, String query) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(duckdb.getUrl())) {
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
