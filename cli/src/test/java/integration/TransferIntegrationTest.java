package integration;

import com.adaptivescale.rosetta.common.DriverManagerDriverProvider;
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
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Copies data between a real PostgreSQL and a real MySQL, going through the same steps a user
 * runs: extract the source, translate the model, create the tables on the target, transfer.
 */
@Testcontainers
public class TransferIntegrationTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4").withUsername("root");

    @Test
    @DisplayName("Postgres to MySQL: common types, decimals, money, inet, large numbers, bit fields and foreign key order")
    void postgresToMySql() throws Exception {
        Connection postgres = postgresConnection("shop");
        Connection mysql = mysqlConnection();
        runOnPostgres("CREATE SCHEMA shop;"
                + "CREATE TABLE shop.customer (id int PRIMARY KEY, name varchar(50) NOT NULL, balance money, ip inet,"
                + " price numeric(12,3), code char(3),"
                + " active boolean, born date, seen timestamp, note text, photo bytea, settings json);"
                + "CREATE TABLE shop.account_order (id int PRIMARY KEY, customer_id int NOT NULL REFERENCES shop.customer(id), items int);"
                + "CREATE TABLE shop.big_number (id int PRIMARY KEY, amount bigint);"
                + "CREATE TABLE shop.flag_set (code varchar(20) PRIMARY KEY, bits bit(8), one bit(1), label varchar);"
                + "INSERT INTO shop.flag_set VALUES ('F-1', B'10110001', B'1', 'hello'), ('F-2', B'00000000', B'0', NULL);"
                + "INSERT INTO shop.customer VALUES (1, 'Ada', 1234.50, '192.168.1.10', 10.125, 'abc', true, '1990-05-17',"
                + " '2024-02-29 13:14:15', 'first', '\\xcafe', '{\"plan\": \"pro\"}');"
                + "INSERT INTO shop.customer VALUES (2, 'Bob', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);"
                + "INSERT INTO shop.account_order VALUES (10, 1, 3);"
                + "INSERT INTO shop.account_order VALUES (11, 2, 1);"
                + "INSERT INTO shop.big_number VALUES (1, 9007199254740993);");

        Database sourceModel = extract(postgres);
        Database targetModel = TranslatorFactory.translator("postgres", "mysql").translate(sourceModel);
        createTables(mysql, targetModel);

        TransferResult result = TransferFactory.transfer(postgres, mysql, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        // The order table sorts first by name but references the customer table, so it must come after it.
        List<String> processed = result.getTables().stream()
                .map(TableTransferResult::getTableName)
                .collect(Collectors.toList());
        assertEquals(4, processed.size());
        assertTrue(processed.indexOf("customer") < processed.indexOf("account_order"), processed.toString());
        TableTransferResult customer = result.getTables().get(processed.indexOf("customer"));
        TableTransferResult order = result.getTables().get(processed.indexOf("account_order"));
        TableTransferResult bigNumber = result.getTables().get(processed.indexOf("big_number"));
        assertEquals(Status.COPIED, customer.getStatus(), customer.getMessage());
        assertEquals(Status.COPIED, order.getStatus(), order.getMessage());
        assertEquals(Status.COPIED, bigNumber.getStatus(), bigNumber.getMessage());
        assertEquals(2, customer.getRows());
        assertEquals(2, order.getRows());

        // Decimal places, the length of text and the money amount arrive as they are in the source:
        // the generated tables keep precision, scale and length.
        assertEquals("Ada|1234.50|192.168.1.10|10.125|abc|1|1990-05-17|2024-02-29 13:14:15|first|CAFE|pro",
                onMySql("SELECT CONCAT_WS('|', name, balance, ip, price, code, active, born, seen, note, HEX(photo),"
                        + " JSON_UNQUOTE(JSON_EXTRACT(settings, '$.plan'))) FROM shop.customer WHERE id = 1"));
        assertEquals("1", onMySql("SELECT COUNT(*) FROM shop.customer WHERE id = 2 AND balance IS NULL AND ip IS NULL"
                + " AND active IS NULL AND born IS NULL AND seen IS NULL AND note IS NULL AND photo IS NULL AND settings IS NULL"));
        assertEquals("4", onMySql("SELECT SUM(items) FROM shop.account_order"));

        // A Postgres bigint becomes a MySQL bigint, so a number beyond the 32-bit range arrives whole.
        assertEquals("9007199254740993", onMySql("SELECT amount FROM shop.big_number WHERE id = 1"));

        // A varchar with a length stays a varchar, so it can be a primary key in MySQL;
        // one without a length becomes text. Bit fields arrive bit for bit.
        TableTransferResult flagSet = result.getTables().get(processed.indexOf("flag_set"));
        assertEquals(Status.COPIED, flagSet.getStatus(), flagSet.getMessage());
        assertEquals("code=varchar(20),label=text", onMySql("SELECT GROUP_CONCAT(CONCAT(column_name, '=', column_type)"
                + " ORDER BY column_name) FROM information_schema.columns WHERE table_schema = 'shop'"
                + " AND table_name = 'flag_set' AND column_name IN ('code', 'label')"));
        assertEquals("F-1|10110001|1|hello", onMySql("SELECT CONCAT_WS('|', code, LPAD(BIN(bits), 8, '0'), BIN(one), label)"
                + " FROM shop.flag_set WHERE code = 'F-1'"));
        assertEquals("F-2|00000000|0", onMySql("SELECT CONCAT_WS('|', code, LPAD(BIN(bits), 8, '0'), BIN(one))"
                + " FROM shop.flag_set WHERE code = 'F-2'"));
        assertFalse(result.hasFailures());
    }

    @Test
    @DisplayName("MySQL to Postgres: common types, decimals, unsigned numbers, time, year and true/false flags")
    void mySqlToPostgres() throws Exception {
        Connection mysql = mysqlConnection();
        Connection postgres = postgresConnection(MYSQL.getDatabaseName());
        runOnMySql("CREATE TABLE item (id int PRIMARY KEY, name varchar(40) NOT NULL, made year, in_stock tinyint(1),"
                + " created datetime, quantity int, picture blob, kind enum('small','large'),"
                + " price decimal(12,3), ratio double, big bigint unsigned, code char(3), opens time)");
        runOnMySql("INSERT INTO item VALUES (1, 'Lamp', 2024, 1, '2024-02-29 13:14:15', 7, x'CAFE', 'large',"
                + " 10.125, 0.1, 18446744073709551615, 'abc', '13:14:15')");
        runOnMySql("INSERT INTO item VALUES (2, 'Desk', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");

        Database sourceModel = extract(mysql);
        Database targetModel = TranslatorFactory.translator("mysql", "postgres").translate(sourceModel);
        createTables(postgres, targetModel);

        TransferResult result = TransferFactory.transfer(mysql, postgres, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        TableTransferResult item = result.getTables().get(0);
        assertEquals(Status.COPIED, item.getStatus(), item.getMessage());
        assertEquals(2, item.getRows());
        String schema = "\"" + MYSQL.getDatabaseName() + "\"";
        // Decimal places, a double, the full unsigned range, the text length and a time of day
        // arrive as they are in the source.
        assertEquals("Lamp|2024|1|2024-02-29 13:14:15|7|cafe|large|10.125|0.1|18446744073709551615|abc|13:14:15",
                onPostgres("SELECT concat_ws('|', name, made, in_stock, created, quantity, encode(picture, 'hex'), kind,"
                        + " price, ratio, big, code, opens)"
                        + " FROM " + schema + ".item WHERE id = 1"));
        assertEquals("1", onPostgres("SELECT count(*) FROM " + schema + ".item WHERE id = 2 AND made IS NULL"
                + " AND in_stock IS NULL AND created IS NULL AND quantity IS NULL AND picture IS NULL AND kind IS NULL"));
    }

    @Test
    @DisplayName("MySQL to Postgres: identity column, computed column and a table that references itself")
    void identityComputedColumnAndSelfReference() throws Exception {
        // The child row comes before its parent, which no order of tables can solve.
        runOnMySql("CREATE DATABASE tree");
        runOnMySql("CREATE TABLE tree.node (id int AUTO_INCREMENT PRIMARY KEY, parent_id int, name varchar(20), name_length int)");
        runOnMySql("INSERT INTO tree.node VALUES (1, 2, 'child', 0), (2, NULL, 'root', 0)");
        runOnPostgres("CREATE SCHEMA tree;"
                + "CREATE TABLE tree.node (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
                + " parent_id int CONSTRAINT node_parent_fk REFERENCES tree.node(id), name varchar(20),"
                + " name_length int GENERATED ALWAYS AS (length(name)) STORED)");
        Connection mysql = mysqlConnection();
        mysql.setDatabaseName("tree");
        mysql.setUrl(MYSQL.getJdbcUrl().replace("/" + MYSQL.getDatabaseName(), "/tree"));
        Connection postgres = postgresConnection("tree");

        Database sourceModel = extract(mysql);
        Database targetModel = extract(postgres);
        TransferResult result = TransferFactory.transfer(mysql, postgres, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        assertEquals(1, result.getTables().size(), result.getTables().toString());
        TableTransferResult node = result.getTables().get(0);
        assertEquals(Status.COPIED, node.getStatus(), node.getMessage());
        assertEquals(2, node.getRows());
        // The identity values are the ones of the source; the computed column is computed by Postgres.
        assertEquals("1|2|child|5;2|root|4",
                onPostgres("SELECT string_agg(concat_ws('|', id, parent_id, name, name_length), ';' ORDER BY id) FROM tree.node"));
        // The identity counter has moved past the copied rows.
        runOnPostgres("INSERT INTO tree.node (parent_id, name) VALUES (2, 'next')");
        assertEquals("3", onPostgres("SELECT id FROM tree.node WHERE name = 'next'"));
        // The foreign key is in place again.
        assertEquals("1", onPostgres("SELECT count(*) FROM pg_constraint WHERE conname = 'node_parent_fk'"));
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

    private static Connection mysqlConnection() {
        Connection connection = new Connection();
        connection.setName("mysql");
        connection.setDbType("mysql");
        connection.setDatabaseName(MYSQL.getDatabaseName());
        connection.setUrl(MYSQL.getJdbcUrl());
        connection.setUserName(MYSQL.getUsername());
        connection.setPassword(MYSQL.getPassword());
        return connection;
    }

    private static Database extract(Connection connection) throws Exception {
        return SourceGeneratorFactory.sourceGenerator(connection).generate(connection);
    }

    /** Creates the tables of a model on a database, the way the apply command does. */
    private static void createTables(Connection target, Database model) throws Exception {
        Database current = extract(target);
        List<Change<?>> changes = DDLFactory.changeFinderForDatabaseType(target.getDbType()).findChanges(model, current);
        String ddl = DDLFactory.changeHandler(target.getDbType()).createDDLForChanges(changes);
        DDLFactory.executor(target, new DriverManagerDriverProvider()).execute(ddl);
    }

    private static void runOnPostgres(String statements) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement statement = jdbc.createStatement()) {
            statement.execute(statements);
        }
    }

    private static void runOnMySql(String statement) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement jdbcStatement = jdbc.createStatement()) {
            jdbcStatement.execute(statement);
        }
    }

    private static String onPostgres(String query) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            return firstValue(jdbc, query);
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
