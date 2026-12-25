package com.adaptivescale.rosetta.tests.transfer;

import com.adaptivescale.rosetta.common.DriverManagerDriverProvider;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.transfer.TableTransferResult;
import com.adaptivescale.rosetta.transfer.TableTransferResult.Status;
import com.adaptivescale.rosetta.transfer.TransferFactory;
import com.adaptivescale.rosetta.transfer.TransferOptions;
import com.adaptivescale.rosetta.transfer.TransferResult;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import com.adaptivescale.rosetta.transfer.dialect.DefaultTransferDialect;
import com.adaptivescale.rosetta.transfer.dialect.MySqlTransferDialect;
import com.adaptivescale.rosetta.transfer.dialect.OracleTransferDialect;
import com.adaptivescale.rosetta.transfer.dialect.PostgresTransferDialect;
import com.adaptivescale.rosetta.transfer.dialect.SqlServerTransferDialect;
import com.adaptivescale.rosetta.transfer.dialect.TargetTable;
import com.adaptivescale.rosetta.transfer.dialect.TransferDialects;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Columns the target fills by itself, and foreign keys that no order of rows can satisfy.
 * The databases are in-memory H2. Where a target is given the type "postgres" it is still H2:
 * that makes the transfer use the Postgres DDL for dropping and creating foreign keys,
 * which H2 understands.
 */
class TransferKeysAndColumnsTest {

    @Test
    void columnComputedByTheTargetIsLeftOutOfTheCopy() throws Exception {
        Connection source = database("gen_src", "h2");
        Connection target = database("gen_tgt", "h2");
        run(source, "CREATE TABLE ITEM (ID INT, PRICE INT, DOUBLED INT); INSERT INTO ITEM VALUES (1, 10, 999)");
        run(target, "CREATE TABLE ITEM (ID INT, PRICE INT, DOUBLED INT GENERATED ALWAYS AS (PRICE * 2))");

        TransferResult result = transfer(source, target, model(table("ITEM")), model(table("ITEM")));

        assertEquals(Status.COPIED, result.getTables().get(0).getStatus(), result.getTables().get(0).getMessage());
        assertEquals("1|10|20", single(target, "SELECT CONCAT_WS('|', ID, PRICE, DOUBLED) FROM ITEM"));
    }

    @Test
    void tableThatReferencesItselfIsFilledWhateverTheOrderOfItsRows() throws Exception {
        Connection source = database("self_src", "h2");
        Connection target = database("self_tgt", "postgres");
        run(source, "CREATE TABLE NODE (ID INT PRIMARY KEY, PARENT_ID INT, NAME VARCHAR(20));"
                + "INSERT INTO NODE VALUES (1, 2, 'child'); INSERT INTO NODE VALUES (2, NULL, 'root')");
        run(target, "CREATE TABLE NODE (ID INT PRIMARY KEY, PARENT_ID INT, NAME VARCHAR(20),"
                + " CONSTRAINT NODE_PARENT_FK FOREIGN KEY (PARENT_ID) REFERENCES NODE(ID))");
        Table node = table("NODE", referencing("NODE_PARENT_FK", "NODE", "PARENT_ID", "NODE", "ID"));

        TransferResult result = transfer(source, target, model(table("NODE")), model(node));

        assertEquals(1, result.getTables().size());
        assertEquals(Status.COPIED, result.getTables().get(0).getStatus(), result.getTables().get(0).getMessage());
        assertEquals("2", single(target, "SELECT COUNT(*) FROM NODE"));
        // The foreign key is in place again: a row with an unknown parent is refused.
        assertThrows(SQLException.class, () -> run(target, "INSERT INTO NODE VALUES (3, 99, 'orphan')"));
    }

    @Test
    void tablesThatReferenceEachOtherAreFilledAndKeepTheirForeignKeys() throws Exception {
        Connection source = database("circle_src", "h2");
        Connection target = database("circle_tgt", "postgres");
        String tables = "CREATE TABLE STORE (ID INT PRIMARY KEY, MANAGER_ID INT); CREATE TABLE STAFF (ID INT PRIMARY KEY, STORE_ID INT)";
        run(source, tables + "; INSERT INTO STORE VALUES (1, 5); INSERT INTO STAFF VALUES (5, 1)");
        run(target, tables + "; ALTER TABLE STORE ADD CONSTRAINT STORE_MANAGER_FK FOREIGN KEY (MANAGER_ID) REFERENCES STAFF(ID);"
                + " ALTER TABLE STAFF ADD CONSTRAINT STAFF_STORE_FK FOREIGN KEY (STORE_ID) REFERENCES STORE(ID)");
        Table store = table("STORE", referencing("STORE_MANAGER_FK", "STORE", "MANAGER_ID", "STAFF", "ID"));
        Table staff = table("STAFF", referencing("STAFF_STORE_FK", "STAFF", "STORE_ID", "STORE", "ID"));

        TransferResult result = transfer(source, target, model(table("STORE"), table("STAFF")), model(store, staff));

        assertEquals(2, result.getTables().size());
        assertEquals(2, result.count(Status.COPIED));
        assertEquals("1", single(target, "SELECT COUNT(*) FROM STORE"));
        assertEquals("1", single(target, "SELECT COUNT(*) FROM STAFF"));
        assertThrows(SQLException.class, () -> run(target, "INSERT INTO STORE VALUES (2, 77)"));
        assertThrows(SQLException.class, () -> run(target, "INSERT INTO STAFF VALUES (6, 88)"));
    }

    @Test
    void foreignKeyThatCannotBeCreatedAgainIsReported() throws Exception {
        Connection source = database("broken_src", "h2");
        Connection target = database("broken_tgt", "postgres");
        // The source has no foreign key and holds a row whose parent does not exist.
        run(source, "CREATE TABLE NODE (ID INT PRIMARY KEY, PARENT_ID INT); INSERT INTO NODE VALUES (1, 99)");
        run(target, "CREATE TABLE NODE (ID INT PRIMARY KEY, PARENT_ID INT,"
                + " CONSTRAINT NODE_PARENT_FK FOREIGN KEY (PARENT_ID) REFERENCES NODE(ID))");
        Table node = table("NODE", referencing("NODE_PARENT_FK", "NODE", "PARENT_ID", "NODE", "ID"));

        TransferResult result = transfer(source, target, model(table("NODE")), model(node));

        assertTrue(result.hasFailures());
        TableTransferResult key = result.getTables().get(1);
        assertEquals(Status.FAILED, key.getStatus());
        assertEquals("foreign key NODE_PARENT_FK on NODE", key.getTableName());
        assertTrue(key.getMessage().contains("Create it by hand with: ALTER TABLE"), key.getMessage());
    }

    @Test
    void eachDatabaseGetsItsOwnDialectAndTheOthersTheDefault() {
        assertInstanceOf(MySqlTransferDialect.class, TransferDialects.forDatabase("mysql"));
        assertInstanceOf(PostgresTransferDialect.class, TransferDialects.forDatabase("postgres"));
        assertInstanceOf(SqlServerTransferDialect.class, TransferDialects.forDatabase("sqlserver"));
        assertInstanceOf(OracleTransferDialect.class, TransferDialects.forDatabase("oracle"));
        assertInstanceOf(DefaultTransferDialect.class, TransferDialects.forDatabase("duckdb"));
        assertInstanceOf(DefaultTransferDialect.class, TransferDialects.forDatabase(null));
    }

    @Test
    void insertStatements() {
        TargetTable plain = new TargetTable("shop", "item", "\"", List.of());
        TargetTable numbered = new TargetTable("shop", "item", "\"", List.of("id"));

        assertEquals("INSERT INTO \"shop\".\"item\" (\"id\") VALUES (?)",
                new DefaultTransferDialect().insertStatement(numbered, "\"id\"", "?"));
        assertEquals("INSERT INTO \"shop\".\"item\" (\"id\") VALUES (?)",
                new PostgresTransferDialect().insertStatement(plain, "\"id\"", "?"));
        assertEquals("INSERT INTO \"shop\".\"item\" (\"id\") OVERRIDING SYSTEM VALUE VALUES (?)",
                new PostgresTransferDialect().insertStatement(numbered, "\"id\"", "?"));
    }

    @Test
    void mysqlSourceIsReadRowByRow() throws Exception {
        List<Integer> fetchSizes = new ArrayList<>();
        Statement statement = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("setFetchSize")) {
                        fetchSizes.add((Integer) arguments[0]);
                    }
                    return null;
                });

        new MySqlTransferDialect().streamRows(statement, 1000);
        new DefaultTransferDialect().streamRows(statement, 1000);

        // Integer.MIN_VALUE is the MySQL driver's switch for streaming; other drivers get the batch size.
        assertEquals(List.of(Integer.MIN_VALUE, 1000), fetchSizes);
    }

    private static TransferResult transfer(Connection source, Connection target, Database sourceModel, Database targetModel)
            throws SQLException {
        return TransferFactory.transfer(source, target, new DriverManagerDriverProvider(),
                new ConverterRegistry(List.of()), new TransferOptions()).transfer(sourceModel, targetModel);
    }

    private static Connection database(String name, String type) {
        Connection connection = new Connection();
        connection.setName(name);
        connection.setDbType(type);
        connection.setUrl("jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1");
        return connection;
    }

    private static void run(Connection connection, String statements) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(connection.getUrl());
             Statement statement = jdbc.createStatement()) {
            statement.execute(statements);
        }
    }

    private static String single(Connection connection, String query) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(connection.getUrl());
             Statement statement = jdbc.createStatement();
             ResultSet rows = statement.executeQuery(query)) {
            assertTrue(rows.next(), "no row returned by: " + query);
            return rows.getString(1);
        }
    }

    private static Database model(Table... tables) {
        Database database = new Database();
        database.setTables(Arrays.asList(tables));
        return database;
    }

    private static Table table(String name, Column... columns) {
        Table table = new Table();
        table.setName(name);
        table.setSchema("PUBLIC");
        table.setColumns(Arrays.asList(columns));
        return table;
    }

    private static Column referencing(String keyName, String table, String column, String parentTable, String parentColumn) {
        ForeignKey foreignKey = new ForeignKey();
        foreignKey.setName(keyName);
        foreignKey.setSchema("PUBLIC");
        foreignKey.setTableName(table);
        foreignKey.setColumnName(column);
        foreignKey.setPrimaryTableSchema("PUBLIC");
        foreignKey.setPrimaryTableName(parentTable);
        foreignKey.setPrimaryColumnName(parentColumn);
        Column result = new Column();
        result.setName(column);
        result.setForeignKeys(List.of(foreignKey));
        return result;
    }
}
