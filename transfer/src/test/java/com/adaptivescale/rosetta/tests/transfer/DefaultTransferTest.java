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
import com.adaptivescale.rosetta.transfer.TransferListener;
import com.adaptivescale.rosetta.transfer.TransferOptions;
import com.adaptivescale.rosetta.transfer.TransferResult;
import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;
import com.adaptivescale.rosetta.transfer.converter.ValueConverter;
import org.junit.jupiter.api.Test;

import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the copy engine against two in-memory H2 databases.
 * Every test uses its own pair of databases, named after the test.
 */
class DefaultTransferTest {

    @RosettaConverter(sourceDb = "h2", sourceTypes = "CHARACTER VARYING")
    static class UpperCaseText extends DefaultValueConverter {
        @Override
        public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
            String value = source.getString(index);
            return value == null ? null : value.toUpperCase();
        }
    }

    @RosettaConverter(sourceDb = "h2", sourceTypes = "INTEGER", targetDb = "h2", targetTypes = "CHARACTER VARYING")
    static class NumberToLabel extends DefaultValueConverter {
        @Override
        public void transfer(ResultSet source, int sourceIndex, ColumnInfo sourceColumn,
                             PreparedStatement target, int targetIndex, ColumnInfo targetColumn) throws SQLException {
            target.setString(targetIndex, "#" + source.getInt(sourceIndex));
        }
    }

    @Test
    void copiesAllRowsWithCommonTypes() throws Exception {
        Connection source = database("common_src");
        Connection target = database("common_tgt");
        String ddl = "CREATE TABLE CUSTOMER (ID INT PRIMARY KEY, NAME VARCHAR(50), BALANCE DECIMAL(10,2), BORN DATE,"
                + " SEEN TIMESTAMP, ACTIVE BOOLEAN, PHOTO VARBINARY(10), NOTE CLOB)";
        run(source, ddl + ";"
                + "INSERT INTO CUSTOMER VALUES (1, 'Ada', 1234.50, DATE '1990-05-17', TIMESTAMP '2024-01-02 03:04:05',"
                + " TRUE, X'CAFE', 'first note');"
                + "INSERT INTO CUSTOMER VALUES (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
        run(target, ddl);

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("CUSTOMER")), model(table("CUSTOMER")));

        TableTransferResult customer = result.getTables().get(0);
        assertEquals(Status.COPIED, customer.getStatus(), customer.getMessage());
        assertEquals(2, customer.getRows());
        assertEquals(2, result.getTotalRows());
        assertEquals("Ada|1234.50|1990-05-17|2024-01-02 03:04:05|TRUE|cafe|first note", single(target,
                "SELECT NAME || '|' || BALANCE || '|' || BORN || '|' || SEEN || '|' || ACTIVE || '|' || RAWTOHEX(PHOTO)"
                        + " || '|' || NOTE FROM CUSTOMER WHERE ID = 1"));
        assertEquals("1", single(target, "SELECT COUNT(*) FROM CUSTOMER WHERE ID = 2 AND NAME IS NULL"
                + " AND BALANCE IS NULL AND BORN IS NULL AND SEEN IS NULL AND ACTIVE IS NULL AND PHOTO IS NULL AND NOTE IS NULL"));
    }

    @Test
    void matchesColumnsByNameWhateverTheirCaseAndOrder() throws Exception {
        Connection source = database("case_src");
        Connection target = database("case_tgt");
        run(source, "CREATE TABLE ITEM (\"id\" INT, \"label\" VARCHAR(20)); INSERT INTO ITEM VALUES (7, 'seven')");
        run(target, "CREATE TABLE ITEM (LABEL VARCHAR(20), EXTRA INT DEFAULT 5, ID INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("ITEM")), model(table("ITEM")));

        assertEquals(Status.COPIED, result.getTables().get(0).getStatus(), result.getTables().get(0).getMessage());
        assertEquals("7|seven|5", single(target, "SELECT ID || '|' || LABEL || '|' || EXTRA FROM ITEM"));
    }

    @Test
    void skipsTargetTableThatAlreadyHasRows() throws Exception {
        Connection source = database("skip_src");
        Connection target = database("skip_tgt");
        run(source, "CREATE TABLE ITEM (ID INT); INSERT INTO ITEM VALUES (1)");
        run(target, "CREATE TABLE ITEM (ID INT); INSERT INTO ITEM VALUES (99)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("ITEM")), model(table("ITEM")));

        assertEquals(Status.SKIPPED, result.getTables().get(0).getStatus());
        assertEquals("99", single(target, "SELECT MAX(ID) FROM ITEM"));
        assertEquals("1", single(target, "SELECT COUNT(*) FROM ITEM"));
        assertEquals(false, result.hasFailures());
    }

    @Test
    void reportsTableThatIsMissingFromTheTargetModel() throws Exception {
        Connection source = database("missing_src");
        Connection target = database("missing_tgt");
        run(source, "CREATE TABLE ITEM (ID INT); CREATE TABLE ORPHAN (ID INT); INSERT INTO ITEM VALUES (1)");
        run(target, "CREATE TABLE ITEM (ID INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("ORPHAN"), table("ITEM")), model(table("ITEM")));

        assertEquals(1, result.count(Status.FAILED));
        assertEquals(1, result.count(Status.COPIED));
        assertEquals("ORPHAN", result.getTables().get(0).getTableName());
        assertEquals(Status.FAILED, result.getTables().get(0).getStatus());
        assertTrue(result.hasFailures());
    }

    @Test
    void failsTableWhenTheTargetLacksAColumn() throws Exception {
        Connection source = database("column_src");
        Connection target = database("column_tgt");
        run(source, "CREATE TABLE ITEM (ID INT, COLOR VARCHAR(10)); INSERT INTO ITEM VALUES (1, 'red')");
        run(target, "CREATE TABLE ITEM (ID INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("ITEM")), model(table("ITEM")));

        TableTransferResult item = result.getTables().get(0);
        assertEquals(Status.FAILED, item.getStatus());
        assertTrue(item.getMessage().contains("COLOR"), item.getMessage());
        assertEquals("0", single(target, "SELECT COUNT(*) FROM ITEM"));
    }

    @Test
    void valueThatDoesNotFitFailsOnlyThatTableAndLeavesItEmpty() throws Exception {
        Connection source = database("fit_src");
        Connection target = database("fit_tgt");
        run(source, "CREATE TABLE BAD (ID INT, AMOUNT VARCHAR(10)); INSERT INTO BAD VALUES (1, '12'); INSERT INTO BAD VALUES (2, 'abc');"
                + "CREATE TABLE GOOD (ID INT); INSERT INTO GOOD VALUES (1)");
        run(target, "CREATE TABLE BAD (ID INT, AMOUNT INT); CREATE TABLE GOOD (ID INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("BAD"), table("GOOD")), model(table("BAD"), table("GOOD")));

        TableTransferResult bad = result.getTables().get(0);
        assertEquals(Status.FAILED, bad.getStatus());
        assertNotNull(bad.getMessage());
        assertTrue(bad.getMessage().contains("abc"), bad.getMessage());
        assertEquals("0", single(target, "SELECT COUNT(*) FROM BAD"));
        assertEquals(Status.COPIED, result.getTables().get(1).getStatus(), result.getTables().get(1).getMessage());
        assertEquals("1", single(target, "SELECT COUNT(*) FROM GOOD"));
    }

    @Test
    void numberTooLargeForTheTargetColumnFailsInsteadOfBeingCutDown() throws Exception {
        Connection source = database("narrow_src");
        Connection target = database("narrow_tgt");
        run(source, "CREATE TABLE ITEM (ID INT, BIG BIGINT); INSERT INTO ITEM VALUES (1, 9007199254740993)");
        run(target, "CREATE TABLE ITEM (ID INT, BIG INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("ITEM")), model(table("ITEM")));

        assertEquals(Status.FAILED, result.getTables().get(0).getStatus());
        assertEquals("0", single(target, "SELECT COUNT(*) FROM ITEM"));
    }

    @Test
    void decimalPlacesTheTargetColumnDoesNotKeepFailInsteadOfBeingRounded() throws Exception {
        Connection source = database("scale_src");
        Connection target = database("scale_tgt");
        run(source, "CREATE TABLE PRICE (ID INT, AMOUNT DECIMAL(12,3)); INSERT INTO PRICE VALUES (1, 10.500); INSERT INTO PRICE VALUES (2, 10.125)");
        run(target, "CREATE TABLE PRICE (ID INT, AMOUNT DECIMAL(12,1))");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("PRICE")), model(table("PRICE")));

        TableTransferResult price = result.getTables().get(0);
        assertEquals(Status.FAILED, price.getStatus());
        assertTrue(price.getMessage().contains("AMOUNT"), price.getMessage());
        assertTrue(price.getMessage().contains("10.125"), price.getMessage());
        assertTrue(price.getMessage().contains("decimal places"), price.getMessage());
        assertEquals("0", single(target, "SELECT COUNT(*) FROM PRICE"));
    }

    @Test
    void decimalsThatFitTheTargetColumnAreCopied() throws Exception {
        Connection source = database("scalefit_src");
        Connection target = database("scalefit_tgt");
        run(source, "CREATE TABLE PRICE (ID INT, AMOUNT DECIMAL(12,3), RATIO DOUBLE); INSERT INTO PRICE VALUES (1, 10.500, 2.0)");
        run(target, "CREATE TABLE PRICE (ID INT, AMOUNT DECIMAL(12,1), RATIO INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("PRICE")), model(table("PRICE")));

        assertEquals(Status.COPIED, result.getTables().get(0).getStatus(), result.getTables().get(0).getMessage());
        assertEquals("10.5|2", single(target, "SELECT AMOUNT || '|' || RATIO FROM PRICE"));
    }

    @Test
    void dateIntoNumberColumnIsRefusedInsteadOfStoringNonsense() throws Exception {
        Connection source = database("kind_src");
        Connection target = database("kind_tgt");
        run(source, "CREATE TABLE EVENT (ID INT, HAPPENED DATE); INSERT INTO EVENT VALUES (1, DATE '2024-02-29')");
        run(target, "CREATE TABLE EVENT (ID INT, HAPPENED INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("EVENT")), model(table("EVENT")));

        TableTransferResult event = result.getTables().get(0);
        assertEquals(Status.FAILED, event.getStatus());
        assertTrue(event.getMessage().contains("without a converter"), event.getMessage());
        assertEquals("0", single(target, "SELECT COUNT(*) FROM EVENT"));
    }

    @Test
    void textIntoTrueFalseColumnIsCopiedOnlyWhenItSaysTrueOrFalse() throws Exception {
        Connection source = database("flag_src");
        Connection target = database("flag_tgt");
        run(source, "CREATE TABLE GOOD (ID INT, FLAG VARCHAR(10)); INSERT INTO GOOD VALUES (1, 'true'), (2, '0'), (3, 'Y'), (4, NULL);"
                + "CREATE TABLE BAD (ID INT, FLAG VARCHAR(10)); INSERT INTO BAD VALUES (1, '10110001')");
        run(target, "CREATE TABLE GOOD (ID INT, FLAG BOOLEAN); CREATE TABLE BAD (ID INT, FLAG BOOLEAN)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("GOOD"), table("BAD")), model(table("GOOD"), table("BAD")));

        TableTransferResult good = result.getTables().get(0);
        assertEquals(Status.COPIED, good.getStatus(), good.getMessage());
        assertEquals("TRUE,FALSE,TRUE,null", single(target,
                "SELECT LISTAGG(COALESCE(CAST(FLAG AS VARCHAR), 'null'), ',') WITHIN GROUP (ORDER BY ID) FROM GOOD"));
        // bits written as text are not a true/false value: refused, not stored as "true"
        TableTransferResult bad = result.getTables().get(1);
        assertEquals(Status.FAILED, bad.getStatus());
        assertTrue(bad.getMessage().contains("without a converter"), bad.getMessage());
        assertEquals("0", single(target, "SELECT COUNT(*) FROM BAD"));
    }

    @Test
    void copiesParentTablesBeforeTheTablesThatReferenceThem() throws Exception {
        Connection source = database("order_src");
        Connection target = database("order_tgt");
        run(source, "CREATE TABLE CUSTOMER (ID INT PRIMARY KEY); CREATE TABLE ORDERS (ID INT, CUSTOMER_ID INT);"
                + "INSERT INTO CUSTOMER VALUES (1); INSERT INTO ORDERS VALUES (10, 1)");
        run(target, "CREATE TABLE CUSTOMER (ID INT PRIMARY KEY);"
                + "CREATE TABLE ORDERS (ID INT, CUSTOMER_ID INT, FOREIGN KEY (CUSTOMER_ID) REFERENCES CUSTOMER(ID))");
        Table ordersWithForeignKey = table("ORDERS", referencing("CUSTOMER_ID", "CUSTOMER"));

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("ORDERS"), table("CUSTOMER")), model(ordersWithForeignKey, table("CUSTOMER")));

        assertEquals("CUSTOMER", result.getTables().get(0).getTableName());
        assertEquals("ORDERS", result.getTables().get(1).getTableName());
        assertEquals(2, result.count(Status.COPIED));
        assertEquals("1", single(target, "SELECT COUNT(*) FROM ORDERS"));
    }

    @Test
    void tablesThatReferenceEachOtherKeepTheirModelOrder() throws Exception {
        Connection source = database("cycle_src");
        Connection target = database("cycle_tgt");
        String ddl = "CREATE TABLE STORE (ID INT, MANAGER_ID INT); CREATE TABLE STAFF (ID INT, STORE_ID INT)";
        run(source, ddl + "; INSERT INTO STORE VALUES (1, 5); INSERT INTO STAFF VALUES (5, 1)");
        run(target, ddl);
        Table store = table("STORE", referencing("MANAGER_ID", "STAFF"));
        Table staff = table("STAFF", referencing("STORE_ID", "STORE"));

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions(),
                model(table("STORE"), table("STAFF")), model(store, staff));

        assertEquals("STORE", result.getTables().get(0).getTableName());
        assertEquals("STAFF", result.getTables().get(1).getTableName());
        assertEquals(2, result.count(Status.COPIED));
    }

    @Test
    void writesInSeveralBatches() throws Exception {
        Connection source = database("batch_src");
        Connection target = database("batch_tgt");
        run(source, "CREATE TABLE ITEM (ID INT); INSERT INTO ITEM VALUES (1), (2), (3), (4), (5)");
        run(target, "CREATE TABLE ITEM (ID INT)");

        TransferResult result = transfer(source, target, new ConverterRegistry(List.of()),
                new TransferOptions().setBatchSize(2), model(table("ITEM")), model(table("ITEM")));

        assertEquals(5, result.getTables().get(0).getRows());
        assertEquals("15", single(target, "SELECT SUM(ID) FROM ITEM"));
    }

    @Test
    void usesTheConverterRegisteredForASourceType() throws Exception {
        Connection source = database("reader_src");
        Connection target = database("reader_tgt");
        run(source, "CREATE TABLE ITEM (ID INT, LABEL VARCHAR(20)); INSERT INTO ITEM VALUES (1, 'quiet')");
        run(target, "CREATE TABLE ITEM (ID INT, LABEL VARCHAR(20))");

        transfer(source, target, new ConverterRegistry(List.of(new UpperCaseText())), new TransferOptions(),
                model(table("ITEM")), model(table("ITEM")));

        assertEquals("1|QUIET", single(target, "SELECT ID || '|' || LABEL FROM ITEM"));
    }

    @Test
    void exactPairConverterWorksOnSourceRowAndTargetStatementDirectly() throws Exception {
        Connection source = database("pair_src");
        Connection target = database("pair_tgt");
        run(source, "CREATE TABLE ITEM (CODE INT); INSERT INTO ITEM VALUES (42)");
        run(target, "CREATE TABLE ITEM (CODE VARCHAR(20))");
        List<ValueConverter> converters = List.of(new NumberToLabel());

        transfer(source, target, new ConverterRegistry(converters), new TransferOptions(),
                model(table("ITEM")), model(table("ITEM")));

        assertEquals("#42", single(target, "SELECT CODE FROM ITEM"));
    }

    @Test
    void theListenerHearsEveryStepOfATable() throws Exception {
        Connection source = database("listener_src");
        Connection target = database("listener_tgt");
        run(source, "CREATE TABLE ITEM (ID INT);"
                + "INSERT INTO ITEM VALUES (1), (2), (3), (4), (5);"
                + "CREATE TABLE FILLED (ID INT); INSERT INTO FILLED VALUES (1);"
                + "CREATE TABLE GONE (ID INT)");
        run(target, "CREATE TABLE ITEM (ID INT); CREATE TABLE FILLED (ID INT); INSERT INTO FILLED VALUES (9)");
        List<String> heard = new ArrayList<>();
        TransferListener listener = new TransferListener() {
            @Override
            public void planned(List<String> tables) {
                heard.add("planned " + tables);
            }

            @Override
            public void tableStarted(String table) {
                heard.add("started " + table);
            }

            @Override
            public void countingRows(String table) {
                heard.add("counting " + table);
            }

            @Override
            public void rowsCounted(String table, long total) {
                heard.add("counted " + table + " " + total);
            }

            @Override
            public void rowsCopied(String table, long rows) {
                heard.add("copied " + table + " " + rows);
            }

            @Override
            public void tableFinished(TableTransferResult result) {
                heard.add("finished " + result.getTableName() + " " + result.getStatus() + " " + result.getRows());
            }
        };

        transfer(source, target, new ConverterRegistry(List.of()),
                new TransferOptions().setBatchSize(2).setCountRows(true).setListener(listener),
                model(table("ITEM"), table("FILLED"), table("GONE")), model(table("ITEM"), table("FILLED")));

        assertEquals(List.of(
                "planned [ITEM, FILLED]",
                "finished GONE FAILED 0",
                "started ITEM",
                "counting ITEM",
                "counted ITEM 5",
                "copied ITEM 2",
                "copied ITEM 4",
                "copied ITEM 5",
                "finished ITEM COPIED 5",
                "started FILLED",
                "finished FILLED SKIPPED 0"), heard);
    }

    @Test
    void rowsAreNotCountedUnlessAskedFor() throws Exception {
        Connection source = database("nocount_src");
        Connection target = database("nocount_tgt");
        run(source, "CREATE TABLE ITEM (ID INT); INSERT INTO ITEM VALUES (1)");
        run(target, "CREATE TABLE ITEM (ID INT)");
        List<String> heard = new ArrayList<>();
        TransferListener listener = new TransferListener() {
            @Override
            public void countingRows(String table) {
                heard.add("counting " + table);
            }

            @Override
            public void rowsCopied(String table, long rows) {
                heard.add("copied " + table + " " + rows);
            }
        };

        transfer(source, target, new ConverterRegistry(List.of()), new TransferOptions().setListener(listener),
                model(table("ITEM")), model(table("ITEM")));

        assertEquals(List.of("copied ITEM 1"), heard);
    }

    private static TransferResult transfer(Connection source, Connection target, ConverterRegistry converters,
                                           TransferOptions options, Database sourceModel, Database targetModel)
            throws SQLException {
        return TransferFactory.transfer(source, target, new DriverManagerDriverProvider(), converters, options)
                .transfer(sourceModel, targetModel);
    }

    private static Connection database(String name) {
        Connection connection = new Connection();
        connection.setName(name);
        connection.setDbType("h2");
        connection.setUrl("jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1");
        return connection;
    }

    /** Runs one or more statements, separated by semicolons, in a single call. */
    private static void run(Connection connection, String statements) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(connection.getUrl());
             Statement statement = jdbc.createStatement()) {
            statement.execute(statements);
        }
    }

    /** First column of the first row of a query, as text. */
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
        database.setDatabaseType("h2");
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

    private static Column referencing(String columnName, String parentTable) {
        ForeignKey foreignKey = new ForeignKey();
        foreignKey.setPrimaryTableName(parentTable);
        Column column = new Column();
        column.setName(columnName);
        column.setForeignKeys(List.of(foreignKey));
        return column;
    }
}
