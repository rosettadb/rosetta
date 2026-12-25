package integration;

import com.adaptivescale.rosetta.common.DriverManagerDriverProvider;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.transfer.TableTransferResult;
import com.adaptivescale.rosetta.transfer.TableTransferResult.Status;
import com.adaptivescale.rosetta.transfer.TransferFactory;
import com.adaptivescale.rosetta.transfer.TransferResult;
import com.adataptivescale.rosetta.source.core.SourceGeneratorFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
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
 * DuckDB runs inside the test process, so these tests need no container.
 * Each test works on its own database files in a temporary folder.
 */
public class DuckDbIntegrationTest {

    private static final String CREATE_CUSTOMER = "CREATE TABLE customer (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL,"
            + " balance DECIMAL(12,3), created TIMESTAMP, active BOOLEAN)";

    @TempDir
    Path directory;

    @Test
    @DisplayName("Extract tables, columns and primary key from DuckDB")
    void extract() throws Exception {
        Connection duckdb = duckDbConnection("shop");
        run(duckdb, CREATE_CUSTOMER);
        run(duckdb, "CREATE VIEW active_customer AS SELECT * FROM customer WHERE active");

        Database model = SourceGeneratorFactory.sourceGenerator(duckdb).generate(duckdb);

        assertEquals("duckdb", model.getDatabaseType());
        assertEquals(List.of("customer"), model.getTables().stream().map(Table::getName).collect(Collectors.toList()));
        Table customer = model.getTables().iterator().next();
        assertEquals("main", customer.getSchema());
        assertEquals("BASE TABLE", customer.getType());
        assertEquals(List.of("id", "name", "balance", "created", "active"),
                customer.getColumns().stream().map(Column::getName).collect(Collectors.toList()));

        Column id = column(customer, "id");
        Column name = column(customer, "name");
        Column balance = column(customer, "balance");
        assertEquals("INTEGER", id.getTypeName());
        assertTrue(id.isPrimaryKey());
        assertFalse(name.isPrimaryKey());
        assertEquals("VARCHAR", name.getTypeName());
        assertTrue(balance.getTypeName().startsWith("DECIMAL"), balance.getTypeName());
    }

    @Test
    @DisplayName("Transfer between two DuckDB databases, a database the translation matrix does not know")
    void transferBetweenDuckDbFiles() throws Exception {
        Connection source = duckDbConnection("source");
        Connection target = duckDbConnection("target");
        run(source, CREATE_CUSTOMER);
        run(source, "INSERT INTO customer VALUES (1, 'Ada', 1234.125, TIMESTAMP '2024-02-29 13:14:15', TRUE),"
                + " (2, 'Bob', NULL, NULL, NULL)");
        run(target, CREATE_CUSTOMER);

        Database sourceModel = SourceGeneratorFactory.sourceGenerator(source).generate(source);
        Database targetModel = SourceGeneratorFactory.sourceGenerator(target).generate(target);
        TransferResult result = TransferFactory.transfer(source, target, new DriverManagerDriverProvider())
                .transfer(sourceModel, targetModel);

        TableTransferResult customer = result.getTables().get(0);
        assertEquals(Status.COPIED, customer.getStatus(), customer.getMessage());
        assertEquals(2, customer.getRows());
        assertEquals("Ada|1234.125|2024-02-29 13:14:15|true", single(target,
                "SELECT concat_ws('|', name, balance, created, active) FROM customer WHERE id = 1"));
        assertEquals("1", single(target, "SELECT count(*) FROM customer WHERE id = 2 AND balance IS NULL"
                + " AND created IS NULL AND active IS NULL"));
    }

    private Connection duckDbConnection(String name) {
        Connection connection = new Connection();
        connection.setName(name);
        connection.setDbType("duckdb");
        // DuckDB names the catalog after the database file.
        connection.setDatabaseName(name);
        connection.setSchemaName("main");
        connection.setUrl("jdbc:duckdb:" + directory.resolve(name + ".duckdb"));
        return connection;
    }

    private static Column column(Table table, String name) {
        return table.getColumns().stream().filter(column -> column.getName().equals(name)).findFirst().orElseThrow();
    }

    private static void run(Connection connection, String statement) throws SQLException {
        try (java.sql.Connection jdbc = DriverManager.getConnection(connection.getUrl());
             Statement jdbcStatement = jdbc.createStatement()) {
            jdbcStatement.execute(statement);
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
}
