package com.adaptivescale.rosetta.ddl.test;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.ddl.DDLFactory;
import com.adaptivescale.rosetta.ddl.change.DuckDbChangeFinder;
import com.adaptivescale.rosetta.ddl.change.SqliteChangeFinder;
import com.adaptivescale.rosetta.ddl.change.model.Change;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DuckDB and SQLite: databases that take a foreign key only inside CREATE TABLE.
 */
public class InlineForeignKeyDDLTest {

    @Test
    public void duckDbCreatesReferencedTablesFirstWithTheKeysInside() {
        Table order = table("shop", "account_order",
                column("id", "integer", false, 1),
                references(column("customer_id", "integer", false, 0), "fk_customer", "shop", "account_order", "customer", "id"));
        Table customer = table("shop", "customer",
                column("id", "integer", false, 1),
                sized(column("name", "varchar", false, 0), 50, 0),
                sized(column("balance", "decimal", true, 0), 12, 3),
                column("unlimited", "numeric", true, 0));

        String ddl = DDLFactory.ddlForDatabaseType("duckdb").createDatabase(database("duckdb", order, customer), false);

        assertEquals("CREATE SCHEMA IF NOT EXISTS \"shop\";\n"
                + "\r"
                + "CREATE TABLE \"shop\".\"customer\"(\"id\" integer NOT NULL, \"name\" varchar NOT NULL,"
                + " \"balance\" decimal(12,3), \"unlimited\" numeric(38,10), PRIMARY KEY (\"id\"));\n"
                + "\r"
                + "CREATE TABLE \"shop\".\"account_order\"(\"id\" integer NOT NULL, \"customer_id\" integer NOT NULL,"
                + " PRIMARY KEY (\"id\"), CONSTRAINT \"fk_customer\" FOREIGN KEY (\"customer_id\")"
                + " REFERENCES \"shop\".\"customer\"(\"id\"));\n"
                + "\r", ddl);
    }

    @Test
    public void duckDbLeavesOutAKeyToTheTableItself() {
        Table employee = table(null, "employee",
                column("id", "integer", false, 1),
                references(column("boss_id", "integer", true, 0), "fk_boss", null, "employee", "employee", "id"));

        String ddl = DDLFactory.ddlForDatabaseType("duckdb").createTable(employee, true);

        assertEquals("DROP TABLE IF EXISTS \"employee\";\n"
                + "CREATE TABLE \"employee\"(\"id\" integer NOT NULL, \"boss_id\" integer, PRIMARY KEY (\"id\"));\n", ddl);
    }

    @Test
    public void sqliteWritesNoSchemaAndKeepsDeleteRulesAndKeysOverSeveralColumns() {
        Table parent = table("shop", "parent",
                column("a", "integer", false, 1),
                column("b", "integer", false, 2));
        ForeignKey first = foreignKey("fk_parent", "shop", "child", "a", "parent", "a");
        first.setDeleteRule("0"); // DatabaseMetaData.importedKeyCascade
        ForeignKey second = foreignKey("fk_parent", "shop", "child", "b", "parent", "b");
        second.setDeleteRule("0");
        Column a = column("a", "integer", true, 0);
        a.setForeignKeys(List.of(first));
        Column b = column("b", "integer", true, 0);
        b.setForeignKeys(List.of(second));
        Table child = table("shop", "child", a, b, sized(column("label", "varchar", true, 0), 20, 0),
                sized(column("price", "decimal", true, 0), 12, 3));

        String ddl = DDLFactory.ddlForDatabaseType("sqlite").createDatabase(database("sqlite", child, parent), false);

        assertEquals("CREATE TABLE \"parent\"(\"a\" integer NOT NULL, \"b\" integer NOT NULL, PRIMARY KEY (\"a\", \"b\"));\n"
                + "\r"
                + "CREATE TABLE \"child\"(\"a\" integer, \"b\" integer, \"label\" varchar(20), \"price\" decimal(12,3),"
                + " CONSTRAINT \"fk_parent\" FOREIGN KEY (\"a\", \"b\") REFERENCES \"parent\"(\"a\", \"b\") ON DELETE CASCADE);\n"
                + "\r", ddl);
    }

    @Test
    public void aTableThatIsThereAsDuckDbReportsItIsNotAChange() {
        Table expected = table("main", "customer",
                column("id", "integer", false, 1),
                sized(column("balance", "numeric", true, 0), 12, 3),
                column("name", "text", true, 0),
                column("seen", "timestamptz", true, 0));
        // What DuckDB's driver reports for the same table.
        Column balance = sized(column("balance", "DECIMAL(12,3)", true, 0), 12, 3);
        Table actual = table("main", "customer",
                sized(column("id", "INTEGER", false, 1), 32, 0),
                balance,
                column("name", "VARCHAR", true, 0),
                column("seen", "TIMESTAMP WITH TIME ZONE", true, 0));

        List<Change<?>> changes = new DuckDbChangeFinder().findChanges(database("duckdb", expected), database("duckdb", actual));

        assertTrue(changes.isEmpty(), changes.toString());
    }

    @Test
    public void duckDbAltersAColumnWhoseTypeReallyDiffers() {
        Table expected = table("main", "customer", sized(column("balance", "decimal", true, 0), 14, 2));
        Table actual = table("main", "customer", sized(column("balance", "DECIMAL(12,3)", true, 0), 12, 3));

        List<Change<?>> changes = new DuckDbChangeFinder().findChanges(database("duckdb", expected), database("duckdb", actual));
        String ddl = DDLFactory.changeHandler("duckdb").createDDLForChanges(changes);

        assertEquals("ALTER TABLE \"main\".\"customer\" ALTER COLUMN \"balance\" SET DATA TYPE decimal(14,2);\n", ddl);
    }

    @Test
    public void newTablesAreFoundReferencedTablesFirstAndCircularKeysAreLeftOutForDuckDb() {
        Table child = table("main", "child",
                column("id", "integer", false, 1),
                references(column("parent_id", "integer", true, 0), "fk_parent", "main", "child", "parent", "id"));
        Table parent = table("main", "parent",
                column("id", "integer", false, 1),
                references(column("self_id", "integer", true, 0), "fk_self", "main", "parent", "parent", "id"));
        Table other = table("main", "other", column("id", "integer", false, 1));

        List<Change<?>> changes = new DuckDbChangeFinder().findChanges(
                database("duckdb", child, parent), database("duckdb", other));

        List<Change<?>> added = changes.stream()
                .filter(change -> change.getType() == Change.Type.TABLE && change.getStatus() == Change.Status.ADD)
                .collect(Collectors.toList());
        assertEquals(2, added.size(), changes.toString());
        assertSame(parent, added.get(0).getExpected());
        assertSame(child, added.get(1).getExpected());
        String ddl = DDLFactory.changeHandler("duckdb").createDDLForChanges(changes);
        assertTrue(ddl.contains("CREATE TABLE \"main\".\"parent\"(\"id\" integer NOT NULL, \"self_id\" integer, PRIMARY KEY (\"id\"));"), ddl);
        assertTrue(ddl.contains("REFERENCES \"main\".\"parent\"(\"id\")"), ddl);
        assertTrue(ddl.indexOf("DROP TABLE IF EXISTS \"main\".\"other\"") < ddl.indexOf("CREATE TABLE"), ddl);
    }

    @Test
    public void sqliteComparesTablesWithoutTheirSchema() {
        Table expected = table("shop", "customer",
                column("id", "integer", false, 1),
                sized(column("name", "varchar", true, 0), 50, 0));
        Table actual = table(null, "customer",
                sized(column("id", "INTEGER", false, 1), 2000000000, 0),
                sized(column("name", "VARCHAR", true, 0), 50, 0));

        List<Change<?>> changes = new SqliteChangeFinder().findChanges(database("sqlite", expected), database("sqlite", actual));

        assertTrue(changes.isEmpty(), changes.toString());
    }

    @Test
    public void sqliteDoesNotChangeAColumnThatExists() {
        Table expected = table(null, "customer", column("name", "text", true, 0));
        Table actual = table(null, "customer", column("name", "VARCHAR", true, 0));

        List<Change<?>> changes = new SqliteChangeFinder().findChanges(database("sqlite", expected), database("sqlite", actual));
        String ddl = DDLFactory.changeHandler("sqlite").createDDLForChanges(changes);

        assertEquals(1, changes.size());
        assertEquals("", ddl);
    }

    private static Database database(String type, Table... tables) {
        Database database = new Database();
        database.setDatabaseType(type);
        database.setTables(new ArrayList<>(Arrays.asList(tables)));
        return database;
    }

    private static Table table(String schema, String name, Column... columns) {
        Table table = new Table();
        table.setSchema(schema);
        table.setName(name);
        table.setColumns(new ArrayList<>(Arrays.asList(columns)));
        return table;
    }

    private static Column column(String name, String typeName, boolean nullable, int primaryKeySequence) {
        Column column = new Column();
        column.setName(name);
        column.setTypeName(typeName);
        column.setNullable(nullable);
        column.setPrimaryKey(primaryKeySequence > 0);
        column.setPrimaryKeySequenceId(primaryKeySequence);
        return column;
    }

    private static Column sized(Column column, int precision, int scale) {
        column.setPrecision(precision);
        column.setColumnDisplaySize(precision);
        column.setScale(scale);
        return column;
    }

    private static Column references(Column column, String keyName, String schema, String table, String parentTable, String parentColumn) {
        column.setForeignKeys(List.of(foreignKey(keyName, schema, table, column.getName(), parentTable, parentColumn)));
        return column;
    }

    private static ForeignKey foreignKey(String name, String schema, String table, String column, String parentTable, String parentColumn) {
        ForeignKey foreignKey = new ForeignKey();
        foreignKey.setName(name);
        foreignKey.setSchema(schema);
        foreignKey.setTableName(table);
        foreignKey.setColumnName(column);
        foreignKey.setPrimaryTableSchema(schema);
        foreignKey.setPrimaryTableName(parentTable);
        foreignKey.setPrimaryColumnName(parentColumn);
        return foreignKey;
    }
}
