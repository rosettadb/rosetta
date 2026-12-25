package com.adaptivescale.rosetta.ddl.targets;

import com.adaptivescale.rosetta.common.helpers.TableOrder;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.ddl.DDL;
import com.adaptivescale.rosetta.ddl.change.model.ColumnChange;
import com.adaptivescale.rosetta.ddl.change.model.ForeignKeyChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.DatabaseMetaData;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * DDL for a database that takes a foreign key only as part of CREATE TABLE (DuckDB, SQLite):
 * there is no ALTER TABLE that adds or removes one.
 *
 * So the keys of a table are written inside its CREATE TABLE, and the tables of a database
 * are created referenced tables first. A key that has to be added to, changed on or removed
 * from a table that already exists is left as it is, with a warning that names it.
 *
 * A subclass says what its database does differently through the protected methods.
 */
public abstract class InlineForeignKeyDDLGenerator implements DDL {

    private static final Logger log = LoggerFactory.getLogger(InlineForeignKeyDDLGenerator.class);
    private static final String QUOTE = "\"";

    /** The name of the database for messages, for example "DuckDB". */
    protected abstract String databaseName();

    /** Writes a column's type with its size. */
    protected abstract ColumnDataTypeName typeNames();

    /** False for a database without schemas: tables are then written by their name alone. */
    protected boolean hasSchemas() {
        return true;
    }

    /** Whether a foreign key may say what happens when the referenced row is deleted. */
    protected boolean hasDeleteRules() {
        return true;
    }

    /** Whether the type of an existing column can be changed. */
    protected boolean canAlterColumn() {
        return true;
    }

    /** Whether a primary key can be added to an existing table. */
    protected boolean canAddPrimaryKey() {
        return true;
    }

    /**
     * Whether the database accepts a table that references itself, or tables that reference
     * each other, and can then be filled row by row. Where it cannot, those keys are left out.
     */
    protected boolean acceptsCircularForeignKeys() {
        return true;
    }

    @Override
    public String createColumn(Column column) {
        StringBuilder builder = new StringBuilder();
        builder.append(quoted(column.getName())).append(" ").append(typeNames().nameForColumn(column));
        if (!column.isNullable()) {
            builder.append(" NOT NULL");
        }
        return builder.toString();
    }

    @Override
    public String createTable(Table table, boolean dropTableIfExists) {
        return createTable(table, dropTableIfExists, Set.of());
    }

    /**
     * @param inACircle lower-case names of the tables that reference each other in a circle;
     *                  keys between them are left out where the database cannot take them
     */
    private String createTable(Table table, boolean dropTableIfExists, Set<String> inACircle) {
        List<String> definitions = columnsOf(table).stream().map(this::createColumn).collect(Collectors.toList());
        primaryKey(table).ifPresent(definitions::add);
        definitions.addAll(foreignKeys(table, inACircle));

        StringBuilder builder = new StringBuilder();
        if (dropTableIfExists) {
            builder.append(dropTable(table));
        }
        builder.append("CREATE TABLE ").append(tableName(table.getSchema(), table.getName()))
                .append("(").append(String.join(", ", definitions)).append(");\n");
        return builder.toString();
    }

    @Override
    public String createTableSchema(Table table) {
        return createSchema(table.getSchema());
    }

    @Override
    public String createDatabase(Database database, boolean dropTableIfExists) {
        Collection<Table> tables = database.getTables() == null ? List.of() : database.getTables();
        StringBuilder builder = new StringBuilder();

        Set<String> schemas = tables.stream().map(Table::getSchema)
                .filter(schema -> schema != null && !schema.isEmpty())
                .collect(Collectors.toCollection(LinkedHashSet::new));
        schemas.forEach(schema -> builder.append(createSchema(schema)));
        if (hasSchemas() && !schemas.isEmpty()) {
            builder.append("\r");
        }

        // A referenced table has to exist before the table whose CREATE TABLE names it.
        TableOrder order = TableOrder.of(tables);
        Set<String> inACircle = order.getUnordered().stream().map(table -> lower(table.getName())).collect(Collectors.toSet());
        builder.append(order.getTables().stream()
                .map(table -> createTable(table, dropTableIfExists, inACircle))
                .collect(Collectors.joining("\r")));
        builder.append("\r");
        return builder.toString();
    }

    @Override
    public String createForeignKey(ForeignKey foreignKey) {
        log.warn("{} can not add a foreign key to a table that exists: {} on {}.{} is not created.",
                databaseName(), foreignKey.getName(), foreignKey.getTableName(), foreignKey.getColumnName());
        return "";
    }

    @Override
    public String alterForeignKey(ForeignKeyChange change) {
        log.warn("{} can not change a foreign key of a table that exists: {} on {} stays as it is.",
                databaseName(), change.getExpected().getName(), change.getExpected().getTableName());
        return "";
    }

    @Override
    public String dropForeignKey(ForeignKey actual) {
        log.warn("{} can not remove a foreign key from a table: {} on {} stays in place.",
                databaseName(), actual.getName(), actual.getTableName());
        return "";
    }

    @Override
    public String alterColumn(ColumnChange change) {
        Column actual = change.getActual();
        Column expected = change.getExpected();
        String table = tableName(change.getTable().getSchema(), change.getTable().getName());
        if (!canAlterColumn()) {
            log.warn("{} can not change a column of a table that exists: {}.{} stays as it is.",
                    databaseName(), change.getTable().getName(), expected.getName());
            return "";
        }

        StringBuilder builder = new StringBuilder();
        if (!sameType(expected, actual)) {
            builder.append("ALTER TABLE ").append(table).append(" ALTER COLUMN ").append(quoted(expected.getName()))
                    .append(" SET DATA TYPE ").append(typeNames().nameForColumn(expected)).append(";\n");
        }
        if (!Objects.equals(expected.isNullable(), actual.isNullable())) {
            builder.append("ALTER TABLE ").append(table).append(" ALTER COLUMN ").append(quoted(expected.getName()))
                    .append(expected.isNullable() ? " DROP NOT NULL" : " SET NOT NULL").append(";\n");
        }
        if (builder.length() == 0) {
            log.info("No action taken for changes detected in column: {}.{}.{}", change.getTable().getSchema(),
                    change.getTable().getName(), expected.getName());
        }
        return builder.toString();
    }

    /** Whether two columns have the same type, as this database understands type names. */
    protected boolean sameType(Column expected, Column actual) {
        return Objects.equals(lower(expected.getTypeName()), lower(actual.getTypeName()));
    }

    @Override
    public String dropColumn(ColumnChange change) {
        return "ALTER TABLE " + tableName(change.getTable().getSchema(), change.getTable().getName())
                + " DROP COLUMN " + quoted(change.getActual().getName()) + ";\n";
    }

    @Override
    public String addColumn(ColumnChange change) {
        return "ALTER TABLE " + tableName(change.getTable().getSchema(), change.getTable().getName())
                + " ADD COLUMN " + createColumn(change.getExpected()) + ";\n";
    }

    @Override
    public String dropTable(Table actual) {
        return "DROP TABLE IF EXISTS " + tableName(actual.getSchema(), actual.getName()) + ";\n";
    }

    @Override
    public String alterTable(Table expected, Table actual) {
        boolean hasPrimaryKey = columnsOf(actual).stream().anyMatch(Column::isPrimaryKey);
        java.util.Optional<String> wanted = primaryKey(expected);
        if (hasPrimaryKey || wanted.isEmpty()) {
            if (hasPrimaryKey) {
                log.warn("{} can not change the primary key of a table that exists: {} keeps its primary key.",
                        databaseName(), expected.getName());
            }
            return "";
        }
        if (!canAddPrimaryKey()) {
            log.warn("{} can not add a primary key to a table that exists: {} stays without one.",
                    databaseName(), expected.getName());
            return "";
        }
        return "ALTER TABLE " + tableName(expected.getSchema(), expected.getName()) + " ADD " + wanted.get() + ";\n";
    }

    private String createSchema(String schema) {
        if (!hasSchemas() || schema == null || schema.isEmpty()) {
            return "";
        }
        return "CREATE SCHEMA IF NOT EXISTS " + quoted(schema) + ";\n";
    }

    private java.util.Optional<String> primaryKey(Table table) {
        List<String> names = columnsOf(table).stream()
                .filter(Column::isPrimaryKey)
                .sorted((first, second) -> Integer.compare(first.getPrimaryKeySequenceId(), second.getPrimaryKeySequenceId()))
                .map(column -> quoted(column.getName()))
                .collect(Collectors.toList());
        return names.isEmpty() ? java.util.Optional.empty()
                : java.util.Optional.of("PRIMARY KEY (" + String.join(", ", names) + ")");
    }

    /**
     * The foreign keys of a table as they are written inside its CREATE TABLE.
     * The model holds a key over several columns once per column; here it becomes one key again.
     */
    private List<String> foreignKeys(Table table, Set<String> inACircle) {
        Map<String, List<ForeignKey>> columnsByKey = new LinkedHashMap<>();
        int unnamed = 0;
        for (ForeignKey foreignKey : TableOrder.foreignKeysOf(table)) {
            String name = foreignKey.getName();
            String key = name == null || name.isBlank() ? "\u0000" + (unnamed++) : lower(name);
            columnsByKey.computeIfAbsent(key, ignored -> new ArrayList<>()).add(foreignKey);
        }

        List<String> definitions = new ArrayList<>();
        for (List<ForeignKey> columns : columnsByKey.values()) {
            ForeignKey first = columns.get(0);
            boolean toItself = lower(first.getPrimaryTableName()).equals(lower(table.getName()));
            boolean circular = inACircle.contains(lower(table.getName())) && inACircle.contains(lower(first.getPrimaryTableName()));
            if ((toItself || circular) && !acceptsCircularForeignKeys()) {
                log.warn("{} can not fill a table that references itself, or tables that reference each other,"
                                + " while the foreign key is in place: {} on {}.{} is not created.",
                        databaseName(), first.getName(), table.getName(), first.getColumnName());
                continue;
            }
            StringBuilder definition = new StringBuilder();
            if (first.getName() != null && !first.getName().isBlank()) {
                definition.append("CONSTRAINT ").append(quoted(first.getName())).append(" ");
            }
            definition.append("FOREIGN KEY (")
                    .append(columns.stream().map(column -> quoted(column.getColumnName())).collect(Collectors.joining(", ")))
                    .append(") REFERENCES ")
                    // The referenced table is in the schema the key names; the table's own when it names none.
                    .append(tableName(first.getPrimaryTableSchema() == null ? table.getSchema() : first.getPrimaryTableSchema(),
                            first.getPrimaryTableName()))
                    .append("(")
                    .append(columns.stream().map(column -> quoted(column.getPrimaryColumnName())).collect(Collectors.joining(", ")))
                    .append(")");
            String deleteRule = hasDeleteRules() ? deleteRule(first) : null;
            if (deleteRule != null) {
                definition.append(" ").append(deleteRule);
            }
            definitions.add(definition.toString());
        }
        return definitions;
    }

    private static String deleteRule(ForeignKey foreignKey) {
        if (foreignKey.getDeleteRule() == null || foreignKey.getDeleteRule().isEmpty()) {
            return null;
        }
        int rule;
        try {
            rule = Integer.parseInt(foreignKey.getDeleteRule().trim());
        } catch (NumberFormatException notANumber) {
            return null;
        }
        switch (rule) {
            case DatabaseMetaData.importedKeyCascade:
                return "ON DELETE CASCADE";
            case DatabaseMetaData.importedKeySetNull:
                return "ON DELETE SET NULL";
            default:
                return null;
        }
    }

    /** A table name with its schema in front, where the database has schemas and the table is in one. */
    protected String tableName(String schema, String name) {
        if (!hasSchemas() || schema == null || schema.isEmpty()) {
            return quoted(name);
        }
        return quoted(schema) + "." + quoted(name);
    }

    protected static String quoted(String identifier) {
        return QUOTE + String.valueOf(identifier).replace(QUOTE, QUOTE + QUOTE) + QUOTE;
    }

    private static Collection<Column> columnsOf(Table table) {
        return table.getColumns() == null ? List.of() : table.getColumns();
    }

    private static String lower(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }
}
