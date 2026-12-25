package com.adaptivescale.rosetta.ddl.change;

import com.adaptivescale.rosetta.common.helpers.TableOrder;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.ddl.change.model.Change;

import com.adaptivescale.rosetta.common.models.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Finds the changes for a database whose foreign keys are part of CREATE TABLE (DuckDB, SQLite).
 *
 * New tables come out referenced tables first, because a table can only be created after the
 * tables its keys name. The foreign keys of a table that already exists are not compared:
 * such a database can not add, change or remove them.
 *
 * Columns are compared by what the database can tell apart. Its driver reports sizes and
 * positions that say nothing about the column (a text column of length 2000000000), so those
 * are left out of the comparison; a subclass says when two type names mean the same type.
 */
public abstract class InlineForeignKeyChangeFinder extends DefaultChangeFinder {

    private static final Logger log = LoggerFactory.getLogger(InlineForeignKeyChangeFinder.class);

    /** Whether two type names are the same type for this database. */
    protected abstract boolean sameType(Column expectedColumn, Column actualColumn);

    /**
     * Whether the database accepts a table that references itself, or tables that reference
     * each other, and can then be filled row by row. Where it cannot, those keys are taken
     * out of the model before the tables are created.
     */
    protected boolean acceptsCircularForeignKeys() {
        return true;
    }

    @Override
    public List<Change<?>> findChanges(Database expected, Database actual) {
        if (expected.getTables() != null) {
            TableOrder order = TableOrder.of(expected.getTables());
            if (!acceptsCircularForeignKeys()) {
                removeCircularForeignKeys(order);
            }
            expected.setTables(order.getTables());
        }
        return super.findChanges(expected, actual);
    }

    /** Takes the keys out that point at the table itself or at another table of the same circle. */
    private static void removeCircularForeignKeys(TableOrder order) {
        Set<String> inACircle = order.getUnordered().stream()
                .map(table -> lower(table.getName())).collect(Collectors.toSet());
        for (Table table : order.getTables()) {
            if (table.getColumns() == null) {
                continue;
            }
            for (Column column : table.getColumns()) {
                if (column.getForeignKeys() == null) {
                    continue;
                }
                List<ForeignKey> kept = new ArrayList<>();
                for (ForeignKey foreignKey : column.getForeignKeys()) {
                    String parent = lower(foreignKey.getPrimaryTableName());
                    boolean toItself = parent.equals(lower(table.getName()));
                    boolean circular = inACircle.contains(lower(table.getName())) && inACircle.contains(parent);
                    if (toItself || circular) {
                        log.warn("Foreign key {} on {}.{} is not created: the table references itself, or tables"
                                        + " reference each other, and this database can not fill such tables while"
                                        + " the key is in place.",
                                foreignKey.getName(), table.getName(), column.getName());
                    } else {
                        kept.add(foreignKey);
                    }
                }
                column.setForeignKeys(kept.isEmpty() ? null : kept);
            }
        }
    }

    private static String lower(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }

    @Override
    protected boolean sameColumn(Column expectedColumn, Column actualColumn) {
        return Objects.equals(expectedColumn.isNullable(), actualColumn.isNullable())
                && Objects.equals(expectedColumn.isPrimaryKey(), actualColumn.isPrimaryKey())
                && sameType(expectedColumn, actualColumn);
    }

    @Override
    protected List<Change<?>> findChangesForForeignKeys(Column column, List<ForeignKey> expectedForeignKeyList,
                                                        List<ForeignKey> actualForeignKeyList) {
        return new ArrayList<>();
    }
}
