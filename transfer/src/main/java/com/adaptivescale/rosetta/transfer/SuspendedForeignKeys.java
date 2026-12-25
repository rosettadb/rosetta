package com.adaptivescale.rosetta.transfer;

import com.adaptivescale.rosetta.common.helpers.TableOrder;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.ddl.DDL;
import com.adaptivescale.rosetta.ddl.DDLFactory;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Foreign keys that no order of tables or rows can satisfy while data is copied:
 * a table that references itself, and tables that reference each other in a circle.
 *
 * These keys are dropped on the target before the tables are filled and created again
 * afterwards. The statements come from the DDL module, so every database gets its own syntax
 * without anything database specific here.
 *
 * A key is left alone (and the database decides whether the rows are accepted) when the
 * database has no DDL generator, or when the key spans several columns: the model holds such a
 * key once per column and it cannot be written back as one key from that.
 */
@Slf4j
final class SuspendedForeignKeys {

    private final DDL ddl;
    private final List<ForeignKey> planned = new ArrayList<>();
    private final List<ForeignKey> dropped = new ArrayList<>();

    private SuspendedForeignKeys(DDL ddl) {
        this.ddl = ddl;
    }

    static SuspendedForeignKeys plan(String databaseType, TableOrder order) {
        List<ForeignKey> candidates = new ArrayList<>();
        Set<String> circle = new HashSet<>();
        for (Table table : order.getUnordered()) {
            circle.add(lower(table.getName()));
        }
        List<String> leftAlone = new ArrayList<>();
        for (Table table : order.getTables()) {
            Map<String, Integer> columnsPerKey = new HashMap<>();
            for (ForeignKey foreignKey : TableOrder.foreignKeysOf(table)) {
                columnsPerKey.merge(lower(foreignKey.getName()), 1, Integer::sum);
            }
            for (ForeignKey foreignKey : TableOrder.foreignKeysOf(table)) {
                String parent = lower(foreignKey.getPrimaryTableName());
                boolean toItself = parent.equals(lower(table.getName()));
                boolean insideCircle = circle.contains(lower(table.getName())) && circle.contains(parent);
                if (!toItself && !insideCircle) {
                    continue;
                }
                if (foreignKey.getName() == null || foreignKey.getName().isBlank()
                        || columnsPerKey.get(lower(foreignKey.getName())) > 1) {
                    leftAlone.add(table.getName() + "." + foreignKey.getColumnName());
                    continue;
                }
                candidates.add(foreignKey);
            }
        }

        DDL ddl = null;
        if (!candidates.isEmpty()) {
            try {
                ddl = DDLFactory.ddlForDatabaseType(databaseType);
            } catch (RuntimeException noGenerator) {
                log.debug("No DDL generator for {}: {}", databaseType, noGenerator.getMessage());
            }
        }
        SuspendedForeignKeys result = new SuspendedForeignKeys(ddl);
        if (ddl != null) {
            result.planned.addAll(candidates);
        } else {
            candidates.forEach(foreignKey -> leftAlone.add(foreignKey.getTableName() + "." + foreignKey.getColumnName()));
        }
        if (!leftAlone.isEmpty()) {
            log.warn("These columns reference their own table, or tables that reference each other, and their"
                    + " foreign keys stay in place while the tables are filled; the target database decides"
                    + " whether it accepts the rows in the order they arrive: {}", String.join(", ", leftAlone));
        }
        return result;
    }

    /** Drops the planned keys. A key that cannot be dropped is left as it is. */
    void drop(Connection target, boolean transactional) {
        for (ForeignKey foreignKey : planned) {
            String sql = ddl.dropForeignKey(foreignKey);
            if (sql == null || sql.isBlank()) {
                // The database has no statement that takes a foreign key away (DuckDB, SQLite);
                // its DDL generator has said so. The key, if the table has it, stays in place.
                continue;
            }
            try {
                run(target, sql, transactional);
                dropped.add(foreignKey);
                log.info("Foreign key {} on {} is taken away while the tables are filled.",
                        foreignKey.getName(), foreignKey.getTableName());
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(target, transactional);
                log.warn("Foreign key {} on {} could not be taken away and stays in place: {}",
                        foreignKey.getName(), foreignKey.getTableName(), e.getMessage());
            }
        }
    }

    /**
     * Creates the dropped keys again.
     *
     * @return one failed result for every key that could not be created again
     */
    List<TableTransferResult> restore(Connection target, boolean transactional) {
        List<TableTransferResult> failures = new ArrayList<>();
        for (ForeignKey foreignKey : dropped) {
            String sql = ddl.createForeignKey(foreignKey);
            try {
                run(target, sql, transactional);
                log.info("Foreign key {} on {} is in place again.", foreignKey.getName(), foreignKey.getTableName());
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(target, transactional);
                failures.add(TableTransferResult.failed(
                        "foreign key " + foreignKey.getName() + " on " + foreignKey.getTableName(),
                        "it was taken away to fill the table and could not be created again: " + e.getMessage()
                                + ". Create it by hand with: " + oneLine(sql)));
            }
        }
        dropped.clear();
        return failures;
    }

    private static void run(Connection target, String sql, boolean transactional) throws SQLException {
        try (Statement statement = target.createStatement()) {
            statement.execute(oneLine(sql));
        }
        if (transactional) {
            target.commit();
        }
    }

    private static void rollbackQuietly(Connection target, boolean transactional) {
        if (!transactional) {
            return;
        }
        try {
            target.rollback();
        } catch (SQLException | RuntimeException e) {
            log.debug("Rollback failed: {}", e.getMessage());
        }
    }

    /** The statement without line breaks and without the closing semicolon, which some drivers refuse. */
    private static String oneLine(String sql) {
        String text = sql.replace('\r', ' ').replace('\n', ' ').trim();
        while (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1).trim();
        }
        return text;
    }

    private static String lower(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }
}
