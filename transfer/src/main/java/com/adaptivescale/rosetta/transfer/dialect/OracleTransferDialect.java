package com.adaptivescale.rosetta.transfer.dialect;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Oracle as a target, for identity columns:
 * - a "GENERATED ALWAYS" identity column takes no values at all, so it is switched to
 *   "BY DEFAULT" while the table is filled and switched back afterwards;
 * - the identity counter does not notice the copied values, so it is restarted after the
 *   largest one (START WITH LIMIT VALUE).
 *
 * The identity columns are read from Oracle's own catalog. Changing a column is a DDL
 * statement, which Oracle commits on the spot.
 */
@RosettaModule(name = "oracle", type = RosettaModuleTypes.TRANSFER_DIALECT)
public class OracleTransferDialect implements TransferDialect {

    private static final String ALWAYS = "ALWAYS";

    // Identity columns of the table being filled: column name -> how Oracle generates it.
    private final Map<String, String> identityColumns = new LinkedHashMap<>();
    private boolean restored;

    @Override
    public void beforeRows(Connection target, TargetTable table) throws SQLException {
        identityColumns.clear();
        restored = false;
        String sql = "SELECT COLUMN_NAME, GENERATION_TYPE FROM ALL_TAB_IDENTITY_COLS WHERE TABLE_NAME = ?"
                + " AND OWNER = COALESCE(?, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'))";
        try (PreparedStatement statement = target.prepareStatement(sql)) {
            statement.setString(1, table.getName());
            statement.setString(2, table.getSchema() == null || table.getSchema().isBlank() ? null : table.getSchema());
            try (ResultSet columns = statement.executeQuery()) {
                while (columns.next()) {
                    identityColumns.put(columns.getString(1), columns.getString(2));
                }
            }
        }
        for (Map.Entry<String, String> column : identityColumns.entrySet()) {
            if (ALWAYS.equalsIgnoreCase(column.getValue())) {
                modify(target, table, column.getKey(), "BY DEFAULT", "");
            }
        }
    }

    @Override
    public void afterRows(Connection target, TargetTable table) throws SQLException {
        for (Map.Entry<String, String> column : identityColumns.entrySet()) {
            modify(target, table, column.getKey(), generation(column.getValue()), " (START WITH LIMIT VALUE)");
        }
        restored = true;
    }

    @Override
    public void cleanUp(Connection target, TargetTable table) throws SQLException {
        if (restored) {
            return;
        }
        // The table failed: give the columns that were switched their original setting back.
        for (Map.Entry<String, String> column : identityColumns.entrySet()) {
            if (ALWAYS.equalsIgnoreCase(column.getValue())) {
                modify(target, table, column.getKey(), ALWAYS, "");
            }
        }
    }

    private static String generation(String generationType) {
        return ALWAYS.equalsIgnoreCase(generationType) ? ALWAYS : "BY DEFAULT";
    }

    private static void modify(Connection target, TargetTable table, String column, String generation, String options)
            throws SQLException {
        String sql = "ALTER TABLE " + table.getQualifiedName() + " MODIFY (" + table.quoted(column)
                + " GENERATED " + generation + " AS IDENTITY" + options + ")";
        try (Statement statement = target.createStatement()) {
            statement.execute(sql);
        }
    }
}
