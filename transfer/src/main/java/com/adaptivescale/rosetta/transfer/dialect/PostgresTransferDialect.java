package com.adaptivescale.rosetta.transfer.dialect;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * PostgreSQL as a target, for columns it numbers by itself (serial and identity columns):
 * - a "GENERATED ALWAYS" identity column only takes a value when the INSERT says
 *   OVERRIDING SYSTEM VALUE;
 * - the sequence behind the column does not notice the copied values, so it is moved past
 *   the largest one. Otherwise the next row the application adds would get a number that
 *   is already taken.
 */
@RosettaModule(name = "postgres", type = RosettaModuleTypes.TRANSFER_DIALECT)
public class PostgresTransferDialect implements TransferDialect {

    @Override
    public String insertStatement(TargetTable table, String columnList, String parameterList) {
        String overriding = table.getIdentityColumns().isEmpty() ? "" : " OVERRIDING SYSTEM VALUE";
        return "INSERT INTO " + table.getQualifiedName() + " (" + columnList + ")" + overriding
                + " VALUES (" + parameterList + ")";
    }

    @Override
    public void afterRows(Connection target, TargetTable table) throws SQLException {
        for (String column : table.getIdentityColumns()) {
            // Does nothing when the column has no sequence or the table has no rows.
            String sql = "SELECT setval(pg_get_serial_sequence(" + literal(table.getQualifiedName()) + ", "
                    + literal(column) + "), (SELECT MAX(" + table.quoted(column) + ") FROM "
                    + table.getQualifiedName() + "))";
            try (Statement statement = target.createStatement()) {
                statement.execute(sql);
            }
        }
    }

    private static String literal(String text) {
        return "'" + text.replace("'", "''") + "'";
    }
}
