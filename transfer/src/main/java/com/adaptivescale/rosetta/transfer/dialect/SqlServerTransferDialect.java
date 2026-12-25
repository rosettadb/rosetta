package com.adaptivescale.rosetta.transfer.dialect;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * SQL Server as a target: values for an IDENTITY column are refused unless IDENTITY_INSERT is
 * switched on for that table. It is a setting of the session and only one table can have it
 * at a time, so it is switched off again after every table. SQL Server moves the identity
 * counter past the written values by itself.
 */
@RosettaModule(name = "sqlserver", type = RosettaModuleTypes.TRANSFER_DIALECT)
public class SqlServerTransferDialect implements TransferDialect {

    @Override
    public void beforeRows(Connection target, TargetTable table) throws SQLException {
        if (!table.getIdentityColumns().isEmpty()) {
            run(target, "SET IDENTITY_INSERT " + table.getQualifiedName() + " ON");
        }
    }

    @Override
    public void cleanUp(Connection target, TargetTable table) throws SQLException {
        if (!table.getIdentityColumns().isEmpty()) {
            run(target, "SET IDENTITY_INSERT " + table.getQualifiedName() + " OFF");
        }
    }

    private static void run(Connection target, String sql) throws SQLException {
        try (Statement statement = target.createStatement()) {
            statement.execute(sql);
        }
    }
}
