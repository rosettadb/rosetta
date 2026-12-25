package com.adaptivescale.rosetta.transfer.dialect;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * What a database needs done differently when data is copied out of it or into it.
 *
 * The default does nothing special and is right for most databases. A database that needs
 * something else gets its own class, registered with
 * {@code @RosettaModule(name = "<database type>", type = RosettaModuleTypes.TRANSFER_DIALECT)}.
 * Only what real runs showed to be necessary is here.
 */
public interface TransferDialect {

    /**
     * As a source: makes the statement hand rows over as they are read,
     * so a large table is never held in memory as a whole.
     */
    default void streamRows(Statement select, int batchSize) throws SQLException {
        select.setFetchSize(batchSize);
    }

    /** As a target: the INSERT statement for a table. */
    default String insertStatement(TargetTable table, String columnList, String parameterList) {
        return "INSERT INTO " + table.getQualifiedName() + " (" + columnList + ") VALUES (" + parameterList + ")";
    }

    /** As a target: runs before the rows of a table are written. */
    default void beforeRows(Connection target, TargetTable table) throws SQLException {
    }

    /** As a target: runs after all rows of a table were accepted, before they are committed. */
    default void afterRows(Connection target, TargetTable table) throws SQLException {
    }

    /**
     * As a target: runs last for every table, also when the table failed,
     * to put back whatever {@link #beforeRows} changed.
     */
    default void cleanUp(Connection target, TargetTable table) throws SQLException {
    }
}
