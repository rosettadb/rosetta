package com.adaptivescale.rosetta.transfer.converter;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Moves one column value from a source row to a target insert statement.
 *
 * <p>{@link DefaultValueConverter} handles every column with plain JDBC. A specific converter is
 * only needed where that is not enough. It extends the default, overrides what it needs and
 * declares with {@link RosettaConverter} which columns it applies to.
 */
public interface ValueConverter {

    /** Reads the value of one column of the current source row. */
    Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException;

    /** Binds a value to one parameter of the target insert statement. */
    void write(PreparedStatement target, int index, Object value, ColumnInfo targetColumn) throws SQLException;

    /**
     * Moves the value in one step. Called when the same converter is responsible for both sides
     * of a column, so a converter written for an exact source/target pair can override this and
     * work on the source row and the target statement directly, with nothing in between.
     */
    default void transfer(ResultSet source, int sourceIndex, ColumnInfo sourceColumn,
                          PreparedStatement target, int targetIndex, ColumnInfo targetColumn) throws SQLException {
        write(target, targetIndex, read(source, sourceIndex, sourceColumn), targetColumn);
    }
}
