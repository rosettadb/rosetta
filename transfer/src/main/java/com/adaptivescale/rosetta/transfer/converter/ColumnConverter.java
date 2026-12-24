package com.adaptivescale.rosetta.transfer.converter;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * The converters chosen for one source column and its target column.
 * Built once per column before any row is read.
 */
public final class ColumnConverter {

    private final ColumnInfo sourceColumn;
    private final ColumnInfo targetColumn;
    private final ValueConverter reader;
    private final ValueConverter writer;

    ColumnConverter(ColumnInfo sourceColumn, ColumnInfo targetColumn, ValueConverter reader, ValueConverter writer) {
        this.sourceColumn = sourceColumn;
        this.targetColumn = targetColumn;
        this.reader = reader;
        this.writer = writer;
    }

    /** Moves the value of this column from the current source row into the target statement. */
    public void apply(ResultSet source, int sourceIndex, PreparedStatement target, int targetIndex) throws SQLException {
        if (reader == writer) {
            reader.transfer(source, sourceIndex, sourceColumn, target, targetIndex, targetColumn);
        } else {
            writer.write(target, targetIndex, reader.read(source, sourceIndex, sourceColumn), targetColumn);
        }
    }

    public ColumnInfo getSourceColumn() {
        return sourceColumn;
    }

    public ColumnInfo getTargetColumn() {
        return targetColumn;
    }

    public ValueConverter getReader() {
        return reader;
    }

    public ValueConverter getWriter() {
        return writer;
    }
}
