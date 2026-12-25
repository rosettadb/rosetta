package com.adataptivescale.rosetta.source.core.extractors.column;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.helpers.SqliteTypeNames;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;

/**
 * Reads the columns of SQLite tables.
 *
 * The SQLite driver reports a few things in its own way: whether a column takes NULL only as
 * the text "YES" or "NO", a size of 2000000000 for a column without one, and for
 * DECIMAL(12,3) a size of 15, the digits before and after the point added up.
 */
@RosettaModule(
        name = "sqlite",
        type = RosettaModuleTypes.COLUMN_EXTRACTOR
)
public class SqliteColumnsExtractor extends ColumnsExtractor {

    /** What the driver reports as the size of a column that was declared without one. */
    private static final int NO_SIZE = 2000000000;

    public SqliteColumnsExtractor(Connection connection) {
        super(connection);
    }

    @Override
    protected void extract(ResultSet resultSet, Column column) throws SQLException {
        column.setName(resultSet.getString("COLUMN_NAME"));
        String typeName = String.valueOf(resultSet.getString("TYPE_NAME"));
        column.setTypeName(typeName);
        if (!SqliteTypeNames.isKnown(typeName)) {
            // Any name is a valid type in SQLite; this is the usual type the column behaves like.
            column.setFallbackType(SqliteTypeNames.affinity(typeName));
        }
        column.setNullable(!"NO".equalsIgnoreCase(resultSet.getString("IS_NULLABLE")));
        column.setAutoincrement("YES".equalsIgnoreCase(resultSet.getString("IS_AUTOINCREMENT")));

        int size = resultSet.getInt("COLUMN_SIZE");
        int decimals = resultSet.getInt("DECIMAL_DIGITS");
        boolean sized = size > 0 && size < NO_SIZE;
        String name = typeName.trim().toLowerCase(Locale.ROOT);
        if (sized && (name.equals("decimal") || name.equals("numeric"))) {
            column.setPrecision(Math.max(size - decimals, 0));
            column.setScale(decimals);
        } else {
            column.setPrecision(sized ? size : 0);
            column.setScale(0);
        }
        column.setColumnDisplaySize(column.getPrecision());
    }
}
