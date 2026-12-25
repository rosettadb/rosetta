package com.adaptivescale.rosetta.ddl.targets.mysql.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class MySqlColumnTypeName implements ColumnDataTypeName {

    // 16383 is the longest VARCHAR MySQL accepts with its default character set (utf8mb4).
    private static final int MAX_VARCHAR_LENGTH = 16383;

    private static final SizedTypeName SIZES = new SizedTypeName()
            // A source without limits gets the widest DECIMAL MySQL has.
            .decimal(65, 30, "(65,30)", "decimal", "numeric", "dec", "fixed")
            .length(MAX_VARCHAR_LENGTH, "(" + MAX_VARCHAR_LENGTH + ")", MySqlColumnTypeName::lengthOf, "varchar")
            .length(255, "(255)", "char", "binary")
            .length(65535, "(255)", "varbinary")
            .length(64, "", "bit");

    private static int lengthOf(Column column) {
        return column.getColumnDisplaySize() > 0 ? column.getColumnDisplaySize() : column.getPrecision();
    }

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }
}
