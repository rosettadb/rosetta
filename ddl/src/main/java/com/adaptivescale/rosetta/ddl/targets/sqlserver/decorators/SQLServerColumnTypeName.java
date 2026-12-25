package com.adaptivescale.rosetta.ddl.targets.sqlserver.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class SQLServerColumnTypeName implements ColumnDataTypeName {

    // Without a length SQL Server makes these types one character (or byte) long,
    // so a length is always written.
    private static final SizedTypeName SIZES = new SizedTypeName()
            .decimal(38, 38, "(38,18)", "decimal", "numeric")
            .length(8000, "(max)", "varchar", "varbinary")
            .length(4000, "(max)", "nvarchar")
            .length(8000, "(8000)", "char", "binary")
            .length(4000, "(4000)", "nchar");

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }
}
