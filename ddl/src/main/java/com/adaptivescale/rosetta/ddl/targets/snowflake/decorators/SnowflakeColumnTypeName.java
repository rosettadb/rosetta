package com.adaptivescale.rosetta.ddl.targets.snowflake.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class SnowflakeColumnTypeName implements ColumnDataTypeName {

    private static final SizedTypeName SIZES = new SizedTypeName()
            // NUMBER without a size is NUMBER(38,0) in Snowflake; a source without limits keeps decimals.
            .decimal(38, 37, "(38,18)", "number", "numeric", "decimal")
            // Without a length these are as long as Snowflake allows (CHAR is one character).
            .length(16777216, "", "varchar", "nvarchar", "char", "character", "nchar", "binary", "varbinary");

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }
}
