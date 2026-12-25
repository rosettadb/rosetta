package com.adaptivescale.rosetta.ddl.targets.oracle.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class OracleColumnTypeName implements ColumnDataTypeName {

    private static final SizedTypeName SIZES = new SizedTypeName()
            // NUMBER without a size holds any number.
            .decimal(38, 38, "", "number")
            // These types need a length in Oracle.
            .length(4000, "(4000)", "varchar2")
            .length(2000, "(2000)", "nvarchar2", "char", "raw")
            .length(1000, "(1000)", "nchar");

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }
}
