package com.adaptivescale.rosetta.ddl.targets.db2.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class DB2ColumnTypeName implements ColumnDataTypeName {

    private static final SizedTypeName SIZES = new SizedTypeName()
            // DECIMAL without a size is DECIMAL(5,0) in DB2; a source without limits gets a wide one.
            .decimal(31, 31, "(31,15)", "decimal", "numeric", "dec")
            .length(32672, "", "varchar", "char varying", "character varying", "varbinary")
            .length(255, "", "char", "character", "binary")
            .length(53, "", "float");

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }
}
