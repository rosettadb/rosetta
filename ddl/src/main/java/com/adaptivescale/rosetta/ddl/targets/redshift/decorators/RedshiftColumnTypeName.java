package com.adaptivescale.rosetta.ddl.targets.redshift.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class RedshiftColumnTypeName implements ColumnDataTypeName {

    private static final SizedTypeName SIZES = new SizedTypeName()
            // Without a size Redshift makes NUMERIC (18,0) and VARCHAR 256 characters long.
            .decimal(38, 37, "(38,18)", "numeric", "decimal")
            .length(65535, "(65535)", "varchar", "character varying", "nvarchar")
            .length(4096, "", "char", "character", "bpchar", "nchar")
            .length(1024000, "", "varbyte", "varbinary");

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }

}
