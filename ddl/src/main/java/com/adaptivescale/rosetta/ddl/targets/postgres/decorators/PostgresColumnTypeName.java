package com.adaptivescale.rosetta.ddl.targets.postgres.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

public class PostgresColumnTypeName implements ColumnDataTypeName {

    // Without a size, numeric and varchar are unlimited in PostgreSQL.
    private static final SizedTypeName SIZES = new SizedTypeName()
            .decimal(1000, 1000, "", "numeric", "decimal")
            .length(10485760, "", "varchar", "character varying", "char", "character", "bpchar", "nchar")
            .length(83886080, "", "bit", "varbit", "bit varying")
            // float(n) picks real or double precision by the number of binary digits
            .length(53, "", "float");

    @Override
    public String nameForColumn(Column column) {
        return SIZES.nameForColumn(column);
    }
}
