package com.adaptivescale.rosetta.ddl.targets.duckdb;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.helpers.DuckDbTypeNames;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.InlineForeignKeyDDLGenerator;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

/**
 * DDL for DuckDB.
 *
 * DuckDB takes a foreign key only inside CREATE TABLE, without ON DELETE rules, and checks it
 * against the rows that were there before the statement: a table that references itself can
 * not be filled while its key is in place, so such keys are left out.
 */
@RosettaModule(
        name = "duckdb",
        type = RosettaModuleTypes.DDL_GENERATOR
)
public class DuckDbDDLGenerator extends InlineForeignKeyDDLGenerator {

    // DuckDB keeps at most 38 digits. A VARCHAR has no limit; a length is accepted and ignored,
    // so it is left out. A decimal without a size would silently become DECIMAL(18,3).
    private static final SizedTypeName SIZES = new SizedTypeName()
            .decimal(DuckDbTypeNames.MAX_DECIMAL_DIGITS, DuckDbTypeNames.MAX_DECIMAL_DIGITS, "(38,10)", "decimal", "numeric");

    @Override
    protected String databaseName() {
        return "DuckDB";
    }

    @Override
    protected ColumnDataTypeName typeNames() {
        return SIZES;
    }

    @Override
    protected boolean hasDeleteRules() {
        return false;
    }

    @Override
    protected boolean acceptsCircularForeignKeys() {
        return false;
    }

    @Override
    protected boolean sameType(Column expected, Column actual) {
        return DuckDbTypeNames.sameType(expected, actual);
    }
}
