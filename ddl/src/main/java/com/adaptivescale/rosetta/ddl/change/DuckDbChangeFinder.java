package com.adaptivescale.rosetta.ddl.change;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.helpers.DuckDbTypeNames;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

/**
 * Finds the changes between a model and a DuckDB database.
 *
 * DuckDB reports a type as it was declared ("DECIMAL(12,3)", "VARCHAR") and has several names
 * for one type, so type names are compared by their base name; for a decimal the precision
 * and scale count as well.
 */
@RosettaModule(
        name = "duckdb",
        type = RosettaModuleTypes.CHANGE_FINDER
)
public class DuckDbChangeFinder extends InlineForeignKeyChangeFinder {

    @Override
    protected boolean acceptsCircularForeignKeys() {
        return false;
    }

    @Override
    protected boolean sameType(Column expectedColumn, Column actualColumn) {
        return DuckDbTypeNames.sameType(expectedColumn, actualColumn);
    }
}
