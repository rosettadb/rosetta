package com.adaptivescale.rosetta.ddl.targets.sqlite;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.InlineForeignKeyDDLGenerator;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

/**
 * DDL for SQLite.
 *
 * A SQLite file is one set of tables without schemas. A foreign key is part of CREATE TABLE,
 * and of an existing table only columns can be added or dropped: neither the type of a column
 * nor the primary key can be changed afterwards.
 */
@RosettaModule(
        name = "sqlite",
        type = RosettaModuleTypes.DDL_GENERATOR
)
public class SqliteDDLGenerator extends InlineForeignKeyDDLGenerator {

    // SQLite does not enforce sizes; they are written so that the table says what it was made for.
    private static final SizedTypeName SIZES = new SizedTypeName()
            .decimal(1000, 1000, "", "decimal", "numeric")
            .length(1000000000, "", "varchar", "char", "nvarchar", "nchar", "character", "character varying");

    @Override
    protected String databaseName() {
        return "SQLite";
    }

    @Override
    protected ColumnDataTypeName typeNames() {
        return SIZES;
    }

    @Override
    protected boolean hasSchemas() {
        return false;
    }

    @Override
    protected boolean canAlterColumn() {
        return false;
    }

    @Override
    protected boolean canAddPrimaryKey() {
        return false;
    }
}
