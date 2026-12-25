package com.adaptivescale.rosetta.ddl.change;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.helpers.DatabaseTraits;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;
import com.adaptivescale.rosetta.ddl.change.model.Change;

import java.util.List;
import java.util.Locale;

/**
 * Finds the changes between a model and a SQLite file.
 *
 * SQLite has no schemas, so a model that names one (it was translated from a database that
 * has them) is compared by table names alone. A column keeps the type name it was declared
 * with, which is compared without regard to case.
 */
@RosettaModule(
        name = "sqlite",
        type = RosettaModuleTypes.CHANGE_FINDER
)
public class SqliteChangeFinder extends InlineForeignKeyChangeFinder {

    @Override
    public List<Change<?>> findChanges(Database expected, Database actual) {
        DatabaseTraits.removeSchemas(expected);
        DatabaseTraits.removeSchemas(actual);
        return super.findChanges(expected, actual);
    }

    @Override
    protected boolean sameType(Column expectedColumn, Column actualColumn) {
        return lower(expectedColumn.getTypeName()).equals(lower(actualColumn.getTypeName()));
    }

    private static String lower(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }
}
