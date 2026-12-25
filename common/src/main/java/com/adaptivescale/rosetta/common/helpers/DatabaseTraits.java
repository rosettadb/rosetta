package com.adaptivescale.rosetta.common.helpers;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;

import java.util.Locale;
import java.util.Set;

/**
 * What a kind of database does differently from the rest, where that matters to code that is
 * not written for one database.
 */
public final class DatabaseTraits {

    /** Databases whose tables are not in a schema: a file is one set of tables. */
    private static final Set<String> WITHOUT_SCHEMAS = Set.of("sqlite");

    private DatabaseTraits() {
    }

    /** False for a database that has no schemas, where a table is addressed by its name alone. */
    public static boolean hasSchemas(String databaseType) {
        return databaseType == null || !WITHOUT_SCHEMAS.contains(databaseType.toLowerCase(Locale.ROOT));
    }

    /**
     * Takes the schema off every table and foreign key of a model, for a database without
     * schemas. The model then says what such a database itself reports for its tables.
     */
    public static void removeSchemas(Database model) {
        moveToSchema(model, null);
    }

    /**
     * Puts every table and foreign key of a model into one schema. Used for a model that comes
     * from a database without schemas and goes to one that has them: the tables then belong to
     * the schema the target connection names, like the tables that are already there.
     *
     * @param schema the schema, or null for none
     */
    public static void moveToSchema(Database model, String schema) {
        if (model.getTables() == null) {
            return;
        }
        for (Table table : model.getTables()) {
            table.setSchema(schema);
            if (table.getColumns() == null) {
                continue;
            }
            for (Column column : table.getColumns()) {
                if (column.getForeignKeys() == null) {
                    continue;
                }
                for (ForeignKey foreignKey : column.getForeignKeys()) {
                    foreignKey.setSchema(schema);
                    foreignKey.setPrimaryTableSchema(schema);
                }
            }
        }
    }
}
