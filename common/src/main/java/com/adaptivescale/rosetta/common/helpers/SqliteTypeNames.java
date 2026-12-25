package com.adaptivescale.rosetta.common.helpers;

import java.util.Locale;
import java.util.Set;

/**
 * The names SQLite has for its column types.
 *
 * A SQLite column keeps whatever type name it was declared with, and any name is allowed.
 * What SQLite does with the values follows from the name by fixed rules, the "type affinity".
 * The translation to another database knows the usual names; for any other name the affinity
 * says which of them the column behaves like.
 */
public final class SqliteTypeNames {

    /**
     * The declared names the translation matrix has rows for (source database "sqlite").
     * A name that is added here needs its rows in translation.csv.
     */
    private static final Set<String> KNOWN = Set.of(
            "integer", "int", "bigint", "smallint", "tinyint", "mediumint", "int2", "int8", "unsigned big int",
            "boolean",
            "text", "clob", "varchar", "char", "character", "nvarchar", "nchar", "varying character", "native character",
            "real", "double", "double precision", "float", "numeric", "decimal",
            "date", "datetime", "timestamp", "time",
            "blob", "json");

    private SqliteTypeNames() {
    }

    /** True for a declared type name the translation matrix knows. */
    public static boolean isKnown(String typeName) {
        return typeName != null && KNOWN.contains(typeName.trim().toLowerCase(Locale.ROOT));
    }

    /**
     * The known type a column of any declared type behaves like, by SQLite's own rules
     * (https://www.sqlite.org/datatype3.html, "Determination Of Column Affinity").
     */
    public static String affinity(String typeName) {
        String name = typeName == null ? "" : typeName.trim().toLowerCase(Locale.ROOT);
        if (name.contains("int")) {
            return "integer";
        }
        if (name.contains("char") || name.contains("clob") || name.contains("text")) {
            return "text";
        }
        if (name.isEmpty() || name.contains("blob")) {
            return "blob";
        }
        if (name.contains("real") || name.contains("floa") || name.contains("doub")) {
            return "real";
        }
        return "numeric";
    }
}
