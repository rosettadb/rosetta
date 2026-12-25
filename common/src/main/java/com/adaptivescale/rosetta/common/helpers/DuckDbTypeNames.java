package com.adaptivescale.rosetta.common.helpers;

import com.adaptivescale.rosetta.common.models.Column;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * The names DuckDB has for its column types.
 *
 * DuckDB reports a type together with what it was declared with: "DECIMAL(12,3)",
 * "STRUCT(a INTEGER, b VARCHAR)", "ENUM('a', 'b')", "INTEGER[]". It also accepts several names
 * for one type (INT4 and INTEGER, TEXT and VARCHAR). Code that has to know which type a
 * column is works with the base name: one lower-case name per type, without what follows it.
 */
public final class DuckDbTypeNames {

    /** The most digits a DuckDB DECIMAL keeps. */
    public static final int MAX_DECIMAL_DIGITS = 38;

    private static final Map<String, String> ALIASES = new HashMap<>();

    static {
        alias("boolean", "bool", "logical");
        alias("tinyint", "int1");
        alias("smallint", "int2", "short");
        alias("integer", "int4", "int", "signed");
        alias("bigint", "int8", "long");
        alias("hugeint", "int128");
        alias("float", "float4", "real");
        alias("double", "float8", "double precision");
        alias("decimal", "numeric");
        alias("varchar", "char", "bpchar", "text", "string", "character varying", "character", "nvarchar", "nchar");
        alias("blob", "bytea", "binary", "varbinary");
        alias("timestamp", "datetime", "timestamp without time zone");
        alias("timestamp with time zone", "timestamptz");
        alias("time", "time without time zone");
        alias("time with time zone", "timetz");
        alias("bit", "bitstring");
        alias("bignum", "varint");
    }

    private DuckDbTypeNames() {
    }

    /**
     * The base name of a type as DuckDB or a model writes it: lower case, one name per type,
     * without size or members. "DECIMAL(12,3)" and "numeric" are both "decimal"; a list
     * ("INTEGER[]") is "list" and an array of fixed length ("INTEGER[3]") is "array".
     */
    public static String baseName(String typeName) {
        if (typeName == null) {
            return "";
        }
        String name = typeName.trim().toLowerCase(Locale.ROOT);
        if (name.endsWith("[]")) {
            return "list";
        }
        if (name.endsWith("]")) {
            return "array";
        }
        int parenthesis = name.indexOf('(');
        if (parenthesis > 0) {
            name = name.substring(0, parenthesis).trim();
        }
        return ALIASES.getOrDefault(name, name);
    }

    /**
     * Whether a column of a model and a column as DuckDB reports it have the same type: the
     * same base name, and for a decimal the same precision and scale. A decimal without a
     * usable size in the model takes whatever size the table has.
     */
    public static boolean sameType(Column expected, Column actual) {
        String expectedType = baseName(expected.getTypeName());
        if (!expectedType.equals(baseName(actual.getTypeName()))) {
            return false;
        }
        if (!"decimal".equals(expectedType) || expected.getPrecision() <= 0 || expected.getPrecision() > MAX_DECIMAL_DIGITS) {
            return true;
        }
        return expected.getPrecision() == actual.getPrecision()
                && Math.max(0, expected.getScale()) == Math.max(0, actual.getScale());
    }

    private static void alias(String baseName, String... otherNames) {
        for (String otherName : otherNames) {
            ALIASES.put(otherName, baseName);
        }
    }
}
