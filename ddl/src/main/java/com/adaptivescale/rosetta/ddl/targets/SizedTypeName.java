package com.adaptivescale.rosetta.ddl.targets;

import com.adaptivescale.rosetta.common.models.Column;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.ToIntFunction;

/**
 * Writes a column type together with its size: precision and scale for decimal types,
 * length for character, binary and bit types.
 *
 * Each target database declares its own rules: which type names take a size, the largest
 * size the database accepts, and what to write when the model has no usable size (a size of
 * zero, or one beyond the database's limit, which is how drivers report "unlimited"):
 * either the type with a default size, or another type altogether.
 * A type name without a rule is written as it is.
 */
public class SizedTypeName implements ColumnDataTypeName {

    private final Map<String, Rule> rules = new HashMap<>();

    /**
     * Decimal types, written as NAME(precision) or NAME(precision,scale).
     *
     * @param maxPrecision largest precision the database accepts
     * @param maxScale     largest scale the database accepts
     * @param withoutSize  what follows the name when the model has no usable precision,
     *                     for example "" or "(38,18)"
     */
    public SizedTypeName decimal(int maxPrecision, int maxScale, String withoutSize, String... typeNames) {
        for (String typeName : typeNames) {
            rules.put(key(typeName), new Rule(true, maxPrecision, maxScale, withoutSize, null, Column::getPrecision));
        }
        return this;
    }

    /**
     * Types with a length, written as NAME(length). The length is the model's precision.
     *
     * @param maxLength   largest length the database accepts
     * @param withoutSize what follows the name when the model has no usable length,
     *                    for example "", "(max)" or "(255)"
     */
    public SizedTypeName length(int maxLength, String withoutSize, String... typeNames) {
        return length(maxLength, withoutSize, Column::getPrecision, typeNames);
    }

    /** Same as {@link #length(int, String, String...)}, reading the length from another field of the model. */
    public SizedTypeName length(int maxLength, String withoutSize, ToIntFunction<Column> lengthOf, String... typeNames) {
        for (String typeName : typeNames) {
            rules.put(key(typeName), new Rule(false, maxLength, 0, withoutSize, null, lengthOf));
        }
        return this;
    }

    /**
     * Types with a length, written as NAME(length); a column without a usable length is
     * written as another type instead, for example an unlimited VARCHAR as TEXT.
     *
     * @param maxLength       largest length the database accepts
     * @param typeWithoutSize the type to write when the model has no usable length
     */
    public SizedTypeName lengthOrType(int maxLength, String typeWithoutSize, ToIntFunction<Column> lengthOf, String... typeNames) {
        for (String typeName : typeNames) {
            rules.put(key(typeName), new Rule(false, maxLength, 0, "", typeWithoutSize, lengthOf));
        }
        return this;
    }

    @Override
    public String nameForColumn(Column column) {
        String typeName = column.getTypeName();
        Rule rule = typeName == null ? null : rules.get(key(typeName));
        if (rule == null) {
            return typeName;
        }
        if (rule.typeWithoutSize != null && !hasUsableSize(column, rule)) {
            return inCaseOf(typeName, rule.typeWithoutSize);
        }
        return typeName + sizeOf(column, rule);
    }

    /** The size part for a column, for example "(12,3)", or an empty text when the type takes none. */
    public String sizeFor(Column column) {
        String typeName = column.getTypeName();
        Rule rule = typeName == null ? null : rules.get(key(typeName));
        return rule == null ? "" : sizeOf(column, rule);
    }

    /** True when the type name has a size rule. */
    public boolean isSized(Column column) {
        return column.getTypeName() != null && rules.containsKey(key(column.getTypeName()));
    }

    private static boolean hasUsableSize(Column column, Rule rule) {
        int size = rule.sizeOf.applyAsInt(column);
        return size > 0 && size <= rule.maxSize;
    }

    /** Writes a type name in upper case when the name it replaces is in upper case. */
    public static String inCaseOf(String original, String replacement) {
        boolean upperCase = original.equals(original.toUpperCase(Locale.ROOT))
                && !original.equals(original.toLowerCase(Locale.ROOT));
        return upperCase ? replacement.toUpperCase(Locale.ROOT) : replacement;
    }

    private static String sizeOf(Column column, Rule rule) {
        int size = rule.sizeOf.applyAsInt(column);
        if (!hasUsableSize(column, rule)) {
            return rule.withoutSize;
        }
        if (!rule.decimal) {
            return "(" + size + ")";
        }
        int scale = Math.max(0, Math.min(column.getScale(), Math.min(rule.maxScale, size)));
        return scale == 0 ? "(" + size + ")" : "(" + size + "," + scale + ")";
    }

    private static String key(String typeName) {
        return typeName.trim().toLowerCase(Locale.ROOT);
    }

    private static final class Rule {
        private final boolean decimal;
        private final int maxSize;
        private final int maxScale;
        private final String withoutSize;
        private final String typeWithoutSize;
        private final ToIntFunction<Column> sizeOf;

        private Rule(boolean decimal, int maxSize, int maxScale, String withoutSize, String typeWithoutSize,
                     ToIntFunction<Column> sizeOf) {
            this.decimal = decimal;
            this.maxSize = maxSize;
            this.maxScale = maxScale;
            this.withoutSize = withoutSize;
            this.typeWithoutSize = typeWithoutSize;
            this.sizeOf = sizeOf;
        }
    }
}
