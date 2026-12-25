package com.adaptivescale.rosetta.transfer.dialect;

import java.util.Collections;
import java.util.List;

/**
 * The table rows are written to, as a {@link TransferDialect} sees it.
 */
public final class TargetTable {

    private final String schema;
    private final String name;
    private final String quote;
    private final List<String> identityColumns;

    public TargetTable(String schema, String name, String quote, List<String> identityColumns) {
        this.schema = schema;
        this.name = name;
        this.quote = quote == null ? "" : quote;
        this.identityColumns = Collections.unmodifiableList(identityColumns);
    }

    /** Schema of the table, or null when it has none. */
    public String getSchema() {
        return schema;
    }

    public String getName() {
        return name;
    }

    /**
     * The columns that are written and that the database numbers by itself
     * (identity, auto-increment, serial), by their name in the target table.
     */
    public List<String> getIdentityColumns() {
        return identityColumns;
    }

    /** Schema and table name, quoted the way the target database quotes names. */
    public String getQualifiedName() {
        if (schema == null || schema.isBlank()) {
            return quoted(name);
        }
        return quoted(schema) + "." + quoted(name);
    }

    /** A name quoted the way the target database quotes names. */
    public String quoted(String identifier) {
        if (quote.isEmpty()) {
            return identifier;
        }
        return quote + identifier.replace(quote, quote + quote) + quote;
    }
}
