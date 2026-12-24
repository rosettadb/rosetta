package com.adaptivescale.rosetta.transfer.converter;

/**
 * What a live database reports about one column: which database it belongs to,
 * its name and its type. Converters are chosen from this information only.
 */
public final class ColumnInfo {

    private final String database;
    private final String name;
    private final String typeName;
    private final int jdbcType;
    private final int precision;
    private final int scale;

    public ColumnInfo(String database, String name, String typeName, int jdbcType, int precision, int scale) {
        this.database = database;
        this.name = name;
        this.typeName = typeName;
        this.jdbcType = jdbcType;
        this.precision = precision;
        this.scale = scale;
    }

    /** Database type as written in the connection config, for example "postgres" or "mysql". */
    public String getDatabase() {
        return database;
    }

    public String getName() {
        return name;
    }

    /** Type name exactly as the database reports it, for example "money" or "INT UNSIGNED". */
    public String getTypeName() {
        return typeName;
    }

    /** Type code from {@link java.sql.Types} as the JDBC driver reports it. */
    public int getJdbcType() {
        return jdbcType;
    }

    public int getPrecision() {
        return precision;
    }

    public int getScale() {
        return scale;
    }

    @Override
    public String toString() {
        return database + " " + typeName;
    }
}
