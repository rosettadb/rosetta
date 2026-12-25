package com.adaptivescale.rosetta.transfer.converter;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.temporal.Temporal;
import java.util.Collections;
import java.util.Set;
import java.util.WeakHashMap;

/**
 * The converter used for every column that has no specific one. It relies on plain JDBC:
 * the source driver decides which Java value a column produces, and the target driver converts
 * that value to the type code it reports for the target column.
 *
 * <p>It does not let a value change silently. Numbers are handed over unchanged so that the
 * target database judges whether they fit, a number with more decimal places than the column
 * keeps is refused, and so is a combination without meaning such as a date into a number column.
 */
public class DefaultValueConverter implements ValueConverter {

    /** Columns whose driver turned out not to hand over a plain date-time; remembered so it is tried only once. */
    private final Set<ColumnInfo> withoutLocalDateTime = Collections.synchronizedSet(
            Collections.newSetFromMap(new WeakHashMap<>()));

    @Override
    public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
        if (sourceColumn.getJdbcType() == Types.TIMESTAMP && !withoutLocalDateTime.contains(sourceColumn)) {
            // A timestamp without time zone is a date and a time of day, nothing more. Reading it as
            // such keeps it exact; the older java.sql.Timestamp ties it to the time zone of this
            // machine and of each driver, and it can come out shifted on the other side.
            try {
                return source.getObject(index, LocalDateTime.class);
            } catch (SQLException | RuntimeException | LinkageError unsupported) {
                // Not every driver offers this, and time zone aware columns refuse it. Use the general path.
                withoutLocalDateTime.add(sourceColumn);
            }
        }
        Object value = source.getObject(index);
        if (value == null || isPlainValue(value)) {
            return value;
        }
        if (value instanceof Blob) {
            Blob blob = (Blob) value;
            return blob.getBytes(1, Math.toIntExact(blob.length()));
        }
        if (value instanceof Clob) {
            Clob clob = (Clob) value;
            return clob.getSubString(1, Math.toIntExact(clob.length()));
        }
        if (value instanceof SQLXML) {
            return ((SQLXML) value).getString();
        }
        // Driver-specific classes, arrays and structs only mean something to the driver that
        // produced them. Their text form is the one representation every target can accept.
        return source.getString(index);
    }

    @Override
    public void write(PreparedStatement target, int index, Object value, ColumnInfo targetColumn) throws SQLException {
        if (value == null) {
            writeNull(target, index, targetColumn);
            return;
        }
        Kind valueKind = kindOf(value);
        Kind columnKind = kindOf(targetColumn.getJdbcType());

        if (valueKind == Kind.NUMBER && (columnKind == Kind.NUMBER || columnKind == Kind.BOOLEAN)) {
            // A number going into a numeric column is sent as it is, so that the database decides
            // whether it fits. Asking the driver to convert it to the column's type first can
            // silently cut it down (a large value squeezed into a smaller integer type).
            requireNoLostDecimals((Number) value, targetColumn);
            target.setObject(index, value instanceof BigInteger ? new BigDecimal((BigInteger) value) : value);
            return;
        }
        if (valueKind == Kind.TEXT && columnKind == Kind.BOOLEAN) {
            // Drivers disagree on what text means in a true/false column, and some store "true"
            // for any text they are given: the bits '10110001' would arrive as a single 1.
            // Text that says true or false is passed on as such; anything else is refused.
            Boolean flag = asTrueOrFalse((String) value);
            if (flag == null) {
                throw new SQLException("text that is not a true/false value cannot be stored in a "
                        + columnKind.label + " column without a converter that says how");
            }
            value = flag;
        }
        if (!isMeaningful(valueKind, columnKind)) {
            // Drivers will happily "convert" a date into an integer and store nonsense.
            throw new SQLException("a " + valueKind.label + " value cannot be stored in a " + columnKind.label
                    + " column without a converter that says how");
        }
        try {
            target.setObject(index, value, targetColumn.getJdbcType());
        } catch (SQLException | RuntimeException typedFailure) {
            // Some drivers report type codes they do not accept back. Let the driver decide
            // from the Java value alone before giving up.
            try {
                target.setObject(index, value);
            } catch (SQLException | RuntimeException untypedFailure) {
                if (value instanceof LocalDateTime) {
                    // Drivers that predate java.time still understand the older timestamp class.
                    target.setTimestamp(index, Timestamp.valueOf((LocalDateTime) value));
                    return;
                }
                typedFailure.addSuppressed(untypedFailure);
                throw asSqlException(typedFailure);
            }
        }
    }

    /**
     * A database rounds a number that has more decimal places than the column keeps, without
     * saying so. That is a value that does not fit, so it is refused here instead.
     */
    private static void requireNoLostDecimals(Number value, ColumnInfo targetColumn) throws SQLException {
        int keptDecimals;
        switch (targetColumn.getJdbcType()) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
                keptDecimals = 0;
                break;
            case Types.NUMERIC:
            case Types.DECIMAL:
                // Precision 0 is how drivers report a decimal column without a fixed size.
                if (targetColumn.getPrecision() <= 0 || targetColumn.getScale() < 0) {
                    return;
                }
                keptDecimals = targetColumn.getScale();
                break;
            default:
                return;
        }
        BigDecimal exact = exactDecimal(value);
        if (exact != null && exact.stripTrailingZeros().scale() > keptDecimals) {
            throw new SQLException("the value has more decimal places than the target column keeps ("
                    + keptDecimals + ")");
        }
    }

    /** The value as a decimal when it can have decimal places at all, otherwise null. */
    private static BigDecimal exactDecimal(Number value) {
        if (value instanceof BigDecimal) {
            return (BigDecimal) value;
        }
        if (value instanceof Double || value instanceof Float) {
            double number = value.doubleValue();
            if (Double.isNaN(number) || Double.isInfinite(number)) {
                return null;
            }
            return new BigDecimal(value.toString());
        }
        return null;
    }

    /** The true/false value a text stands for, or null when it stands for neither. */
    private static Boolean asTrueOrFalse(String text) {
        switch (text.trim().toLowerCase(java.util.Locale.ROOT)) {
            case "1":
            case "true":
            case "t":
            case "yes":
            case "y":
            case "on":
                return Boolean.TRUE;
            case "0":
            case "false":
            case "f":
            case "no":
            case "n":
            case "off":
                return Boolean.FALSE;
            default:
                return null;
        }
    }

    private static boolean isMeaningful(Kind valueKind, Kind columnKind) {
        return valueKind == columnKind
                || valueKind == Kind.TEXT || columnKind == Kind.TEXT
                || valueKind == Kind.OTHER || columnKind == Kind.OTHER
                || (valueKind == Kind.BOOLEAN && columnKind == Kind.NUMBER);
    }

    private static Kind kindOf(Object value) {
        if (value instanceof Number) {
            return Kind.NUMBER;
        }
        if (value instanceof String) {
            return Kind.TEXT;
        }
        if (value instanceof Boolean) {
            return Kind.BOOLEAN;
        }
        if (value instanceof byte[]) {
            return Kind.BINARY;
        }
        if (value instanceof java.util.Date || value instanceof Temporal) {
            return Kind.DATE_TIME;
        }
        return Kind.OTHER;
    }

    private static Kind kindOf(int jdbcType) {
        switch (jdbcType) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.REAL:
            case Types.FLOAT:
            case Types.DOUBLE:
            case Types.NUMERIC:
            case Types.DECIMAL:
                return Kind.NUMBER;
            case Types.BIT:
            case Types.BOOLEAN:
                return Kind.BOOLEAN;
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.LONGNVARCHAR:
            case Types.CLOB:
            case Types.NCLOB:
                return Kind.TEXT;
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return Kind.BINARY;
            case Types.DATE:
            case Types.TIME:
            case Types.TIMESTAMP:
            case Types.TIME_WITH_TIMEZONE:
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return Kind.DATE_TIME;
            default:
                return Kind.OTHER;
        }
    }

    /** Broad kinds of values and columns, used to refuse combinations that have no meaning. */
    private enum Kind {
        NUMBER("number"),
        TEXT("text"),
        BOOLEAN("true/false"),
        BINARY("binary"),
        DATE_TIME("date/time"),
        OTHER("database-specific");

        private final String label;

        Kind(String label) {
            this.label = label;
        }
    }

    private void writeNull(PreparedStatement target, int index, ColumnInfo targetColumn) throws SQLException {
        try {
            target.setNull(index, targetColumn.getJdbcType());
        } catch (SQLException | RuntimeException typedFailure) {
            target.setObject(index, null);
        }
    }

    private static boolean isPlainValue(Object value) {
        return value instanceof String
                || value instanceof Number
                || value instanceof Boolean
                || value instanceof byte[]
                || value instanceof java.util.Date
                || value instanceof Temporal;
    }

    private static SQLException asSqlException(Exception exception) {
        if (exception instanceof SQLException) {
            return (SQLException) exception;
        }
        return new SQLException(exception.getMessage(), exception);
    }
}
