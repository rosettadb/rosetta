package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.Locale;

/**
 * Reads every value that comes out of SQLite.
 *
 * A SQLite column holds whatever was put into it; the declared type only says what was meant.
 * Dates and times are usually text ("2024-02-29 13:14:15"), sometimes a number of milliseconds
 * written by a Java program. A decimal can be a number or, when it has more digits than a
 * floating point number holds, text. A true/false column holds 1 and 0. Each is read as the
 * kind of value the column was declared for, so that the target gets a date, a decimal or a
 * true/false value and not text or a rounded number.
 * A value that is not what the column was declared for is passed on as it is.
 */
@RosettaConverter(sourceDb = "sqlite")
public class SqliteSourceConverter extends DefaultValueConverter {

    @Override
    public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
        String declared = sourceColumn.getTypeName() == null ? "" : sourceColumn.getTypeName().trim().toLowerCase(Locale.ROOT);
        switch (declared) {
            case "date":
                return dateOrTime(source, index, Kind.DATE);
            case "datetime":
            case "timestamp":
                return dateOrTime(source, index, Kind.DATE_TIME);
            case "time":
                return dateOrTime(source, index, Kind.TIME);
            case "decimal":
            case "numeric":
                return decimal(source, index);
            case "boolean":
            case "bool":
                return trueOrFalse(source, index);
            default:
                return super.read(source, index, sourceColumn);
        }
    }

    private enum Kind {
        DATE, DATE_TIME, TIME
    }

    private static Object dateOrTime(ResultSet source, int index, Kind kind) throws SQLException {
        Object value = source.getObject(index);
        if (value instanceof Number) {
            // Milliseconds since 1970, the way the driver stores the older Java date classes.
            LocalDateTime moment = LocalDateTime.ofInstant(Instant.ofEpochMilli(((Number) value).longValue()), ZoneId.systemDefault());
            return kind == Kind.DATE ? moment.toLocalDate() : kind == Kind.TIME ? moment.toLocalTime() : moment;
        }
        if (!(value instanceof String)) {
            return value;
        }
        String text = ((String) value).trim();
        try {
            switch (kind) {
                case DATE:
                    return LocalDate.parse(text.length() > 10 ? text.substring(0, 10) : text);
                case TIME:
                    return LocalTime.parse(text);
                default:
                    String iso = text.replace(' ', 'T');
                    return iso.length() == 10 ? LocalDate.parse(iso).atStartOfDay() : LocalDateTime.parse(iso);
            }
        } catch (DateTimeParseException | IndexOutOfBoundsException notInTheUsualForm) {
            // With a time zone, or in a form of its own: the target decides what it makes of the text.
            return value;
        }
    }

    private static Object decimal(ResultSet source, int index) throws SQLException {
        Object value = source.getObject(index);
        if (value == null || value instanceof Long || value instanceof Integer) {
            return value;
        }
        // The text form is exact: SQLite writes a number with the digits it has.
        String text = source.getString(index);
        try {
            return new BigDecimal(text.trim());
        } catch (NumberFormatException | NullPointerException notANumber) {
            return value;
        }
    }

    private static Object trueOrFalse(ResultSet source, int index) throws SQLException {
        Object value = source.getObject(index);
        if (value instanceof Number) {
            long number = ((Number) value).longValue();
            if (number == 0 || number == 1) {
                return number == 1;
            }
        }
        return value;
    }
}
