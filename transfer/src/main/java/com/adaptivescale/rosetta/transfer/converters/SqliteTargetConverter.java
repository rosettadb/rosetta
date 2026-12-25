package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.Temporal;

/**
 * Writes every value that goes into SQLite.
 *
 * SQLite has no date, time or exact decimal type of its own. Dates and times are kept as text
 * in the form SQLite's date functions read ("2024-02-29 13:14:15"); handed over as they are,
 * the driver would store the older Java date classes as a number of milliseconds.
 * A decimal is kept as a floating point number, which holds about 15 digits. A decimal with
 * more digits than that would be rounded by SQLite without a word, so it is refused here.
 */
@RosettaConverter(targetDb = "sqlite")
public class SqliteTargetConverter extends DefaultValueConverter {

    private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("HH:mm:ss");

    @Override
    public void write(PreparedStatement target, int index, Object value, ColumnInfo targetColumn) throws SQLException {
        if (value instanceof BigDecimal) {
            target.setString(index, exactDecimal((BigDecimal) value).toPlainString());
            return;
        }
        if (value instanceof BigInteger) {
            target.setString(index, exactDecimal(new BigDecimal((BigInteger) value)).toPlainString());
            return;
        }
        String text = dateOrTimeAsText(value);
        if (text != null) {
            target.setString(index, text);
            return;
        }
        super.write(target, index, value, targetColumn);
    }

    /** The decimal itself when SQLite keeps it as it is; refused when SQLite would round it. */
    private static BigDecimal exactDecimal(BigDecimal value) throws SQLException {
        boolean wholeNumber = value.stripTrailingZeros().scale() <= 0;
        if (wholeNumber && value.abs().compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) <= 0) {
            // SQLite keeps whole numbers of this size exactly.
            return value;
        }
        double asFloatingPoint = value.doubleValue();
        boolean kept = !Double.isInfinite(asFloatingPoint)
                && new BigDecimal(Double.toString(asFloatingPoint)).compareTo(value) == 0;
        if (!kept) {
            throw new SQLException("SQLite keeps a decimal as a floating point number of about 15 digits;"
                    + " this value has more and would be rounded");
        }
        return value;
    }

    /** The text a date or time is stored as, or null for any other value. */
    static String dateOrTimeAsText(Object value) {
        if (value instanceof java.sql.Timestamp) {
            return dateTime(((java.sql.Timestamp) value).toLocalDateTime());
        }
        if (value instanceof java.sql.Date) {
            return ((java.sql.Date) value).toLocalDate().toString();
        }
        if (value instanceof java.sql.Time) {
            return time(((java.sql.Time) value).toLocalTime());
        }
        if (value instanceof java.util.Date) {
            return dateTime(new java.sql.Timestamp(((java.util.Date) value).getTime()).toLocalDateTime());
        }
        if (value instanceof LocalDateTime) {
            return dateTime((LocalDateTime) value);
        }
        if (value instanceof LocalDate) {
            return value.toString();
        }
        if (value instanceof LocalTime) {
            return time((LocalTime) value);
        }
        if (value instanceof Temporal) {
            // A date or time with an offset or zone: ISO 8601 says which moment it is.
            return value.toString();
        }
        return null;
    }

    private static String dateTime(LocalDateTime value) {
        return value.toLocalDate() + " " + time(value.toLocalTime());
    }

    /** "13:14:15", with the fraction of a second only when there is one: "13:14:15.5". */
    private static String time(LocalTime value) {
        String seconds = SECONDS.format(value);
        if (value.getNano() == 0) {
            return seconds;
        }
        String fraction = String.format("%09d", value.getNano()).replaceAll("0+$", "");
        return seconds + "." + fraction;
    }
}
