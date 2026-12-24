package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Reads PostgreSQL {@code money} columns as exact decimal numbers, for any target.
 *
 * <p>The PostgreSQL driver hands money over as formatted text ("$1,234.56") and its own number
 * conversion fails as soon as the text contains a thousands separator. This converter parses the
 * text itself. The format depends on the server's {@code lc_monetary} setting, so both
 * "1,234.56" and "1.234,56" styles are understood: when both separators appear, the last one is
 * the decimal separator; a single separator followed by exactly three digits is read as a
 * thousands separator.
 */
@RosettaConverter(sourceDb = "postgres", sourceTypes = "money")
public class PostgresMoneyConverter extends DefaultValueConverter {

    @Override
    public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
        String text = source.getString(index);
        return text == null ? null : parse(text);
    }

    public static BigDecimal parse(String text) throws SQLException {
        String trimmed = text.trim();
        boolean negative = trimmed.contains("-") || (trimmed.startsWith("(") && trimmed.endsWith(")"));
        String number = trimmed.replaceAll("[^0-9.,]", "");
        if (!number.matches(".*[0-9].*")) {
            throw new SQLException("'" + text + "' is not a money value.");
        }

        int decimalPosition = decimalSeparatorPosition(number);
        String wholePart = decimalPosition < 0 ? number : number.substring(0, decimalPosition);
        String fraction = decimalPosition < 0 ? "" : number.substring(decimalPosition + 1);
        String plain = wholePart.replaceAll("[.,]", "") + (fraction.isEmpty() ? "" : "." + fraction);

        BigDecimal value = new BigDecimal(plain.startsWith(".") ? "0" + plain : plain);
        return negative ? value.negate() : value;
    }

    /** Position of the decimal separator, or -1 when the number has no decimal part. */
    private static int decimalSeparatorPosition(String number) {
        int lastDot = number.lastIndexOf('.');
        int lastComma = number.lastIndexOf(',');
        if (lastDot >= 0 && lastComma >= 0) {
            return Math.max(lastDot, lastComma);
        }
        int last = Math.max(lastDot, lastComma);
        if (last < 0) {
            return -1;
        }
        char separator = number.charAt(last);
        boolean appearsOnce = number.indexOf(separator) == last;
        int digitsAfter = number.length() - last - 1;
        return appearsOnce && digitsAfter != 3 ? last : -1;
    }
}
