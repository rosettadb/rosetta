package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/**
 * Moves MySQL {@code BIT} values, which is also how the MySQL driver presents
 * {@code TINYINT(1)} flags, into a PostgreSQL {@code bit} column, where the translation matrix
 * sends them.
 *
 * <p>The MySQL driver hands a single bit over as true/false and longer bit fields as bytes.
 * PostgreSQL takes neither for a {@code bit} column; it wants the bits written out as text
 * ("1", "0", "10110001").
 */
@RosettaConverter(sourceDb = "mysql", sourceTypes = "BIT", targetDb = "postgres", targetTypes = "bit")
public class MySqlBitToPostgresBitConverter extends DefaultValueConverter {

    @Override
    public void transfer(ResultSet source, int sourceIndex, ColumnInfo sourceColumn,
                         PreparedStatement target, int targetIndex, ColumnInfo targetColumn) throws SQLException {
        Object value = source.getObject(sourceIndex);
        if (value == null) {
            target.setNull(targetIndex, Types.OTHER);
            return;
        }
        // Types.OTHER sends the text without a type, so PostgreSQL reads it as a bit string.
        target.setObject(targetIndex, toBits(value, sourceColumn.getPrecision()), Types.OTHER);
    }

    /**
     * @param width number of bits of the source column; the bytes the driver returns are padded
     *              to whole bytes, so only the last {@code width} bits belong to the value
     */
    public static String toBits(Object value, int width) throws SQLException {
        if (value instanceof Boolean) {
            return (Boolean) value ? "1" : "0";
        }
        if (value instanceof byte[]) {
            StringBuilder bits = new StringBuilder();
            for (byte part : (byte[]) value) {
                String eight = Integer.toBinaryString(part & 0xFF);
                bits.append("00000000", eight.length(), 8).append(eight);
            }
            return width > 0 && width < bits.length() ? bits.substring(bits.length() - width) : bits.toString();
        }
        throw new SQLException("unexpected value for a bit column: " + value.getClass().getName());
    }
}
