package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/**
 * Moves PostgreSQL {@code bit} values into a MySQL {@code BIT} column, where the translation
 * matrix sends them.
 *
 * <p>The PostgreSQL driver hands a single bit over as true/false and longer bit fields as the
 * bits written out as text ("10110001"). The MySQL driver reads such text as true/false and
 * stores a single 1. MySQL takes the bits as the number they spell, so that is what is sent.
 */
@RosettaConverter(sourceDb = "postgres", sourceTypes = "bit", targetDb = "mysql", targetTypes = "BIT")
public class PostgresBitToMySqlBitConverter extends DefaultValueConverter {

    @Override
    public void transfer(ResultSet source, int sourceIndex, ColumnInfo sourceColumn,
                         PreparedStatement target, int targetIndex, ColumnInfo targetColumn) throws SQLException {
        Object value = source.getObject(sourceIndex);
        if (value == null) {
            target.setNull(targetIndex, Types.BIT);
            return;
        }
        String bits = value instanceof Boolean ? ((Boolean) value ? "1" : "0") : source.getString(sourceIndex);
        target.setBigDecimal(targetIndex, new BigDecimal(toNumber(bits)));
    }

    /** The number a text of bits spells, for example 177 for "10110001". */
    public static BigInteger toNumber(String bits) throws SQLException {
        if (bits == null || !bits.matches("[01]+")) {
            throw new SQLException("unexpected value for a bit column: " + bits);
        }
        return new BigInteger(bits, 2);
    }
}
