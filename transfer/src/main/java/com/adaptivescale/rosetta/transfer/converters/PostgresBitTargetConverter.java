package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;

/**
 * Writes into a PostgreSQL {@code bit} column, whatever the source.
 *
 * <p>PostgreSQL wants the bits written out as text ("1", "0", "10110001") and sent without a
 * type. Its driver reports the column as true/false, and refuses or misreads the same text
 * when it is sent as such. A true/false value becomes a single bit.
 */
@RosettaConverter(targetDb = "postgres", targetTypes = "bit")
public class PostgresBitTargetConverter extends DefaultValueConverter {

    @Override
    public void write(PreparedStatement target, int index, Object value, ColumnInfo targetColumn) throws SQLException {
        if (value == null) {
            // A null sent as true/false is refused as well.
            target.setNull(index, Types.OTHER);
        } else if (value instanceof Boolean) {
            target.setObject(index, (Boolean) value ? "1" : "0", Types.OTHER);
        } else if (value instanceof String && ((String) value).matches("[01]+")) {
            // Types.OTHER sends the text without a type, so PostgreSQL reads it as a bit string.
            target.setObject(index, value, Types.OTHER);
        } else {
            super.write(target, index, value, targetColumn);
        }
    }
}
