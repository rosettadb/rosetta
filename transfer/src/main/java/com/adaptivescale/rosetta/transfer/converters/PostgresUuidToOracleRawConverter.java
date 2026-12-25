package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.nio.ByteBuffer;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.UUID;

/**
 * Moves a PostgreSQL {@code uuid} into an Oracle {@code RAW} column, where the translation
 * matrix sends it.
 *
 * <p>Oracle takes the 16 bytes of the UUID. Handed the usual text form, with its dashes,
 * it refuses the value as an invalid hex number.
 */
@RosettaConverter(sourceDb = "postgres", sourceTypes = "uuid", targetDb = "oracle", targetTypes = "RAW")
public class PostgresUuidToOracleRawConverter extends DefaultValueConverter {

    @Override
    public void transfer(ResultSet source, int sourceIndex, ColumnInfo sourceColumn,
                         PreparedStatement target, int targetIndex, ColumnInfo targetColumn) throws SQLException {
        String value = source.getString(sourceIndex);
        if (value == null) {
            target.setNull(targetIndex, Types.VARBINARY);
            return;
        }
        target.setBytes(targetIndex, toBytes(value));
    }

    /** The 16 bytes of a UUID given in its text form. */
    public static byte[] toBytes(String text) throws SQLException {
        try {
            UUID uuid = UUID.fromString(text.trim());
            return ByteBuffer.allocate(16)
                    .putLong(uuid.getMostSignificantBits())
                    .putLong(uuid.getLeastSignificantBits())
                    .array();
        } catch (IllegalArgumentException e) {
            throw new SQLException("'" + text + "' is not a UUID");
        }
    }
}
