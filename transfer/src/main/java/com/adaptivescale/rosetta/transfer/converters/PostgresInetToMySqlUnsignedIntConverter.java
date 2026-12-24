package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/**
 * Moves a PostgreSQL {@code inet} value into a MySQL {@code INT UNSIGNED} column, which is where
 * the translation matrix sends that type. The address is stored as the number MySQL's own
 * {@code INET_ATON} produces, so {@code INET_NTOA} turns it back into text.
 *
 * <p>Only plain IPv4 host addresses fit into such a column. IPv6 addresses and addresses with a
 * network prefix are reported as not fitting.
 */
@RosettaConverter(sourceDb = "postgres", sourceTypes = "inet", targetDb = "mysql", targetTypes = "INT UNSIGNED")
public class PostgresInetToMySqlUnsignedIntConverter extends DefaultValueConverter {

    @Override
    public void transfer(ResultSet source, int sourceIndex, ColumnInfo sourceColumn,
                         PreparedStatement target, int targetIndex, ColumnInfo targetColumn) throws SQLException {
        String address = source.getString(sourceIndex);
        if (address == null) {
            target.setNull(targetIndex, Types.BIGINT);
            return;
        }
        target.setLong(targetIndex, toNumber(address));
    }

    public static long toNumber(String address) throws SQLException {
        String host = address.trim();
        if (host.endsWith("/32")) {
            host = host.substring(0, host.length() - 3);
        }
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            throw notAnIpv4Host(address);
        }
        long number = 0;
        for (String part : parts) {
            if (!part.matches("[0-9]{1,3}") || Integer.parseInt(part) > 255) {
                throw notAnIpv4Host(address);
            }
            number = number * 256 + Integer.parseInt(part);
        }
        return number;
    }

    private static SQLException notAnIpv4Host(String address) {
        return new SQLException("'" + address + "' is not a plain IPv4 host address,"
                + " which is the only kind of address an INT UNSIGNED column can hold.");
    }
}
