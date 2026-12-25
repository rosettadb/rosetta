package com.adaptivescale.rosetta.transfer.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Reads MySQL {@code YEAR} columns as the year number, for any target.
 *
 * <p>The MySQL driver hands a year over as a date (January 1st of that year), which no numeric
 * target column can take. The year itself is what such a column holds.
 */
@RosettaConverter(sourceDb = "mysql", sourceTypes = "YEAR")
public class MySqlYearConverter extends DefaultValueConverter {

    @Override
    public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
        int year = source.getInt(index);
        return source.wasNull() ? null : year;
    }
}
