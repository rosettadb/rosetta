package external.converters;

import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Stands in for a converter that lives outside Rosetta's own packages,
 * the way one shipped in a separate jar would.
 */
@RosettaConverter(sourceDb = "externaldb", sourceTypes = "label")
public class ExternalUpperCaseConverter extends DefaultValueConverter {

    @Override
    public Object read(ResultSet source, int index, ColumnInfo sourceColumn) throws SQLException {
        String value = source.getString(index);
        return value == null ? null : value.toUpperCase();
    }
}
