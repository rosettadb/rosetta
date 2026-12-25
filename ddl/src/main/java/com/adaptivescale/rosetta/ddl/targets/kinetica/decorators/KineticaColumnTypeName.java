package com.adaptivescale.rosetta.ddl.targets.kinetica.decorators;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.ColumnProperties;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.adaptivescale.rosetta.ddl.targets.kinetica.Constants.PRECISION_DEFAULTS;
import static com.adaptivescale.rosetta.ddl.targets.kinetica.Constants.PRECISION_TYPES;

public class KineticaColumnTypeName implements ColumnDataTypeName {

    private final static String SHARD_KEY = "(SHARD_KEY)";
    private final static int MAX_DECIMAL_PRECISION = 28;
    // No database lets a decimal be declared with more digits than this. A larger number is
    // how a driver reports a decimal without a limit (Postgres NUMERIC reports 131089).
    private final static int MAX_DECLARED_PRECISION = 1000;

    @Override
    public String nameForColumn(Column column) {
        StringBuilder builder = new StringBuilder();
        String typeName = ColumnDataTypeName.super.nameForColumn(column);
        // A decimal without a limit has no counterpart in Kinetica, whose DECIMAL always has
        // a fixed number of digits (18,4 when none is given); it is written as DOUBLE.
        boolean unlimitedDecimal = "decimal".equalsIgnoreCase(typeName)
                && (column.getPrecision() <= 0 || column.getPrecision() > MAX_DECLARED_PRECISION);
        if (unlimitedDecimal) {
            typeName = SizedTypeName.inCaseOf(typeName, "double");
        }
        builder.append(typeName);
        boolean sized = !unlimitedDecimal
                && !PRECISION_DEFAULTS.contains(column.getPrecision())
                && PRECISION_TYPES.contains(column.getTypeName().toLowerCase());
        if (sized
                || (Optional.ofNullable(column.getColumnProperties()).isPresent() && !column.getColumnProperties().isEmpty())) {
            builder.append("(");
            List<String> items = new ArrayList<>();
            if (sized) {
                if ("decimal".equalsIgnoreCase(column.getTypeName())) {
                    // Kinetica accepts a precision of 1 to 28.
                    int precision = Math.min(column.getPrecision(), MAX_DECIMAL_PRECISION);
                    items.add(precision+"");
                    if (column.getScale() > 0) {
                        items.add(Math.min(column.getScale(), precision)+"");
                    }
                } else {
                    items.add(column.getPrecision()+"");
                }
            }

            if (Optional.ofNullable(column.getColumnProperties()).isPresent()) {
                column.getColumnProperties().forEach((columnProperty -> {
                    items.add(columnProperty.getName());
                }));
            }

            builder.append(String.join(",", items));
            builder.append(")");
        }
        //TODO: Enable this with foreign key functionality
//        if (column.getForeignKeys() != null && !column.getForeignKeys().isEmpty()) {
//            builder.append(SHARD_KEY);
//        }
        return builder.toString();
    }

}
