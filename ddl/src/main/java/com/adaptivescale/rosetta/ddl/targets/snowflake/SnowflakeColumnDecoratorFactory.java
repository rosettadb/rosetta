package com.adaptivescale.rosetta.ddl.targets.snowflake;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.ColumnSQLDecorator;
import com.adaptivescale.rosetta.ddl.targets.ColumnSQLDecoratorFactory;
import com.adaptivescale.rosetta.ddl.targets.snowflake.decorators.DefaultSnowflakeColumnSQLDecorator;
import com.adaptivescale.rosetta.ddl.targets.snowflake.decorators.SnowflakeColumnTypeName;

public class SnowflakeColumnDecoratorFactory implements ColumnSQLDecoratorFactory {

    @Override
    public ColumnSQLDecorator decoratorFor(Column column) {
        ColumnDataTypeName columnDataTypeName = new SnowflakeColumnTypeName();
        return new DefaultSnowflakeColumnSQLDecorator(column, columnDataTypeName);
    }
}
