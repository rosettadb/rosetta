package com.adaptivescale.rosetta.ddl.targets.mysql;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.ColumnSQLDecorator;
import com.adaptivescale.rosetta.ddl.targets.ColumnSQLDecoratorFactory;
import com.adaptivescale.rosetta.ddl.targets.mysql.decorators.DefaultMySQLColumnSQLDecorator;
import com.adaptivescale.rosetta.ddl.targets.mysql.decorators.MySqlColumnTypeName;

public class MySqlColumnDecoratorFactory implements ColumnSQLDecoratorFactory {

    @Override
    public ColumnSQLDecorator decoratorFor(Column column) {
        ColumnDataTypeName columnDataTypeName = new MySqlColumnTypeName();
        return new DefaultMySQLColumnSQLDecorator(column, columnDataTypeName);
    }
}
