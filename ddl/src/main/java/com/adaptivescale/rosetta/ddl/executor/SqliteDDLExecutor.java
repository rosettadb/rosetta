package com.adaptivescale.rosetta.ddl.executor;

import com.adaptivescale.rosetta.common.JDBCDriverProvider;
import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

/** Applies generated DDL to SQLite, statement by statement in one transaction. */
@RosettaModule(
        name = "sqlite",
        type = RosettaModuleTypes.DDL_EXECUTOR
)
public class SqliteDDLExecutor extends StatementByStatementExecutor {

    public SqliteDDLExecutor(Connection connection, JDBCDriverProvider driverProvider) {
        super(connection, driverProvider);
    }
}
