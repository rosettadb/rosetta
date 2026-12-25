package com.adaptivescale.rosetta.ddl.executor;

import com.adaptivescale.rosetta.common.JDBCDriverProvider;
import com.adaptivescale.rosetta.common.JDBCUtils;
import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;
import com.adaptivescale.rosetta.ddl.targets.kinetica.KineticaDDLGenerator;
import lombok.extern.slf4j.Slf4j;

import java.sql.Driver;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

@Slf4j
@RosettaModule(
        name = "kinetica",
        type = RosettaModuleTypes.DDL_EXECUTOR
)
public class KineticaDDLExecutor implements DDLExecutor {
    private final Connection connection;
    private final JDBCDriverProvider driverProvider;

    public KineticaDDLExecutor(Connection connection, JDBCDriverProvider driverProvider) {
        this.connection = connection;
        this.driverProvider = driverProvider;
    }

    @Override
    public void execute(String query) throws SQLException {
        Driver driver = driverProvider.getDriver(connection);
        Properties properties = JDBCUtils.setJDBCAuth(connection);
        try (java.sql.Connection jdbcConnection = driver.connect(connection.getUrl(), properties)) {
            for (String queryPart : parseQuery(query)) {
                try {
                    run(jdbcConnection, queryPart);
                } catch (SQLException refused) {
                    createWithoutForeignKeys(jdbcConnection, queryPart, refused);
                }
            }
        }
    }

    /**
     * Kinetica accepts a foreign key only between tables whose shard keys line up, which a
     * model coming from another database rarely does, and it writes foreign keys inside
     * CREATE TABLE, so one refused key loses the whole table. When a CREATE TABLE with
     * foreign keys is refused, the table is created without them and the keys are reported.
     * Anything else that fails, and a table that fails without its keys too, is an error.
     */
    private void createWithoutForeignKeys(java.sql.Connection jdbcConnection, String statement, SQLException refused)
            throws SQLException {
        List<String> foreignKeys = KineticaDDLGenerator.foreignKeysInCreateTable(statement);
        if (foreignKeys.isEmpty()) {
            throw refused;
        }
        try {
            run(jdbcConnection, KineticaDDLGenerator.createTableWithoutForeignKeys(statement));
        } catch (SQLException alsoRefused) {
            refused.addSuppressed(alsoRefused);
            throw refused;
        }
        log.warn("A table was created without its foreign key(s), because Kinetica refused them: {}. "
                + "Kinetica's answer was: {}", String.join("; ", foreignKeys), refused.getMessage());
    }

    private static void run(java.sql.Connection jdbcConnection, String statement) throws SQLException {
        try (Statement jdbcStatement = jdbcConnection.createStatement()) {
            jdbcStatement.executeUpdate(statement);
        }
    }

    private List<String> parseQuery(String query) {
        String sanitizedQuery = query.replaceAll("\r", "").replaceAll("\n\n", "\n");
        String[] split = sanitizedQuery.split(";");
        List<String> queryParts = new ArrayList<>();
        for (String s : split) {
            if(!s.trim().isEmpty()){
                queryParts.add(s);
            }
        }
        return queryParts;
    }
}
