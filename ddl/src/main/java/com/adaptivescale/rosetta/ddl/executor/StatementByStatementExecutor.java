package com.adaptivescale.rosetta.ddl.executor;

import com.adaptivescale.rosetta.common.JDBCDriverProvider;
import com.adaptivescale.rosetta.common.JDBCUtils;
import com.adaptivescale.rosetta.common.models.input.Connection;

import java.sql.Driver;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs generated DDL one statement at a time, all of it in one transaction: either every
 * statement is applied or none.
 *
 * For drivers that run only the first statement of a text that holds several (SQLite), and
 * for databases whose DDL can be undone (DuckDB, SQLite).
 */
public abstract class StatementByStatementExecutor implements DDLExecutor {

    private final Connection connection;
    private final JDBCDriverProvider driverProvider;

    protected StatementByStatementExecutor(Connection connection, JDBCDriverProvider driverProvider) {
        this.connection = connection;
        this.driverProvider = driverProvider;
    }

    @Override
    public void execute(String query) throws SQLException {
        Driver driver = driverProvider.getDriver(connection);
        try (java.sql.Connection jdbc = driver.connect(connection.getUrl(), JDBCUtils.setJDBCAuth(connection))) {
            if (jdbc == null) {
                throw new SQLException("The JDBC driver does not accept the URL of connection '" + connection.getName() + "'.");
            }
            jdbc.setAutoCommit(false);
            try {
                for (String statementText : statements(query)) {
                    try (Statement statement = jdbc.createStatement()) {
                        statement.execute(statementText);
                    }
                }
                jdbc.commit();
            } catch (SQLException | RuntimeException failure) {
                try {
                    jdbc.rollback();
                } catch (SQLException ignored) {
                    // The failure that stopped the statements is the one to report.
                }
                throw failure;
            }
        }
    }

    /**
     * Splits a text into its statements at the semicolons that end them. A semicolon inside a
     * quoted name or a quoted text is part of that name or text.
     */
    static List<String> statements(String text) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char quote = 0;
        for (int index = 0; index < text.length(); index++) {
            char character = text.charAt(index);
            if (quote != 0) {
                current.append(character);
                if (character == quote) {
                    quote = 0;
                }
            } else if (character == '"' || character == '\'') {
                quote = character;
                current.append(character);
            } else if (character == ';') {
                addStatement(statements, current);
            } else {
                current.append(character);
            }
        }
        addStatement(statements, current);
        return statements;
    }

    private static void addStatement(List<String> statements, StringBuilder current) {
        String statement = current.toString().trim();
        if (!statement.isEmpty()) {
            statements.add(statement);
        }
        current.setLength(0);
    }
}
