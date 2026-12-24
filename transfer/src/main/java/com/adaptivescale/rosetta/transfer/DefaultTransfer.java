package com.adaptivescale.rosetta.transfer;

import com.adaptivescale.rosetta.common.JDBCDriverProvider;
import com.adaptivescale.rosetta.common.JDBCUtils;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.transfer.converter.ColumnConverter;
import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import lombok.extern.slf4j.Slf4j;

import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Copies tables one after another: rows are read from the source as a stream and written to
 * the target in batches. Each table is one transaction on the target, so a table that fails
 * is left exactly as it was.
 */
@Slf4j
public class DefaultTransfer implements Transfer {

    private static final int MAX_MESSAGE_LENGTH = 600;
    private static final int MAX_VALUE_LENGTH = 120;

    private final Connection source;
    private final Connection target;
    private final JDBCDriverProvider driverProvider;
    private final ConverterRegistry converters;
    private final TransferOptions options;

    public DefaultTransfer(Connection source, Connection target, JDBCDriverProvider driverProvider,
                           ConverterRegistry converters, TransferOptions options) {
        this.source = source;
        this.target = target;
        this.driverProvider = driverProvider;
        this.converters = converters;
        this.options = options;
    }

    @Override
    public TransferResult transfer(Database sourceModel, Database targetModel) throws SQLException {
        List<TableTransferResult> results = new ArrayList<>();
        List<TablePair> pairs = planTables(sourceModel, targetModel, results);
        List<TablePair> ordered = orderParentsFirst(pairs);

        try (java.sql.Connection sourceJdbc = open(source);
             java.sql.Connection targetJdbc = open(target)) {
            boolean sourceTransactional = useTransactions(sourceJdbc);
            boolean targetTransactional = useTransactions(targetJdbc);
            String sourceQuote = identifierQuote(sourceJdbc);
            String targetQuote = identifierQuote(targetJdbc);

            for (TablePair pair : ordered) {
                TableTransferResult result;
                try {
                    result = transferTable(pair, sourceJdbc, sourceQuote, targetJdbc, targetQuote, targetTransactional);
                } catch (SQLException | RuntimeException e) {
                    rollbackQuietly(targetJdbc, targetTransactional);
                    result = TableTransferResult.failed(pair.name(), describe(e));
                } finally {
                    // Ends the read transaction on the source and releases its cursor.
                    rollbackQuietly(sourceJdbc, sourceTransactional);
                }
                report(result);
                results.add(result);
            }
        }
        return new TransferResult(results);
    }

    private TableTransferResult transferTable(TablePair pair,
                                              java.sql.Connection sourceJdbc, String sourceQuote,
                                              java.sql.Connection targetJdbc, String targetQuote,
                                              boolean targetTransactional) throws SQLException {
        String sourceName = qualifiedName(pair.sourceTable, sourceQuote);
        String targetName = qualifiedName(pair.targetTable, targetQuote);

        Map<String, ColumnInfo> targetColumns;
        try (Statement check = targetJdbc.createStatement()) {
            check.setMaxRows(1);
            try (ResultSet existing = check.executeQuery("SELECT * FROM " + targetName)) {
                targetColumns = describeColumns(existing.getMetaData(), target.getDbType());
                if (existing.next()) {
                    rollbackQuietly(targetJdbc, targetTransactional);
                    return TableTransferResult.skipped(pair.name(),
                            "the target table already contains rows; only empty tables are filled");
                }
            }
        }

        long rows = 0;
        try (Statement select = sourceJdbc.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            select.setFetchSize(options.getBatchSize());
            try (ResultSet sourceRows = select.executeQuery("SELECT * FROM " + sourceName)) {
                List<ColumnInfo> sourceColumns = new ArrayList<>(
                        describeColumns(sourceRows.getMetaData(), source.getDbType()).values());

                List<ColumnConverter> columnConverters = new ArrayList<>();
                for (ColumnInfo sourceColumn : sourceColumns) {
                    ColumnInfo targetColumn = targetColumns.get(lower(sourceColumn.getName()));
                    if (targetColumn == null) {
                        throw new TableFailure("column \"" + sourceColumn.getName()
                                + "\" does not exist in the target table");
                    }
                    columnConverters.add(converters.resolve(sourceColumn, targetColumn));
                }

                String insert = insertStatement(targetName, columnConverters, targetQuote);
                try (PreparedStatement statement = targetJdbc.prepareStatement(insert)) {
                    int pending = 0;
                    while (sourceRows.next()) {
                        bindRow(sourceRows, statement, columnConverters);
                        statement.addBatch();
                        pending++;
                        rows++;
                        if (pending == options.getBatchSize()) {
                            writeBatch(statement, rows - pending + 1, rows);
                            pending = 0;
                        }
                    }
                    if (pending > 0) {
                        writeBatch(statement, rows - pending + 1, rows);
                    }
                }
            }
        }

        if (targetTransactional) {
            targetJdbc.commit();
        }
        return TableTransferResult.copied(pair.name(), rows);
    }

    private void writeBatch(PreparedStatement statement, long firstRow, long lastRow) {
        try {
            statement.executeBatch();
        } catch (SQLException | RuntimeException e) {
            throw new TableFailure("the target database rejected rows " + firstRow + " to " + lastRow + ": " + describe(e));
        }
    }

    private void bindRow(ResultSet sourceRows, PreparedStatement statement,
                         List<ColumnConverter> columnConverters) {
        for (int position = 0; position < columnConverters.size(); position++) {
            ColumnConverter converter = columnConverters.get(position);
            try {
                converter.apply(sourceRows, position + 1, statement, position + 1);
            } catch (SQLException | RuntimeException e) {
                throw new TableFailure(valueProblem(converter, sourceRows, position + 1, e));
            }
        }
    }

    private String valueProblem(ColumnConverter converter, ResultSet sourceRows, int index, Exception cause) {
        ColumnInfo sourceColumn = converter.getSourceColumn();
        ColumnInfo targetColumn = converter.getTargetColumn();
        String value;
        try {
            value = sourceRows.getString(index);
        } catch (SQLException | RuntimeException unreadable) {
            value = null;
        }
        return "column \"" + sourceColumn.getName() + "\" (" + sourceColumn + " to " + targetColumn + ")"
                + (value == null ? "" : ": value '" + shorten(value, MAX_VALUE_LENGTH) + "'")
                + " could not be converted: " + describe(cause);
    }

    /**
     * Pairs every source table with the target table of the same name.
     * Source tables without a counterpart are recorded as failed.
     */
    private List<TablePair> planTables(Database sourceModel, Database targetModel, List<TableTransferResult> results) {
        Collection<Table> sourceTables = tablesOf(sourceModel);
        Collection<Table> targetTables = tablesOf(targetModel);

        List<TablePair> pairs = new ArrayList<>();
        for (Table sourceTable : sourceTables) {
            List<Table> sameName = targetTables.stream()
                    .filter(candidate -> lower(candidate.getName()).equals(lower(sourceTable.getName())))
                    .collect(Collectors.toList());
            if (sameName.size() > 1) {
                sameName = sameName.stream()
                        .filter(candidate -> lower(candidate.getSchema()).equals(lower(sourceTable.getSchema())))
                        .collect(Collectors.toList());
            }
            if (sameName.size() != 1) {
                TableTransferResult missing = TableTransferResult.failed(sourceTable.getName(),
                        "no single table with this name in the target model");
                report(missing);
                results.add(missing);
                continue;
            }
            pairs.add(new TablePair(sourceTable, sameName.get(0)));
        }
        return pairs;
    }

    /**
     * Orders tables so that a table referenced by a foreign key is filled before the table
     * that references it. Tables that reference each other cannot be ordered and keep their place.
     */
    static List<TablePair> orderParentsFirst(List<TablePair> pairs) {
        Map<String, Set<String>> parentsByTable = new LinkedHashMap<>();
        Set<String> known = pairs.stream().map(pair -> lower(pair.targetTable.getName())).collect(Collectors.toSet());
        for (TablePair pair : pairs) {
            String name = lower(pair.targetTable.getName());
            Set<String> parents = new HashSet<>();
            for (Column column : columnsOf(pair.targetTable)) {
                if (column.getForeignKeys() == null) {
                    continue;
                }
                for (ForeignKey foreignKey : column.getForeignKeys()) {
                    String parent = lower(foreignKey.getPrimaryTableName());
                    if (!parent.equals(name) && known.contains(parent)) {
                        parents.add(parent);
                    }
                }
            }
            parentsByTable.put(name, parents);
        }

        List<TablePair> ordered = new ArrayList<>();
        Set<String> placed = new HashSet<>();
        boolean progressed = true;
        while (ordered.size() < pairs.size() && progressed) {
            progressed = false;
            for (TablePair pair : pairs) {
                String name = lower(pair.targetTable.getName());
                if (!placed.contains(name) && placed.containsAll(parentsByTable.get(name))) {
                    ordered.add(pair);
                    placed.add(name);
                    progressed = true;
                }
            }
        }

        if (ordered.size() < pairs.size()) {
            List<TablePair> unordered = pairs.stream()
                    .filter(pair -> !placed.contains(lower(pair.targetTable.getName())))
                    .collect(Collectors.toList());
            log.warn("These tables reference each other through foreign keys and are copied in model order: {}",
                    unordered.stream().map(TablePair::name).collect(Collectors.joining(", ")));
            ordered.addAll(unordered);
        }
        return ordered;
    }

    private java.sql.Connection open(Connection connection) throws SQLException {
        Driver driver = driverProvider.getDriver(connection);
        java.sql.Connection jdbcConnection = driver.connect(connection.getUrl(), JDBCUtils.setJDBCAuth(connection));
        if (jdbcConnection == null) {
            throw new SQLException("The JDBC driver does not accept the URL of connection '" + connection.getName() + "'.");
        }
        return jdbcConnection;
    }

    private static boolean useTransactions(java.sql.Connection connection) {
        try {
            if (connection.getMetaData().supportsTransactions()) {
                connection.setAutoCommit(false);
                return true;
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Transactions are not used on this connection: {}", e.getMessage());
        }
        return false;
    }

    private static void rollbackQuietly(java.sql.Connection connection, boolean transactional) {
        if (!transactional) {
            return;
        }
        try {
            connection.rollback();
        } catch (SQLException | RuntimeException e) {
            log.debug("Rollback failed: {}", e.getMessage());
        }
    }

    private static String identifierQuote(java.sql.Connection connection) throws SQLException {
        String quote = connection.getMetaData().getIdentifierQuoteString();
        return quote == null ? "" : quote.trim();
    }

    private static String quoted(String identifier, String quote) {
        if (quote.isEmpty()) {
            return identifier;
        }
        return quote + identifier.replace(quote, quote + quote) + quote;
    }

    private static String qualifiedName(Table table, String quote) {
        String name = quoted(table.getName(), quote);
        if (table.getSchema() == null || table.getSchema().isBlank()) {
            return name;
        }
        return quoted(table.getSchema(), quote) + "." + name;
    }

    private static String insertStatement(String targetName, List<ColumnConverter> columnConverters, String quote) {
        String columns = columnConverters.stream()
                .map(converter -> quoted(converter.getTargetColumn().getName(), quote))
                .collect(Collectors.joining(", "));
        String parameters = columnConverters.stream().map(converter -> "?").collect(Collectors.joining(", "));
        return "INSERT INTO " + targetName + " (" + columns + ") VALUES (" + parameters + ")";
    }

    /** Columns of a query result in their order, keyed by lower-case name. */
    private static Map<String, ColumnInfo> describeColumns(ResultSetMetaData metaData, String database) throws SQLException {
        Map<String, ColumnInfo> columns = new LinkedHashMap<>();
        for (int index = 1; index <= metaData.getColumnCount(); index++) {
            String name = metaData.getColumnName(index);
            ColumnInfo column = new ColumnInfo(database, name, metaData.getColumnTypeName(index),
                    metaData.getColumnType(index), safePrecision(metaData, index), safeScale(metaData, index));
            columns.putIfAbsent(lower(name), column);
        }
        return columns;
    }

    private static int safePrecision(ResultSetMetaData metaData, int index) {
        try {
            return metaData.getPrecision(index);
        } catch (SQLException | RuntimeException e) {
            return 0;
        }
    }

    private static int safeScale(ResultSetMetaData metaData, int index) {
        try {
            return metaData.getScale(index);
        } catch (SQLException | RuntimeException e) {
            return 0;
        }
    }

    private static Collection<Table> tablesOf(Database model) {
        return model.getTables() == null ? Collections.emptyList() : model.getTables();
    }

    private static Collection<Column> columnsOf(Table table) {
        return table.getColumns() == null ? Collections.emptyList() : table.getColumns();
    }

    private static void report(TableTransferResult result) {
        switch (result.getStatus()) {
            case COPIED:
                log.info("{}: {} rows copied", result.getTableName(), result.getRows());
                break;
            case SKIPPED:
                log.warn("{}: skipped, {}", result.getTableName(), result.getMessage());
                break;
            default:
                log.error("{}: failed, {}", result.getTableName(), result.getMessage());
        }
    }

    private static String describe(Exception exception) {
        String message = exception.getMessage() == null ? exception.getClass().getSimpleName() : exception.getMessage();
        if (exception instanceof SQLException) {
            SQLException next = ((SQLException) exception).getNextException();
            if (next != null && next.getMessage() != null && !message.contains(next.getMessage())) {
                message = message + " | " + next.getMessage();
            }
        }
        return shorten(message.replaceAll("\\s+", " ").trim(), MAX_MESSAGE_LENGTH);
    }

    private static String shorten(String text, int maxLength) {
        return text.length() <= maxLength ? text : text.substring(0, maxLength) + "...";
    }

    private static String lower(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }

    /** A source table and the target table it is copied into. */
    static final class TablePair {
        final Table sourceTable;
        final Table targetTable;

        TablePair(Table sourceTable, Table targetTable) {
            this.sourceTable = sourceTable;
            this.targetTable = targetTable;
        }

        String name() {
            return sourceTable.getName();
        }
    }

    /** Stops the current table with a message that is already written for the user. */
    private static final class TableFailure extends RuntimeException {
        TableFailure(String message) {
            super(message);
        }
    }
}
