package com.adaptivescale.rosetta.transfer;

import com.adaptivescale.rosetta.common.JDBCDriverProvider;
import com.adaptivescale.rosetta.common.JDBCUtils;
import com.adaptivescale.rosetta.common.helpers.TableOrder;
import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.Database;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.transfer.converter.ColumnConverter;
import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import com.adaptivescale.rosetta.transfer.dialect.TargetTable;
import com.adaptivescale.rosetta.transfer.dialect.TransferDialect;
import com.adaptivescale.rosetta.transfer.dialect.TransferDialects;
import lombok.extern.slf4j.Slf4j;

import java.sql.DatabaseMetaData;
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
        TableOrder order = TableOrder.of(pairs.stream().map(pair -> pair.targetTable).collect(Collectors.toList()));
        List<TablePair> ordered = inOrder(pairs, order);
        TransferListener listener = options.getListener();
        listener.planned(ordered.stream().map(TablePair::name).collect(Collectors.toList()));
        // Source tables that have no table to go into.
        results.forEach(this::report);
        SuspendedForeignKeys foreignKeys = SuspendedForeignKeys.plan(target.getDbType(), order);
        TransferDialect sourceDialect = TransferDialects.forDatabase(source.getDbType());
        TransferDialect targetDialect = TransferDialects.forDatabase(target.getDbType());

        try (java.sql.Connection sourceJdbc = open(source);
             java.sql.Connection targetJdbc = open(target)) {
            boolean sourceTransactional = useTransactions(sourceJdbc);
            boolean targetTransactional = useTransactions(targetJdbc);
            String sourceQuote = identifierQuote(sourceJdbc);
            String targetQuote = identifierQuote(targetJdbc);

            foreignKeys.drop(targetJdbc, targetTransactional);
            try {
                for (TablePair pair : ordered) {
                    TableTransferResult result;
                    listener.tableStarted(pair.name());
                    try {
                        result = transferTable(pair, sourceJdbc, sourceQuote, sourceDialect,
                                targetJdbc, targetQuote, targetDialect, targetTransactional);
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
            } finally {
                for (TableTransferResult notRestored : foreignKeys.restore(targetJdbc, targetTransactional)) {
                    report(notRestored);
                    results.add(notRestored);
                }
            }
        }
        return new TransferResult(results);
    }

    private TableTransferResult transferTable(TablePair pair,
                                              java.sql.Connection sourceJdbc, String sourceQuote, TransferDialect sourceDialect,
                                              java.sql.Connection targetJdbc, String targetQuote, TransferDialect targetDialect,
                                              boolean targetTransactional) throws SQLException {
        String sourceName = qualifiedName(pair.sourceTable, sourceQuote);
        String targetName = qualifiedName(pair.targetTable, targetQuote);

        Map<String, ColumnInfo> targetColumns;
        Set<String> numberedByTheTarget = new HashSet<>();
        try (Statement check = targetJdbc.createStatement()) {
            check.setMaxRows(1);
            try (ResultSet existing = check.executeQuery("SELECT * FROM " + targetName)) {
                targetColumns = describeColumns(existing.getMetaData(), target.getDbType());
                numberedByTheTarget.addAll(autoIncrementColumns(existing.getMetaData()));
                if (existing.next()) {
                    rollbackQuietly(targetJdbc, targetTransactional);
                    return TableTransferResult.skipped(pair.name(),
                            "the target table already contains rows; only empty tables are filled");
                }
            }
        }
        Set<String> computedByTheTarget = generatedColumns(targetJdbc, pair.targetTable);

        TransferListener listener = options.getListener();
        if (options.isCountRows()) {
            listener.countingRows(pair.name());
            listener.rowsCounted(pair.name(), countRows(sourceJdbc, sourceName));
        }

        long rows = 0;
        TargetTable targetTable = null;
        try (Statement select = sourceJdbc.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            sourceDialect.streamRows(select, options.getBatchSize());
            try (ResultSet sourceRows = select.executeQuery("SELECT * FROM " + sourceName)) {
                List<ColumnInfo> sourceColumns = new ArrayList<>(
                        describeColumns(sourceRows.getMetaData(), source.getDbType()).values());

                // The position of a column in the source row and in the INSERT differ once a column is left out.
                List<ColumnConverter> columnConverters = new ArrayList<>();
                List<Integer> sourcePositions = new ArrayList<>();
                List<String> identityColumns = new ArrayList<>();
                for (int position = 0; position < sourceColumns.size(); position++) {
                    ColumnInfo sourceColumn = sourceColumns.get(position);
                    ColumnInfo targetColumn = targetColumns.get(lower(sourceColumn.getName()));
                    if (targetColumn == null) {
                        throw new TableFailure("column \"" + sourceColumn.getName()
                                + "\" does not exist in the target table");
                    }
                    if (computedByTheTarget.contains(lower(targetColumn.getName()))) {
                        log.info("{}: column \"{}\" is computed by the target database and is not copied.",
                                pair.name(), targetColumn.getName());
                        continue;
                    }
                    if (numberedByTheTarget.contains(lower(targetColumn.getName()))) {
                        identityColumns.add(targetColumn.getName());
                    }
                    columnConverters.add(converters.resolve(sourceColumn, targetColumn));
                    sourcePositions.add(position + 1);
                }
                if (columnConverters.isEmpty()) {
                    throw new TableFailure("no column of the source table can be written to the target table");
                }

                targetTable = new TargetTable(pair.targetTable.getSchema(), pair.targetTable.getName(),
                        targetQuote, identityColumns);
                targetDialect.beforeRows(targetJdbc, targetTable);

                String insert = insertStatement(targetDialect, targetTable, columnConverters, targetQuote);
                try (PreparedStatement statement = targetJdbc.prepareStatement(insert)) {
                    int pending = 0;
                    while (sourceRows.next()) {
                        bindRow(sourceRows, statement, columnConverters, sourcePositions);
                        statement.addBatch();
                        pending++;
                        rows++;
                        if (pending == options.getBatchSize()) {
                            writeBatch(statement, rows - pending + 1, rows);
                            pending = 0;
                            listener.rowsCopied(pair.name(), rows);
                        }
                    }
                    if (pending > 0) {
                        writeBatch(statement, rows - pending + 1, rows);
                        listener.rowsCopied(pair.name(), rows);
                    }
                }
                targetDialect.afterRows(targetJdbc, targetTable);
            }

            if (targetTransactional) {
                targetJdbc.commit();
            }
            return TableTransferResult.copied(pair.name(), rows);
        } catch (SQLException | RuntimeException e) {
            // Undo the rows first, so that cleaning up below never commits half a table.
            rollbackQuietly(targetJdbc, targetTransactional);
            throw e;
        } finally {
            if (targetTable != null) {
                try {
                    targetDialect.cleanUp(targetJdbc, targetTable);
                    if (targetTransactional) {
                        targetJdbc.commit();
                    }
                } catch (SQLException | RuntimeException e) {
                    log.warn("{}: the target table could not be put back to its normal state: {}",
                            pair.name(), describe(e));
                }
            }
        }
    }

    /**
     * The number of rows in a source table, or -1 when the database could not say.
     * Only used to show progress; the copy does not depend on it.
     */
    private static long countRows(java.sql.Connection sourceJdbc, String sourceName) {
        try (Statement count = sourceJdbc.createStatement();
             ResultSet counted = count.executeQuery("SELECT COUNT(*) FROM " + sourceName)) {
            return counted.next() ? counted.getLong(1) : -1;
        } catch (SQLException | RuntimeException e) {
            log.debug("The rows of {} could not be counted: {}", sourceName, e.getMessage());
            return -1;
        }
    }

    /** Lower-case names of the columns the database numbers by itself, as its driver reports them. */
    private static Set<String> autoIncrementColumns(ResultSetMetaData metaData) {
        Set<String> names = new HashSet<>();
        try {
            for (int index = 1; index <= metaData.getColumnCount(); index++) {
                if (metaData.isAutoIncrement(index)) {
                    names.add(lower(metaData.getColumnName(index)));
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("The driver does not say which columns are numbered automatically: {}", e.getMessage());
        }
        return names;
    }

    /**
     * Lower-case names of the columns whose value the target database computes from other
     * columns. They cannot be written, so they are left out of the INSERT.
     */
    private static Set<String> generatedColumns(java.sql.Connection targetJdbc, Table table) {
        Set<String> names = new HashSet<>();
        try {
            DatabaseMetaData metaData = targetJdbc.getMetaData();
            String namePattern = table.getName().replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%");
            String escape = metaData.getSearchStringEscape();
            if (escape == null || !escape.equals("\\")) {
                namePattern = table.getName();
            }
            try (ResultSet columns = metaData.getColumns(null, null, namePattern, null)) {
                while (columns.next()) {
                    if (!lower(columns.getString("TABLE_NAME")).equals(lower(table.getName()))) {
                        continue;
                    }
                    String schema = columns.getString("TABLE_SCHEM");
                    String catalog = columns.getString("TABLE_CAT");
                    boolean sameSchema = table.getSchema() == null || table.getSchema().isBlank()
                            || lower(table.getSchema()).equals(lower(schema))
                            || lower(table.getSchema()).equals(lower(catalog));
                    if (sameSchema && "YES".equalsIgnoreCase(columns.getString("IS_GENERATEDCOLUMN"))) {
                        names.add(lower(columns.getString("COLUMN_NAME")));
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("The driver does not say which columns are computed: {}", e.getMessage());
        }
        return names;
    }

    private void writeBatch(PreparedStatement statement, long firstRow, long lastRow) {
        try {
            statement.executeBatch();
        } catch (SQLException | RuntimeException e) {
            throw new TableFailure("the target database rejected rows " + firstRow + " to " + lastRow + ": " + describe(e));
        }
    }

    private void bindRow(ResultSet sourceRows, PreparedStatement statement,
                         List<ColumnConverter> columnConverters, List<Integer> sourcePositions) {
        for (int position = 0; position < columnConverters.size(); position++) {
            ColumnConverter converter = columnConverters.get(position);
            int sourcePosition = sourcePositions.get(position);
            try {
                converter.apply(sourceRows, sourcePosition, statement, position + 1);
            } catch (SQLException | RuntimeException e) {
                throw new TableFailure(valueProblem(converter, sourceRows, sourcePosition, e));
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
                results.add(TableTransferResult.failed(sourceTable.getName(),
                        "no single table with this name in the target model"));
                continue;
            }
            pairs.add(new TablePair(sourceTable, sameName.get(0)));
        }
        return pairs;
    }

    /** The pairs in the order of their target tables: referenced tables before the tables that reference them. */
    static List<TablePair> inOrder(List<TablePair> pairs, TableOrder order) {
        List<TablePair> ordered = new ArrayList<>();
        for (Table table : order.getTables()) {
            for (TablePair pair : pairs) {
                if (pair.targetTable == table) {
                    ordered.add(pair);
                }
            }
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

    private static String insertStatement(TransferDialect dialect, TargetTable table,
                                          List<ColumnConverter> columnConverters, String quote) {
        String columns = columnConverters.stream()
                .map(converter -> quoted(converter.getTargetColumn().getName(), quote))
                .collect(Collectors.joining(", "));
        String parameters = columnConverters.stream().map(converter -> "?").collect(Collectors.joining(", "));
        return dialect.insertStatement(table, columns, parameters);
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

    private void report(TableTransferResult result) {
        options.getListener().tableFinished(result);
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
        message = message.replaceAll("\\s+", " ").trim();
        if (exception instanceof SQLException) {
            SQLException next = ((SQLException) exception).getNextException();
            if (next != null && next.getMessage() != null && !message.contains(next.getMessage())) {
                // The first message of a failed batch repeats the whole statement; the reason is in
                // the next one. Keep room for it, or a wide table cuts the reason off.
                String reason = next.getMessage().replaceAll("\\s+", " ").trim();
                message = shorten(message, MAX_MESSAGE_LENGTH / 2) + " | " + reason;
            }
        }
        return shorten(message, MAX_MESSAGE_LENGTH);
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
