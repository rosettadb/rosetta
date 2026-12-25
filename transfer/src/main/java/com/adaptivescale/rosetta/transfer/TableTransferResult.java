package com.adaptivescale.rosetta.transfer;

/**
 * What happened to one table during a transfer.
 */
public final class TableTransferResult {

    public enum Status {
        COPIED,
        SKIPPED,
        FAILED
    }

    private final String tableName;
    private final Status status;
    private final long rows;
    private final String message;

    private TableTransferResult(String tableName, Status status, long rows, String message) {
        this.tableName = tableName;
        this.status = status;
        this.rows = rows;
        this.message = message;
    }

    public static TableTransferResult copied(String tableName, long rows) {
        return new TableTransferResult(tableName, Status.COPIED, rows, null);
    }

    public static TableTransferResult skipped(String tableName, String reason) {
        return new TableTransferResult(tableName, Status.SKIPPED, 0, reason);
    }

    public static TableTransferResult failed(String tableName, String reason) {
        return new TableTransferResult(tableName, Status.FAILED, 0, reason);
    }

    public String getTableName() {
        return tableName;
    }

    public Status getStatus() {
        return status;
    }

    /** Rows written to the target. Zero unless the table was copied. */
    public long getRows() {
        return rows;
    }

    /** Why the table was skipped or failed; null for a copied table. */
    public String getMessage() {
        return message;
    }
}
