package com.adaptivescale.rosetta.transfer;

import java.util.Collections;
import java.util.List;

/**
 * The outcome of a transfer, one entry per table in the order they were processed.
 */
public final class TransferResult {

    private final List<TableTransferResult> tables;

    public TransferResult(List<TableTransferResult> tables) {
        this.tables = Collections.unmodifiableList(tables);
    }

    public List<TableTransferResult> getTables() {
        return tables;
    }

    public long count(TableTransferResult.Status status) {
        return tables.stream().filter(table -> table.getStatus() == status).count();
    }

    public long getTotalRows() {
        return tables.stream().mapToLong(TableTransferResult::getRows).sum();
    }

    public boolean hasFailures() {
        return count(TableTransferResult.Status.FAILED) > 0;
    }
}
