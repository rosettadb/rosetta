package com.adaptivescale.rosetta.transfer;

import java.util.List;

/**
 * Hears what a transfer is doing while it runs, for a caller that shows progress.
 * Every method does nothing by default; a listener overrides what it needs.
 * The calls come from the thread that runs the transfer, in this order per table:
 * started, counting and counted (only when rows are counted), copied once per batch, finished.
 */
public interface TransferListener {

    /** A listener that ignores everything. */
    TransferListener NONE = new TransferListener() {
    };

    /** The tables that will be copied, in the order they are copied. */
    default void planned(List<String> tables) {
    }

    /** The copy of a table begins. */
    default void tableStarted(String table) {
    }

    /** The rows of the source table are being counted; on a large table this can take a while. */
    default void countingRows(String table) {
    }

    /**
     * The source table was counted.
     *
     * @param total the number of rows, or -1 when the source database could not say
     */
    default void rowsCounted(String table, long total) {
    }

    /**
     * A batch was written to the target.
     * The rows are not final yet: the table is one transaction and is undone as a whole when it fails.
     *
     * @param rows the rows written so far for this table
     */
    default void rowsCopied(String table, long rows) {
    }

    /** A table is done: copied, skipped or failed. Also called for a table that could not be started. */
    default void tableFinished(TableTransferResult result) {
    }
}
