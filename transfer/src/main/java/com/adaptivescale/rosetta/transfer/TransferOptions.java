package com.adaptivescale.rosetta.transfer;

/**
 * Settings of a transfer run.
 */
public class TransferOptions {

    public static final int DEFAULT_BATCH_SIZE = 1000;

    private int batchSize = DEFAULT_BATCH_SIZE;
    private TransferListener listener = TransferListener.NONE;
    private boolean countRows = false;

    /** Number of rows read from the source and written to the target at a time. */
    public int getBatchSize() {
        return batchSize;
    }

    public TransferOptions setBatchSize(int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("Batch size must be at least 1.");
        }
        this.batchSize = batchSize;
        return this;
    }

    /** Hears the progress of the run. Never null. */
    public TransferListener getListener() {
        return listener;
    }

    public TransferOptions setListener(TransferListener listener) {
        this.listener = listener == null ? TransferListener.NONE : listener;
        return this;
    }

    /**
     * Whether the rows of each source table are counted before it is copied, so that a listener
     * can show "rows so far of total". Off by default: the count is one more query per table.
     */
    public boolean isCountRows() {
        return countRows;
    }

    public TransferOptions setCountRows(boolean countRows) {
        this.countRows = countRows;
        return this;
    }
}
