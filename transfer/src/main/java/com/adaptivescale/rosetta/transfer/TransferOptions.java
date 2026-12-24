package com.adaptivescale.rosetta.transfer;

/**
 * Settings of a transfer run.
 */
public class TransferOptions {

    public static final int DEFAULT_BATCH_SIZE = 1000;

    private int batchSize = DEFAULT_BATCH_SIZE;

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
}
