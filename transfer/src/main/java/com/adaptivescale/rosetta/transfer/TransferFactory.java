package com.adaptivescale.rosetta.transfer;

import com.adaptivescale.rosetta.common.JDBCDriverProvider;
import com.adaptivescale.rosetta.common.models.input.Connection;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;

public class TransferFactory {

    private TransferFactory() {
    }

    /** A transfer with the converters found on the classpath and default settings. */
    public static Transfer transfer(Connection source, Connection target, JDBCDriverProvider driverProvider) {
        return transfer(source, target, driverProvider, ConverterRegistry.load(), new TransferOptions());
    }

    public static Transfer transfer(Connection source, Connection target, JDBCDriverProvider driverProvider,
                                    ConverterRegistry converters, TransferOptions options) {
        return new DefaultTransfer(source, target, driverProvider, converters, options);
    }
}
