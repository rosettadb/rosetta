package com.adaptivescale.rosetta.transfer.dialect;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

import java.sql.SQLException;
import java.sql.Statement;

/**
 * MySQL as a source: the driver reads a whole table into memory unless it is told to stream.
 * This fetch size is the driver's own switch for reading row by row; nothing has to be set
 * in the connection URL.
 *
 * As a target MySQL needs nothing: it accepts values for AUTO_INCREMENT columns and moves
 * its counter past them by itself.
 */
@RosettaModule(name = "mysql", type = RosettaModuleTypes.TRANSFER_DIALECT)
public class MySqlTransferDialect implements TransferDialect {

    @Override
    public void streamRows(Statement select, int batchSize) throws SQLException {
        select.setFetchSize(Integer.MIN_VALUE);
    }
}
