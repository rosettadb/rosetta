package com.adaptivescale.rosetta.transfer;

import com.adaptivescale.rosetta.common.models.Database;

import java.sql.SQLException;

/**
 * Copies table data from a source database to a target database.
 */
public interface Transfer {

    /**
     * Copies every table of the source model into the table with the same name in the target model.
     * The target tables must already exist and be empty.
     *
     * @throws SQLException when one of the two databases cannot be reached at all;
     *                      problems with a single table are reported in the result instead
     */
    TransferResult transfer(Database sourceModel, Database targetModel) throws SQLException;
}
