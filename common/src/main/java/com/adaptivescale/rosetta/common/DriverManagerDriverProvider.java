package com.adaptivescale.rosetta.common;

import com.adaptivescale.rosetta.common.models.input.Connection;

import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * Finds the JDBC driver for a connection.
 *
 * When a drivers folder is in use (see {@link DriverFolder}) the driver is taken from there.
 * Otherwise, and for any URL no driver in the folder accepts, the driver comes from the
 * application classpath through java.sql.DriverManager.
 */
public class DriverManagerDriverProvider implements JDBCDriverProvider {
    @Override
    public Driver getDriver(Connection connection) throws SQLException {
        DriverFolder folder = DriverFolder.current();
        if (folder != null) {
            Driver driver = folder.findDriver(connection.getUrl(), connection.getDriver());
            if (driver != null) {
                return driver;
            }
        }
        return DriverManager.getDriver(connection.getUrl());
    }
}
