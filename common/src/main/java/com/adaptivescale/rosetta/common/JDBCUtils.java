package com.adaptivescale.rosetta.common;

import com.adaptivescale.rosetta.common.models.input.Connection;

import java.util.Locale;
import java.util.Map;
import java.util.Properties;

public class JDBCUtils {
    public static final String USER_PROPERTY_NAME = "user";
    public static final String PASSWORD_PROPERTY_NAME = "password";

    /**
     * Drivers that report usage to their vendor unless told otherwise, by database type:
     * the connection property that controls it and the value that turns it off.
     * Databricks 3.x sends driver telemetry, Google's BigQuery driver sends diagnostic telemetry.
     */
    private static final Map<String, String[]> USAGE_REPORTING_OFF = Map.of(
            "databricks", new String[]{"EnableTelemetry", "0"},
            "bigquery", new String[]{"EnableDiagnosticTelemetry", "0"}
    );

    private JDBCUtils() {
    }

    /**
     * The properties every connection is opened with: the login from the connection
     * configuration, and usage reporting of the driver turned off.
     *
     * Usage reporting is left alone when the connection URL sets the driver's property
     * itself, so it can be turned back on there (for example {@code EnableTelemetry=1}).
     */
    public static Properties setJDBCAuth(Connection connection) {
        Properties properties = new Properties();
        if (connection.getUserName() != null) {
            properties.setProperty(USER_PROPERTY_NAME, connection.getUserName());
        }
        if (connection.getPassword() != null) {
            properties.setProperty(PASSWORD_PROPERTY_NAME, connection.getPassword());
        }
        turnOffUsageReporting(connection, properties);
        return properties;
    }

    private static void turnOffUsageReporting(Connection connection, Properties properties) {
        if (connection.getDbType() == null) {
            return;
        }
        String[] setting = USAGE_REPORTING_OFF.get(connection.getDbType().trim().toLowerCase(Locale.ROOT));
        if (setting == null) {
            return;
        }
        String url = connection.getUrl() == null ? "" : connection.getUrl().toLowerCase(Locale.ROOT);
        if (!url.contains(setting[0].toLowerCase(Locale.ROOT) + "=")) {
            properties.setProperty(setting[0], setting[1]);
        }
    }
}
