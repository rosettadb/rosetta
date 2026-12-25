package com.adaptivescale.rosetta.common;

import com.adaptivescale.rosetta.common.models.input.Connection;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

class JDBCUtilsTest {

    private static Connection connection(String dbType, String url) {
        Connection connection = new Connection();
        connection.setDbType(dbType);
        connection.setUrl(url);
        return connection;
    }

    @Test
    void loginIsPassedOn() {
        Connection connection = connection("postgres", "jdbc:postgresql://localhost/db");
        connection.setUserName("me");
        connection.setPassword("secret");

        Properties properties = JDBCUtils.setJDBCAuth(connection);

        assertEquals("me", properties.getProperty("user"));
        assertEquals("secret", properties.getProperty("password"));
        assertEquals(2, properties.size());
    }

    @Test
    void databricksUsageReportingIsTurnedOff() {
        Properties properties = JDBCUtils.setJDBCAuth(
                connection("databricks", "jdbc:databricks://host:443/default;httpPath=/sql/1.0/warehouses/x"));

        assertEquals("0", properties.getProperty("EnableTelemetry"));
    }

    @Test
    void bigQueryUsageReportingIsTurnedOff() {
        Properties properties = JDBCUtils.setJDBCAuth(
                connection("BigQuery", "jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;ProjectId=p"));

        assertEquals("0", properties.getProperty("EnableDiagnosticTelemetry"));
    }

    @Test
    void aSettingInTheUrlIsLeftAlone() {
        Properties databricks = JDBCUtils.setJDBCAuth(
                connection("databricks", "jdbc:databricks://host:443/default;enabletelemetry=1"));
        Properties bigQuery = JDBCUtils.setJDBCAuth(
                connection("bigquery", "jdbc:bigquery://host:443;ProjectId=p;EnableDiagnosticTelemetry=1"));

        assertNull(databricks.getProperty("EnableTelemetry"));
        assertNull(bigQuery.getProperty("EnableDiagnosticTelemetry"));
    }

    @Test
    void otherDatabasesGetNothingExtra() {
        assertFalse(JDBCUtils.setJDBCAuth(connection("mysql", "jdbc:mysql://localhost/db")).containsKey("EnableTelemetry"));
        assertEquals(0, JDBCUtils.setJDBCAuth(connection(null, null)).size());
        assertEquals(0, JDBCUtils.setJDBCAuth(connection("somethingNew", "jdbc:new://x")).size());
    }
}
