package com.adaptivescale.rosetta.cli;

import com.adaptivescale.rosetta.cli.helpers.DriverHelper;
import com.adaptivescale.rosetta.cli.services.CapabilitiesService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What 'rosetta capabilities' says is read from the build itself; these are the facts
 * programs that drive rosetta rely on.
 */
class CapabilitiesServiceTest {

    private final Map<String, Object> capabilities = CapabilitiesService.describe("9.9.9",
            List.of("extract", "apply", "transfer", "capabilities"),
            DriverHelper.getDrivers(Path.of("drivers.yaml")));

    @Test
    void saysWhichBuildItIsAndWhatItsOptionsAre() {
        assertEquals(1, capabilities.get("schemaVersion"));
        assertEquals("9.9.9", capabilities.get("version"));
        assertTrue(((java.util.Collection<?>) capabilities.get("commands")).contains("transfer"));
        Map<?, ?> features = (Map<?, ?>) capabilities.get("features");
        assertEquals(Boolean.TRUE, features.get("transfer"));
        assertEquals(Boolean.TRUE, features.get("transferProgressJson"));
        assertEquals(Boolean.TRUE, features.get("applySafeMode"));
        assertEquals(Boolean.TRUE, features.get("applyDryRun"));
        assertEquals(Boolean.TRUE, features.get("connectionDriver"));
    }

    @Test
    void saysWhatThereIsForEachDatabase() {
        Map<?, ?> postgres = database("postgres");
        assertEquals("dedicated", postgres.get("extract"));
        assertEquals(Boolean.TRUE, postgres.get("apply"));
        assertEquals("dedicated", postgres.get("transferDialect"));
        assertTrue(((List<?>) postgres.get("translatesTo")).contains("duckdb"));
        assertFalse(((List<?>) postgres.get("translatesTo")).contains("postgres"));

        // Databricks can be read but has no DDL of its own: it is no target.
        assertEquals(Boolean.FALSE, database("databricks").get("apply"));
        assertEquals(Boolean.TRUE, database("duckdb").get("apply"));
        assertEquals(Boolean.TRUE, database("sqlite").get("apply"));
        assertEquals("default", database("sqlite").get("transferDialect"));
    }

    @Test
    void listsBothDuckDbDriversSoThatAConnectionCanNameOne() {
        List<?> drivers = (List<?>) database("duckdb").get("drivers");
        assertEquals(2, drivers.size());
        assertEquals("duckdb_jdbc-2.0.1.0.jar", ((Map<?, ?>) drivers.get(0)).get("file"));
        assertEquals("duckdb_jdbc-1.5.6.0.jar", ((Map<?, ?>) drivers.get(1)).get("file"));
        assertEquals(Boolean.TRUE, ((Map<?, ?>) drivers.get(1)).get("bundled"));
    }

    @Test
    void listsTheTransferPairsAndWhichOfThemWereRun() {
        assertEquals(Boolean.TRUE, pair("postgres", "mysql").get("verified"));
        assertEquals(Boolean.TRUE, pair("duckdb", "postgres").get("verified"));
        assertEquals(Boolean.TRUE, pair("sqlite", "duckdb").get("verified"));
        assertEquals(Boolean.FALSE, pair("postgres", "snowflake").get("verified"));
        // The same kind of database on both sides needs no translation, only a target that can be created.
        assertNotNull(pair("duckdb", "duckdb"));
        assertNotNull(pair("oracle", "oracle"));
        // No DDL for Databricks, and no translation out of it.
        assertNull(pair("postgres", "databricks"));
        assertNull(pair("databricks", "postgres"));
    }

    @Test
    void isPlainJson() throws Exception {
        String json = new ObjectMapper().writeValueAsString(capabilities);
        Map<?, ?> read = new ObjectMapper().readValue(json, Map.class);
        assertEquals(capabilities.keySet(), read.keySet());
    }

    private Map<?, ?> database(String type) {
        Map<?, ?> database = (Map<?, ?>) ((Map<?, ?>) capabilities.get("databases")).get(type);
        assertNotNull(database, "no database " + type);
        return database;
    }

    private Map<?, ?> pair(String source, String target) {
        List<?> pairs = (List<?>) ((Map<?, ?>) capabilities.get("transfer")).get("pairs");
        return (Map<?, ?>) pairs.stream()
                .filter(pair -> source.equals(((Map<?, ?>) pair).get("source")) && target.equals(((Map<?, ?>) pair).get("target")))
                .findFirst().orElse(null);
    }
}
