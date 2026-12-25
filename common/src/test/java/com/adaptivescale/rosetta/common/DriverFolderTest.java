package com.adaptivescale.rosetta.common;

import com.adaptivescale.rosetta.common.models.input.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Driver;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Uses the H2 jar of the test classpath as "a driver somebody dropped into the folder".
 * The groups get the platform class loader as parent, so H2 is really loaded from the folder
 * and not from the test classpath.
 */
class DriverFolderTest {

    private static final String H2_URL = "jdbc:h2:mem:driverfolder";

    @TempDir
    Path folder;

    private ClassLoader threadLoaderBefore;

    @BeforeEach
    void rememberThreadLoader() {
        threadLoaderBefore = Thread.currentThread().getContextClassLoader();
    }

    @AfterEach
    void restore() {
        DriverFolder.reset();
        Thread.currentThread().setContextClassLoader(threadLoaderBefore);
    }

    @Test
    void aJarInTheFolderIsADriver() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());

        Driver driver = DriverFolder.current().findDriver(H2_URL);

        assertNotNull(driver);
        assertEquals("org.h2.Driver", driver.getClass().getName());
        assertNotSame(org.h2.Driver.class, driver.getClass(), "the driver must come from the folder, not from the classpath");
        assertEquals(1, selectOne(driver));
    }

    @Test
    void aSubfolderIsOneDriver() throws Exception {
        Path subfolder = Files.createDirectories(folder.resolve("h2-driver").resolve("lib"));
        Files.copy(h2Jar(), subfolder.resolve("h2.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());

        Driver driver = DriverFolder.current().findDriver(H2_URL);

        assertNotNull(driver);
        assertEquals(List.of("h2-driver"), DriverFolder.current().groupNames());
        assertEquals(1, selectOne(driver));
    }

    @Test
    void driversAreLoadedSeparatelyFromEachOther() throws Exception {
        Files.copy(h2Jar(), folder.resolve("a-h2.jar"));
        Files.copy(h2Jar(), Files.createDirectories(folder.resolve("b-h2")).resolve("h2.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());

        List<ClassLoader> loaders = DriverFolder.current().classLoaders();
        assertEquals(2, loaders.size());
        Class<?> first = loaders.get(0).loadClass("org.h2.Driver");
        Class<?> second = loaders.get(1).loadClass("org.h2.Driver");
        assertNotSame(first, second);

        // Both accept the URL; the newest one by name is used.
        Driver driver = DriverFolder.current().findDriver(H2_URL);
        assertSame(second, driver.getClass());
    }

    @Test
    void twoVersionsOfADriverTheNewestIsUsed() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2-1.5.6.0.jar"));
        Files.copy(h2Jar(), folder.resolve("h2-2.0.1.0.jar"));
        Files.copy(h2Jar(), folder.resolve("h2-1.10.0.0.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());
        List<ClassLoader> loaders = DriverFolder.current().classLoaders();
        // Groups are in file-name order: 1.10.0.0, 1.5.6.0, 2.0.1.0.
        assertEquals(List.of("h2-1.10.0.0.jar", "h2-1.5.6.0.jar", "h2-2.0.1.0.jar"), DriverFolder.current().groupNames());

        Driver driver = DriverFolder.current().findDriver(H2_URL);

        assertSame(loaders.get(2).loadClass("org.h2.Driver"), driver.getClass());
    }

    @Test
    void aConnectionCanNameTheDriverItWants() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2-1.5.6.0.jar"));
        Files.copy(h2Jar(), folder.resolve("h2-2.0.1.0.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());
        List<ClassLoader> loaders = DriverFolder.current().classLoaders();
        Connection connection = new Connection();
        connection.setUrl(H2_URL);
        connection.setDriver("H2-1");

        Driver driver = new DriverManagerDriverProvider().getDriver(connection);

        assertSame(loaders.get(0).loadClass("org.h2.Driver"), driver.getClass());
        assertEquals(1, selectOne(driver));
    }

    @Test
    void aNamedDriverThatIsNotThereIsAnError() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2-2.0.1.0.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> DriverFolder.current().findDriver(H2_URL, "h2-1"));

        assertTrue(error.getMessage().contains("No JDBC driver named 'h2-1'"), error.getMessage());
        assertTrue(error.getMessage().contains("h2-2.0.1.0.jar"), error.getMessage());
    }

    @Test
    void driverNamesAreComparedAsVersions() {
        assertTrue(DriverFolder.compareNames("duckdb_jdbc-2.0.1.0.jar", "duckdb_jdbc-1.5.6.0.jar") > 0);
        assertTrue(DriverFolder.compareNames("driver-10.jar", "driver-9.jar") > 0);
        assertTrue(DriverFolder.compareNames("driver-1.2", "driver-1.2.1") < 0);
        assertEquals(0, DriverFolder.compareNames("H2.jar", "h2.jar"));
    }

    @Test
    void theThreadClassLoaderSeesTheDriverInUse() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2.jar"));
        // No parent that knows H2: the thread's loader can only find it through the folder.
        Thread.currentThread().setContextClassLoader(ClassLoader.getPlatformClassLoader());
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());

        Driver driver = DriverFolder.current().findDriver(H2_URL);

        ClassLoader threadLoader = Thread.currentThread().getContextClassLoader();
        assertSame(driver.getClass(), threadLoader.loadClass("org.h2.Driver"));
        assertNotNull(threadLoader.getResource("org/h2/Driver.class"));
    }

    @Test
    void nothingMatchesWhenNoDriverAcceptsTheUrl() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2.jar"));
        Files.writeString(folder.resolve("notes.txt"), "not a jar");
        Files.createDirectories(folder.resolve("empty"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());

        assertNull(DriverFolder.current().findDriver("jdbc:unknown://localhost/db"));
        assertEquals(List.of("h2.jar"), DriverFolder.current().groupNames());
    }

    @Test
    void aMissingFolderHasNoDrivers() {
        DriverFolder.use(folder.resolve("does-not-exist"));

        assertNull(DriverFolder.current().findDriver(H2_URL));
        assertTrue(DriverFolder.current().groupNames().isEmpty());
    }

    @Test
    void theProviderFallsBackToTheClasspathDriver() throws Exception {
        // An empty folder: the driver on the application classpath is used, as without a folder.
        DriverFolder.use(folder);
        Connection connection = new Connection();
        connection.setUrl(H2_URL);

        Driver driver = new DriverManagerDriverProvider().getDriver(connection);

        assertSame(org.h2.Driver.class, driver.getClass());
    }

    @Test
    void theProviderTakesTheDriverFromTheFolder() throws Exception {
        Files.copy(h2Jar(), folder.resolve("h2.jar"));
        DriverFolder.use(folder, ClassLoader.getPlatformClassLoader());
        Connection connection = new Connection();
        connection.setUrl(H2_URL);

        Driver driver = new DriverManagerDriverProvider().getDriver(connection);

        assertNotSame(org.h2.Driver.class, driver.getClass());
        assertEquals("org.h2.Driver", driver.getClass().getName());
    }

    private static int selectOne(Driver driver) throws Exception {
        try (java.sql.Connection connection = driver.connect(H2_URL, new Properties());
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT 1")) {
            assertTrue(result.next());
            return result.getInt(1);
        }
    }

    private static Path h2Jar() throws Exception {
        return Paths.get(org.h2.Driver.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    }
}
