package com.adaptivescale.rosetta.cli;

import picocli.CommandLine;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Reads the version that the build wrote into rosetta-version.properties,
 * so the version number is defined in one place only (the root build.gradle).
 */
public class VersionProvider implements CommandLine.IVersionProvider {

    private static final String VERSION_RESOURCE = "/rosetta-version.properties";
    private static final String UNKNOWN_VERSION = "unknown";

    @Override
    public String[] getVersion() {
        return new String[]{readVersion()};
    }

    static String readVersion() {
        try (InputStream stream = VersionProvider.class.getResourceAsStream(VERSION_RESOURCE)) {
            if (stream == null) {
                return UNKNOWN_VERSION;
            }
            Properties properties = new Properties();
            properties.load(stream);
            return properties.getProperty("version", UNKNOWN_VERSION);
        } catch (IOException e) {
            return UNKNOWN_VERSION;
        }
    }
}
