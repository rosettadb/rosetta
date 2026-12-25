package com.adaptivescale.rosetta.cli;

import com.adaptivescale.rosetta.cli.helpers.DriverHelper;
import com.adaptivescale.rosetta.common.DriverFolder;
import picocli.CommandLine;

import java.nio.file.Path;

public class Main {

    static {
        // The CLI's logging configuration (rosetta-logback.xml) is set up by LogbackConfigurator.
        // Nothing about logging is passed through system properties, except the one line below:
        // system properties are visible to the JDBC drivers too.
        // Some drivers carry a private copy of the logging API that has no output of its own;
        // without this each of them prints a few lines about that on every command.
        setIfAbsent("slf4j.internal.verbosity", "ERROR");
        // Several drivers report their start-up details, retries and probes through Java's own
        // logging. Real failures reach the user as errors, so that channel stays silent unless
        // the user asks for verbose output (see Cli.setVerbose).
        java.util.logging.Logger.getLogger("").setLevel(java.util.logging.Level.OFF);

        // JDBC drivers are loaded from the drivers folder, each driver on its own (see DriverFolder).
        Path driversDirectory = DriverHelper.findDriverDirectory();
        if (driversDirectory != null) {
            DriverFolder.use(driversDirectory);
        }
    }

    public static void main(String... args) {
        int exitCode = new CommandLine(new Cli())
                .setExecutionExceptionHandler(new ErrorHandler())
                .execute(args);
        System.exit(exitCode);
    }

    private static void setIfAbsent(String property, String value) {
        if (System.getProperty(property) == null) {
            System.setProperty(property, value);
        }
    }
}
