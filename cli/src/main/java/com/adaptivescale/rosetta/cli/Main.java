package com.adaptivescale.rosetta.cli;

import picocli.CommandLine;

public class Main {

    static {
        // Driver jars in the drivers folder can bring their own logging configuration and
        // logging backends. Pin both to the CLI's own before anything starts logging.
        setIfAbsent("logback.configurationFile", "rosetta-logback.xml");
        setIfAbsent("slf4j.provider", "ch.qos.logback.classic.spi.LogbackServiceProvider");
        setIfAbsent("slf4j.internal.verbosity", "WARN");
        // Several drivers report their start-up details through Java's own logging. Keep that quiet
        // unless the user asks for verbose output (see Cli.setVerbose).
        java.util.logging.Logger.getLogger("").setLevel(java.util.logging.Level.WARNING);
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
