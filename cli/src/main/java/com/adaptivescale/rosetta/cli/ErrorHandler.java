package com.adaptivescale.rosetta.cli;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;

import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;

/**
 * Turns any exception thrown by a command into a short, readable message.
 * The full stack trace is printed only when the command runs with --verbose.
 */
public class ErrorHandler implements CommandLine.IExecutionExceptionHandler {

    private static final Logger ROOT_LOGGER = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
    private static final String NO_DRIVER_MESSAGE = "No suitable driver";

    @Override
    public int handleExecutionException(Exception exception, CommandLine commandLine,
                                        CommandLine.ParseResult parseResult) {
        PrintWriter err = commandLine.getErr();
        CommandLine.Help.ColorScheme colors = commandLine.getColorScheme();

        List<String> messages = collectMessages(exception);
        err.println(colors.errorText("Error: " + messages.get(0)));
        messages.stream().skip(1).forEach(message -> err.println("Caused by: " + message));

        if (messages.stream().anyMatch(message -> message.contains(NO_DRIVER_MESSAGE))) {
            err.println("Hint: no JDBC driver is installed for this connection URL."
                    + " Run 'rosetta drivers --list' to see the drivers that can be downloaded.");
        }
        if (hasLibraryClash(exception)) {
            err.println("Hint: a JDBC driver could not find one of its own parts. Each jar and each subfolder"
                    + " in the drivers folder is loaded as one driver: a driver made of several jars must have"
                    + " all of them together in one subfolder ('rosetta drivers --show' lists what is there).");
        }

        if (ROOT_LOGGER.isDebugEnabled()) {
            exception.printStackTrace(err);
        } else {
            err.println("Run the command again with --verbose to see the full error details.");
        }
        err.flush();

        return commandLine.getCommandSpec().exitCodeOnExecutionException();
    }

    /**
     * Collects the distinct messages along the cause chain, outermost first.
     * Wrappers that only repeat their cause (new RuntimeException(cause)) are skipped.
     */
    static List<String> collectMessages(Throwable throwable) {
        List<String> messages = new ArrayList<>();
        Throwable current = throwable;
        // The chain is bounded to guard against exceptions that reference each other.
        int remaining = 20;
        while (current != null && remaining-- > 0) {
            String message = ownMessage(current);
            if (message != null && !messages.contains(message)) {
                messages.add(message);
            }
            current = current.getCause() == current ? null : current.getCause();
        }
        if (messages.isEmpty()) {
            messages.add("Unexpected error (" + throwable.getClass().getSimpleName() + ")");
        }
        return messages;
    }

    /** True when a class or method was missing or mismatched at run time somewhere in the cause chain. */
    static boolean hasLibraryClash(Throwable throwable) {
        Throwable current = throwable;
        int remaining = 20;
        while (current != null && remaining-- > 0) {
            if (current instanceof LinkageError || current instanceof ClassNotFoundException) {
                return true;
            }
            current = current.getCause() == current ? null : current.getCause();
        }
        return false;
    }

    private static String ownMessage(Throwable throwable) {
        String message = throwable.getMessage();
        if (message == null || message.isBlank()) {
            return null;
        }
        if (throwable instanceof CommandLine.ExecutionException && throwable.getCause() != null) {
            // picocli's own wrapper; its text only names the Java method that was running.
            return null;
        }
        if (throwable instanceof LinkageError) {
            // The bare message is just a class or method signature; say what kind of problem it is.
            return throwable.getClass().getSimpleName() + ": " + message.trim();
        }
        Throwable cause = throwable.getCause();
        if (cause != null && message.equals(cause.toString())) {
            return null;
        }
        return message.trim();
    }
}
