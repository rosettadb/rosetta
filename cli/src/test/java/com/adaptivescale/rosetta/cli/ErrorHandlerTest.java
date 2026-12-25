package com.adaptivescale.rosetta.cli;

import org.junit.jupiter.api.Test;
import picocli.CommandLine;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.SQLException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ErrorHandlerTest {

    @Test
    void wrapperWithoutOwnMessageIsSkipped() {
        SQLException cause = new SQLException("Connection refused");
        List<String> messages = ErrorHandler.collectMessages(new RuntimeException(cause));

        assertEquals(List.of("Connection refused"), messages);
    }

    @Test
    void distinctMessagesAreKeptOutermostFirst() {
        SQLException cause = new SQLException("relation \"actor\" does not exist");
        RuntimeException wrapper = new RuntimeException("Unable to apply changes", cause);

        assertEquals(List.of("Unable to apply changes", "relation \"actor\" does not exist"),
                ErrorHandler.collectMessages(wrapper));
    }

    @Test
    void exceptionWithoutMessageFallsBackToItsType() {
        assertEquals(List.of("Unexpected error (NullPointerException)"),
                ErrorHandler.collectMessages(new NullPointerException()));
    }

    @Test
    void failingCommandPrintsShortErrorWithoutStackTrace() {
        StringWriter errors = new StringWriter();
        CommandLine commandLine = new CommandLine(new Cli())
                .setExecutionExceptionHandler(new ErrorHandler())
                .setErr(new PrintWriter(errors));

        int exitCode = commandLine.execute("--config", "does-not-exist.conf", "validate", "-s", "anything");

        String output = errors.toString();
        assertEquals(1, exitCode);
        assertTrue(output.contains("Error: Config file is required."), output);
        assertTrue(output.contains("--verbose"), output);
        assertFalse(output.contains("\tat "), output);
    }

    @Test
    void libraryClashIsNamedAndGetsAHint() {
        StringWriter errors = new StringWriter();
        CommandLine commandLine = new CommandLine(new Cli()).setErr(new PrintWriter(errors));
        Throwable clash = new NoSuchMethodError("'io.grpc.Builder io.grpc.Builder.set(io.grpc.Config)'");

        new ErrorHandler().handleExecutionException(
                new CommandLine.ExecutionException(commandLine, "Error while calling command (validate)", clash),
                commandLine, null);

        String output = errors.toString();
        assertTrue(output.startsWith("Error: NoSuchMethodError: 'io.grpc.Builder"), output);
        assertFalse(output.contains("Error while calling command"), output);
        assertTrue(output.contains("together in one subfolder"), output);
    }

    @Test
    void missingDriverGetsAHint() {
        StringWriter errors = new StringWriter();
        CommandLine commandLine = new CommandLine(new Cli()).setErr(new PrintWriter(errors));

        new ErrorHandler().handleExecutionException(
                new RuntimeException(new SQLException("No suitable driver")), commandLine, null);

        String output = errors.toString();
        assertTrue(output.contains("Error: No suitable driver"), output);
        assertTrue(output.contains("rosetta drivers --list"), output);
    }
}
