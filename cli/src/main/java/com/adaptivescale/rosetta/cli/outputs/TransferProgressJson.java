package com.adaptivescale.rosetta.cli.outputs;

import com.adaptivescale.rosetta.transfer.TableTransferResult;
import com.adaptivescale.rosetta.transfer.TransferListener;
import com.adaptivescale.rosetta.transfer.TransferResult;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.PrintStream;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Writes the progress of a transfer as one JSON object per line ('transfer --progress-json'),
 * for a program that shows it: the tables that will be copied, and per table its start, the
 * count of its rows, the rows written after every batch, and how it ended.
 *
 * Every line has an "event" field. The ordinary messages of the command are still printed
 * between these lines; a reader takes the lines that are a JSON object with an "event".
 */
public class TransferProgressJson implements TransferListener {

    private final ObjectMapper mapper = new ObjectMapper();
    private final PrintStream out;
    private final String source;
    private final String target;
    private final Map<String, Long> totals = new HashMap<>();

    public TransferProgressJson(PrintStream out, String source, String target) {
        this.out = out;
        this.source = source;
        this.target = target;
    }

    @Override
    public void planned(List<String> tables) {
        Map<String, Object> event = event("transfer.plan");
        event.put("source", source);
        event.put("target", target);
        event.put("tables", tables);
        write(event);
    }

    @Override
    public void tableStarted(String table) {
        write(tableEvent("table.start", table));
    }

    @Override
    public void countingRows(String table) {
        write(tableEvent("table.count.start", table));
    }

    @Override
    public void rowsCounted(String table, long total) {
        if (total >= 0) {
            totals.put(table, total);
        }
        Map<String, Object> event = tableEvent("table.count", table);
        event.put("total", total >= 0 ? total : null);
        write(event);
    }

    @Override
    public void rowsCopied(String table, long rows) {
        Map<String, Object> event = tableEvent("table.rows", table);
        event.put("rows", rows);
        event.put("total", totals.get(table));
        write(event);
    }

    @Override
    public void tableFinished(TableTransferResult result) {
        Map<String, Object> event = tableEvent("table.end", result.getTableName());
        event.put("status", result.getStatus().name().toLowerCase(Locale.ROOT));
        event.put("rows", result.getRows());
        event.put("message", result.getMessage());
        write(event);
    }

    /** The last line of a run: the totals of the whole transfer. */
    public void finished(TransferResult result) {
        Map<String, Object> event = event("transfer.end");
        event.put("copied", result.count(TableTransferResult.Status.COPIED));
        event.put("skipped", result.count(TableTransferResult.Status.SKIPPED));
        event.put("failed", result.count(TableTransferResult.Status.FAILED));
        event.put("rows", result.getTotalRows());
        write(event);
    }

    private static Map<String, Object> event(String name) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("event", name);
        return event;
    }

    private static Map<String, Object> tableEvent(String name, String table) {
        Map<String, Object> event = event(name);
        event.put("table", table);
        return event;
    }

    private void write(Map<String, Object> event) {
        try {
            out.println(mapper.writeValueAsString(event));
            out.flush();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("A progress line could not be written.", e);
        }
    }
}
