package com.adaptivescale.rosetta.common.helpers;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Orders tables by their foreign keys: a table that is referenced comes before the tables
 * that reference it. Used where the order matters, for example when tables are created with
 * their foreign keys inside, or when they are filled with data.
 *
 * Tables that reference each other in a circle cannot be ordered. They are placed last, in
 * the order they were given, and reported through {@link #getUnordered()}.
 * A table that references itself is ordered like any other; see {@link #referencesItself(Table)}.
 */
public final class TableOrder {

    private final List<Table> ordered = new ArrayList<>();
    private final List<Table> unordered = new ArrayList<>();

    private TableOrder() {
    }

    public static TableOrder of(Collection<Table> tables) {
        TableOrder result = new TableOrder();
        Set<String> known = new HashSet<>();
        for (Table table : tables) {
            known.add(key(table.getName()));
        }
        Map<Table, Set<String>> parentsByTable = new LinkedHashMap<>();
        for (Table table : tables) {
            Set<String> parents = new HashSet<>();
            for (ForeignKey foreignKey : foreignKeysOf(table)) {
                String parent = key(foreignKey.getPrimaryTableName());
                if (!parent.equals(key(table.getName())) && known.contains(parent)) {
                    parents.add(parent);
                }
            }
            parentsByTable.put(table, parents);
        }

        Set<String> placed = new HashSet<>();
        // Each pass places at least one table or ends the loop, so it runs at most once per table.
        boolean progressed = true;
        while (result.ordered.size() < parentsByTable.size() && progressed) {
            progressed = false;
            for (Map.Entry<Table, Set<String>> entry : parentsByTable.entrySet()) {
                Table table = entry.getKey();
                if (!result.ordered.contains(table) && placed.containsAll(entry.getValue())) {
                    result.ordered.add(table);
                    placed.add(key(table.getName()));
                    progressed = true;
                }
            }
        }
        for (Table table : parentsByTable.keySet()) {
            if (!result.ordered.contains(table)) {
                result.unordered.add(table);
            }
        }
        return result;
    }

    /** All tables: the ordered ones first, then the ones that reference each other in a circle. */
    public List<Table> getTables() {
        List<Table> all = new ArrayList<>(ordered);
        all.addAll(unordered);
        return all;
    }

    /** The tables that reference each other in a circle and therefore have no valid order. */
    public List<Table> getUnordered() {
        return unordered;
    }

    /** True when one of the table's foreign keys points at the table itself. */
    public static boolean referencesItself(Table table) {
        for (ForeignKey foreignKey : foreignKeysOf(table)) {
            if (key(foreignKey.getPrimaryTableName()).equals(key(table.getName()))) {
                return true;
            }
        }
        return false;
    }

    /** Every foreign key declared on the columns of a table. */
    public static List<ForeignKey> foreignKeysOf(Table table) {
        List<ForeignKey> foreignKeys = new ArrayList<>();
        if (table.getColumns() == null) {
            return foreignKeys;
        }
        for (Column column : table.getColumns()) {
            if (column.getForeignKeys() != null) {
                foreignKeys.addAll(column.getForeignKeys());
            }
        }
        return foreignKeys;
    }

    private static String key(String name) {
        return name == null ? "" : name.toLowerCase(Locale.ROOT);
    }
}
