package com.adaptivescale.rosetta.ddl.change.comparator;

import com.adaptivescale.rosetta.ddl.change.model.Change;

import java.util.Comparator;

/**
 * Puts what is dropped before everything else and leaves the rest in the order the changes
 * were found in. That order already has referenced tables before the tables that reference
 * them, which is what a database needs whose foreign keys are part of CREATE TABLE.
 */
public class DropsFirstChangeComparator implements Comparator<Change<?>> {

    @Override
    public int compare(Change<?> first, Change<?> second) {
        boolean firstDrops = first.getStatus() == Change.Status.DROP;
        boolean secondDrops = second.getStatus() == Change.Status.DROP;
        if (firstDrops == secondDrops) {
            return 0;
        }
        return firstDrops ? -1 : 1;
    }
}
