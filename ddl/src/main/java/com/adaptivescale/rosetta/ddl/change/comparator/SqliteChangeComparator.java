package com.adaptivescale.rosetta.ddl.change.comparator;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

/** The order changes are applied in on SQLite: see {@link DropsFirstChangeComparator}. */
@RosettaModule(
        name = "sqlite",
        type = RosettaModuleTypes.CHANGE_COMPARATOR
)
public class SqliteChangeComparator extends DropsFirstChangeComparator {
}
