package com.adaptivescale.rosetta.ddl.change.comparator;

import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

/** The order changes are applied in on DuckDB: see {@link DropsFirstChangeComparator}. */
@RosettaModule(
        name = "duckdb",
        type = RosettaModuleTypes.CHANGE_COMPARATOR
)
public class DuckDbChangeComparator extends DropsFirstChangeComparator {
}
