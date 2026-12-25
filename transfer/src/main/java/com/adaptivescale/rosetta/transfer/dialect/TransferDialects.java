package com.adaptivescale.rosetta.transfer.dialect;

import com.adaptivescale.rosetta.common.helpers.ModuleLoader;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;

import java.util.Optional;

/** Finds the dialect for a database type; the default one when the database has none of its own. */
public final class TransferDialects {

    private TransferDialects() {
    }

    public static TransferDialect forDatabase(String databaseType) {
        if (databaseType == null) {
            return new DefaultTransferDialect();
        }
        Optional<Class<?>> dialect = ModuleLoader.loadModuleByAnnotationClassValues(
                TransferDialects.class.getPackageName(), RosettaModuleTypes.TRANSFER_DIALECT, databaseType);
        if (dialect.isEmpty()) {
            return new DefaultTransferDialect();
        }
        try {
            return (TransferDialect) dialect.get().getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new IllegalStateException("The transfer dialect " + dialect.get().getName()
                    + " must implement TransferDialect and have a constructor without arguments.", e);
        }
    }
}
