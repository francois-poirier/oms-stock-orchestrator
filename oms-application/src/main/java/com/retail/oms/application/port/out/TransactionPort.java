package com.retail.oms.application.port.out;

import org.jspecify.annotations.Nullable;

import java.util.function.Supplier;

public interface TransactionPort {

    /** Runs the work in one local transaction and rolls back on any exception. */
    <T extends @Nullable Object> T inTransaction(Supplier<T> work);
}
