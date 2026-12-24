package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.TransactionPort;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.function.Supplier;

@Component
class TransactionAdapter implements TransactionPort {
    private final TransactionTemplate template;

    TransactionAdapter(PlatformTransactionManager transactionManager) {
        this.template = new TransactionTemplate(transactionManager);
    }

    @Override
    public <T extends @Nullable Object> T inTransaction(Supplier<T> work) {
        return template.execute(status -> work.get());
    }
}
