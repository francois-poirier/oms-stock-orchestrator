package com.retail.oms.application.port.out;

import com.retail.oms.domain.model.FulfillmentSaga;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SagaRepositoryPort {

    void insert(FulfillmentSaga saga);

    void update(FulfillmentSaga saga);

    Optional<FulfillmentSaga> find(UUID id);

    Optional<FulfillmentSaga> lock(UUID id);

    /** Pending sagas untouched for at least {@code idle}, oldest first. */
    List<UUID> findPending(Duration idle, int limit);
}
