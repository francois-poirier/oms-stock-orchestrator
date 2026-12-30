package com.retail.oms.application.port.out;

import com.retail.oms.domain.model.LatePaymentSaga;
import com.retail.oms.domain.model.ReservationGroupId;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface LatePaymentSagaRepositoryPort {

    void insert(LatePaymentSaga saga);

    void update(LatePaymentSaga saga);

    boolean existsForGroup(ReservationGroupId groupId);

    Optional<LatePaymentSaga> findLatePayment(UUID id);

    Optional<LatePaymentSaga> lockLatePayment(UUID id);

    /** Pending sagas untouched for at least {@code idle}, oldest first. */
    List<UUID> findPendingLatePayments(Duration idle, int limit);
}
