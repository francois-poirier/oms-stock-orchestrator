package com.retail.oms.application.port.out;

import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroupId;
import com.retail.oms.domain.model.ReservationId;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/** The {@code lock*} methods hold row locks until the surrounding transaction ends. */
public interface ReservationRepositoryPort {

    void insert(Reservation reservation);

    /** Persists a state transition, failing if the row changed since it was read. */
    void update(Reservation reservation);

    Optional<Reservation> findById(ReservationId id);

    List<Reservation> findByGroup(ReservationGroupId groupId);

    List<Reservation> lockByGroup(ReservationGroupId groupId);

    List<Reservation> lockByOrder(String orderId);

    /** Ids of up to {@code limit} SOFT reservations past their deadline, oldest first, by database time. */
    List<ExpiredReservation> findExpired(int limit);

    /** Like {@link #findExpired}, for HARD reservations unchanged for longer than {@code age}. */
    List<ExpiredReservation> findStaleHard(Duration age, int limit);

    record ExpiredReservation(ReservationId id, ReservationGroupId groupId) {
    }
}
