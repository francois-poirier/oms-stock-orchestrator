package com.retail.oms.application.port.in;

import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.ReservationGroupId;

public interface GetReservationUseCase {
    ReservationGroup get(ReservationGroupId id);
}
