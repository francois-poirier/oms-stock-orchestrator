package com.retail.oms.application.port.in;

import com.retail.oms.domain.exception.InvalidValueException;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.Sku;
import org.jspecify.annotations.Nullable;

import java.util.Comparator;
import java.util.List;

public interface CreateReservationUseCase {

    /** Reserves every line at one center, or nothing at all (FR-RSV-010 default). */
    Result create(Command command);

    record Command(String idempotencyKey, @Nullable String orderId, @Nullable String cartId, List<Line> lines,
                   Destination destination, String correlationId) {
        public Command {
            if (orderId == null && cartId == null) {
                throw new InvalidValueException("either orderId or cartId is required");
            }
            if (lines.isEmpty()) {
                throw new InvalidValueException("at least one item is required");
            }
            if (lines.stream().map(Line::sku).distinct().count() != lines.size()) {
                throw new InvalidValueException("each SKU may appear only once");
            }
            // A fixed SKU order makes concurrent multi-line checkouts lock stock rows in the same order.
            lines = lines.stream().sorted(Comparator.comparing(Line::sku)).toList();
        }
    }

    record Line(Sku sku, Quantity quantity) {
    }

    record Result(ReservationGroup group, boolean replayed) {
    }
}
