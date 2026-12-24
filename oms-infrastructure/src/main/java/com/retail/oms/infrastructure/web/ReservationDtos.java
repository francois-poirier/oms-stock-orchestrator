package com.retail.oms.infrastructure.web;

import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroup;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;

final class ReservationDtos {
    private ReservationDtos() {
    }

    record CreateRequest(@Nullable @Size(min = 1, max = 100) String cartId,
                         @Nullable @Size(min = 1, max = 100) String orderId,
                         @NotEmpty @Size(max = 100) List<@NotNull @Valid Item> items,
                         @NotNull @Valid DestinationDto destination) {
    }

    record Item(@NotBlank @Size(max = 100) String sku, @NotNull @Positive Long quantity) {
    }

    record DestinationDto(@NotBlank @Size(max = 100) String country, @NotBlank @Size(max = 100) String postalCode) {
    }

    /** Status, center and expiration describe the first active line; items carry their own after re-sourcing. */
    record ReservationResponse(String reservationId, String status, String centerId, @Nullable Instant expiresAt,
                               Instant createdAt, @Nullable String orderId, @Nullable String cartId,
                               List<LineResponse> items) {
        static ReservationResponse of(ReservationGroup group) {
            Reservation main = group.representative();
            return new ReservationResponse(group.id().toString(), main.status().name(), main.centerId().value(),
                    main.expiresAt(), main.createdAt(), main.orderId(), main.cartId(),
                    group.lines().stream().map(LineResponse::of).toList());
        }
    }

    record LineResponse(String lineId, String sku, long quantity, String status, String centerId,
                        @Nullable String replacesLineId) {
        static LineResponse of(Reservation line) {
            var original = line.originalReservationId();
            return new LineResponse(line.id().toString(), line.sku().value(), line.quantity().value(),
                    line.status().name(), line.centerId().value(), original == null ? null : original.toString());
        }
    }
}
