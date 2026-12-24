package com.retail.oms.infrastructure.web;

import com.retail.oms.application.port.in.CancelReservationUseCase;
import com.retail.oms.application.port.in.CreateReservationUseCase;
import com.retail.oms.application.port.in.GetReservationUseCase;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.ReservationGroupId;
import com.retail.oms.domain.model.Sku;
import com.retail.oms.infrastructure.web.ReservationDtos.CreateRequest;
import com.retail.oms.infrastructure.web.ReservationDtos.ReservationResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/reservations")
class ReservationController {
    private static final String IDEMPOTENCY_KEY = "Idempotency-Key";

    private final CreateReservationUseCase createReservation;
    private final GetReservationUseCase getReservation;
    private final CancelReservationUseCase cancelReservation;

    ReservationController(CreateReservationUseCase createReservation, GetReservationUseCase getReservation,
                          CancelReservationUseCase cancelReservation) {
        this.createReservation = createReservation;
        this.getReservation = getReservation;
        this.cancelReservation = cancelReservation;
    }

    /** 201 for a new reservation, 200 when an identical request is repeated. */
    @PostMapping
    ResponseEntity<ReservationResponse> create(
            @RequestHeader(IDEMPOTENCY_KEY) @NotBlank @Size(max = 200) String idempotencyKey,
            @RequestAttribute(CorrelationIdFilter.ATTRIBUTE) String correlationId,
            @Valid @RequestBody CreateRequest request) {
        var lines = request.items().stream()
                .map(i -> new CreateReservationUseCase.Line(new Sku(i.sku()), new Quantity(i.quantity()))).toList();
        var destination = new Destination(request.destination().country(), request.destination().postalCode());
        var result = createReservation.create(new CreateReservationUseCase.Command(idempotencyKey, request.orderId(),
                request.cartId(), lines, destination, correlationId));
        var body = ReservationResponse.of(result.group());
        return result.replayed() ? ResponseEntity.ok(body)
                : ResponseEntity.created(URI.create("/api/v1/reservations/" + body.reservationId())).body(body);
    }

    @GetMapping("/{reservationId}")
    ReservationResponse get(@PathVariable UUID reservationId) {
        return ReservationResponse.of(getReservation.get(new ReservationGroupId(reservationId)));
    }

    @PostMapping("/{reservationId}/cancel")
    ReservationResponse cancel(
            @PathVariable UUID reservationId,
            @RequestHeader(IDEMPOTENCY_KEY) @NotBlank @Size(max = 200) String idempotencyKey,
            @RequestAttribute(CorrelationIdFilter.ATTRIBUTE) String correlationId) {
        return ReservationResponse.of(cancelReservation.cancel(new CancelReservationUseCase.Command(
                new ReservationGroupId(reservationId), idempotencyKey, correlationId)));
    }
}
