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
import io.github.resilience4j.bulkhead.Bulkhead;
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
    private final Bulkhead admission;

    ReservationController(CreateReservationUseCase createReservation, GetReservationUseCase getReservation,
                          CancelReservationUseCase cancelReservation, Bulkhead reservationBulkhead) {
        this.admission = reservationBulkhead;
        this.createReservation = createReservation;
        this.getReservation = getReservation;
        this.cancelReservation = cancelReservation;
    }

    /** 201 for a new reservation, 200 when an identical request is repeated, 503 when too many are in flight. */
    @PostMapping
    ResponseEntity<ReservationResponse> create(
            @RequestHeader(IDEMPOTENCY_KEY) @NotBlank @Size(max = 200) String idempotencyKey,
            @RequestAttribute(CorrelationIdFilter.ATTRIBUTE) String correlationId,
            @Valid @RequestBody CreateRequest request) {
        var lines = request.items().stream()
                .map(i -> new CreateReservationUseCase.Line(new Sku(i.sku()), new Quantity(i.quantity()))).toList();
        var destination = new Destination(request.destination().country(), request.destination().postalCode());
        var command = new CreateReservationUseCase.Command(idempotencyKey, request.orderId(), request.cartId(), lines,
                destination, correlationId);
        var result = admission.executeSupplier(() -> createReservation.create(command));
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
