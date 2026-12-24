package com.retail.oms.infrastructure.messaging;

import com.retail.oms.application.port.in.ConfirmReservationUseCase;
import com.retail.oms.application.port.in.ConfirmReservationUseCase.PaymentCommand;
import com.retail.oms.application.port.in.RejectPaymentUseCase;
import com.retail.oms.domain.model.ReservationGroupId;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class PaymentEventsListener {
    private final ConfirmReservationUseCase confirmReservation;
    private final RejectPaymentUseCase rejectPayment;
    private final JsonMapper json;
    private final DeadLetterRecorder deadLetters;

    PaymentEventsListener(ConfirmReservationUseCase confirmReservation, RejectPaymentUseCase rejectPayment, JsonMapper json, DeadLetterRecorder deadLetters) {
        this.confirmReservation = confirmReservation;
        this.rejectPayment = rejectPayment;
        this.json = json;
        this.deadLetters = deadLetters;
    }

    /** Other event types on the topic belong to other consumers and are ignored. */
    @NonBlockingRetry
    @KafkaListener(id = "oms-payments", topics = "${oms.kafka.topics.payments}")
    void on(String message) {
        IncomingEvent event = IncomingEvent.parse(json, message);
        switch (event.type()) {
            case "PaymentConfirmed" -> confirmReservation.confirm(command(event));
            case "PaymentRejected" -> rejectPayment.reject(command(event));
            default -> { }
        }
    }

    @DltHandler
    void onDeadLetter(ConsumerRecord<String, String> record) {
        deadLetters.record(record);
    }

    private static PaymentCommand command(IncomingEvent event) {
        var reservationId = event.optionalUuid("reservationId");
        return new PaymentCommand(event.metadata(), event.text("orderId"),
                reservationId == null ? null : new ReservationGroupId(reservationId), event.optionalText("paymentId"));
    }
}
