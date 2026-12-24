package com.retail.oms.infrastructure.messaging;

import com.retail.oms.application.port.in.ConfirmShipmentUseCase;
import com.retail.oms.application.port.in.ConfirmShipmentUseCase.ShipmentCommand;
import com.retail.oms.application.port.in.HandleShortPickUseCase;
import com.retail.oms.application.port.in.HandleShortPickUseCase.ShortPickCommand;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class FulfillmentEventsListener {
    private final HandleShortPickUseCase handleShortPick;
    private final ConfirmShipmentUseCase confirmShipment;
    private final JsonMapper json;
    private final DeadLetterRecorder deadLetters;

    FulfillmentEventsListener(HandleShortPickUseCase handleShortPick, ConfirmShipmentUseCase confirmShipment,
                              JsonMapper json, DeadLetterRecorder deadLetters) {
        this.handleShortPick = handleShortPick;
        this.confirmShipment = confirmShipment;
        this.json = json;
        this.deadLetters = deadLetters;
    }

    /** Other event types on the topic belong to other consumers and are ignored. */
    @NonBlockingRetry
    @KafkaListener(id = "oms-fulfillment", topics = "${oms.kafka.topics.fulfillment}")
    void on(String message) {
        IncomingEvent event = IncomingEvent.parse(json, message);
        switch (event.type()) {
            case "ShortPickReported" -> handleShortPick.handle(new ShortPickCommand(event.metadata(),
                    event.text("orderId"), event.sku(), event.quantity(), event.centerId()));
            case "ShipmentConfirmed" -> confirmShipment.confirmShipment(new ShipmentCommand(event.metadata(),
                    event.text("orderId"), event.sku(), event.centerId(), event.quantity(),
                    event.number("sourceVersion")));
            default -> { }
        }
    }

    @DltHandler
    void onDeadLetter(ConsumerRecord<String, String> record) {
        deadLetters.record(record);
    }

}
