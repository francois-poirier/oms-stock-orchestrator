package com.retail.oms.infrastructure.messaging;

import com.retail.oms.application.port.in.UpdateInventoryUseCase;
import com.retail.oms.application.port.in.UpdateInventoryUseCase.Adjust;
import com.retail.oms.application.port.in.UpdateInventoryUseCase.SetPhysicalStock;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class InventoryEventsListener {
    private final UpdateInventoryUseCase updateInventory;
    private final JsonMapper json;
    private final DeadLetterRecorder deadLetters;

    InventoryEventsListener(UpdateInventoryUseCase updateInventory, JsonMapper json, DeadLetterRecorder deadLetters) {
        this.updateInventory = updateInventory;
        this.json = json;
        this.deadLetters = deadLetters;
    }

    /** Other event types on the topic belong to other consumers and are ignored. */
    @NonBlockingRetry
    @KafkaListener(id = "oms-inventory", topics = "${oms.kafka.topics.inventory-source}")
    void on(String message) {
        IncomingEvent event = IncomingEvent.parse(json, message);
        switch (event.type()) {
            case "PhysicalStockUpdated" -> updateInventory.setPhysicalStock(new SetPhysicalStock(event.metadata(),
                    event.sku(), event.centerId(), event.number("physicalQuantity"),
                    event.optionalNumber("safetyStock"), event.number("sourceVersion")));
            case "InventoryAdjusted" -> updateInventory.adjust(new Adjust(event.metadata(), event.sku(),
                    event.centerId(), event.number("delta"), event.flag("releaseQuarantine"),
                    event.number("sourceVersion")));
            default -> { }
        }
    }

    @DltHandler
    void onDeadLetter(ConsumerRecord<String, String> record) {
        deadLetters.record(record);
    }

}
