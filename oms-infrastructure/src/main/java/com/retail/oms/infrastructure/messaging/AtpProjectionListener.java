package com.retail.oms.infrastructure.messaging;

import com.retail.oms.application.port.in.ProjectAvailabilityUseCase;
import com.retail.oms.application.model.AtpEntry;

import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class AtpProjectionListener {
    private final ProjectAvailabilityUseCase projectAvailability;
    private final JsonMapper json;
    private final DeadLetterRecorder deadLetters;

    AtpProjectionListener(ProjectAvailabilityUseCase projectAvailability, JsonMapper json, DeadLetterRecorder deadLetters) {
        this.projectAvailability = projectAvailability;
        this.json = json;
        this.deadLetters = deadLetters;
    }

    /** Other event types on the topic belong to other consumers and are ignored. */
    @NonBlockingRetry
    @KafkaListener(id = "oms-atp-projector", topics = "${oms.kafka.topics.stock}")
    void on(String message) {
        IncomingEvent event = IncomingEvent.parse(json, message);
        if (event.type().equals("AtpChanged")) {
            projectAvailability.project(new AtpEntry(event.sku(), event.centerId(), event.number("atp"),
                    event.number("version"), Instant.parse(event.text("updatedAt"))));
        }
    }

    @DltHandler
    void onDeadLetter(ConsumerRecord<String, String> record) {
        deadLetters.record(record);
    }

}
