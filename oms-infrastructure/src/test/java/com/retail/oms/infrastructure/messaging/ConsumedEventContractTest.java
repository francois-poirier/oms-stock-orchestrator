package com.retail.oms.infrastructure.messaging;

import com.retail.oms.application.port.in.ConfirmReservationUseCase;
import com.retail.oms.application.port.in.ConfirmShipmentUseCase;
import com.retail.oms.application.port.in.HandleShortPickUseCase;
import com.retail.oms.application.port.in.RejectPaymentUseCase;
import com.retail.oms.application.port.in.UpdateInventoryUseCase;
import com.retail.oms.infrastructure.contract.EventSchemas;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The listeners must accept exactly what the schemas in {@code contracts/events} require of the producers. */
class ConsumedEventContractTest {
    private final JsonMapper json = new JsonMapper();
    private final DeadLetterRecorder deadLetters = new DeadLetterRecorder(new SimpleMeterRegistry());
    private final ConfirmReservationUseCase confirm = Mockito.mock();
    private final RejectPaymentUseCase reject = Mockito.mock();
    private final HandleShortPickUseCase shortPick = Mockito.mock();
    private final ConfirmShipmentUseCase shipment = Mockito.mock();
    private final UpdateInventoryUseCase inventory = Mockito.mock();

    private Consumer<String> listenerFor(String type) {
        return switch (type) {
            case "PaymentConfirmed", "PaymentRejected" ->
                    new PaymentEventsListener(confirm, reject, json, deadLetters)::on;
            case "ShortPickReported", "ShipmentConfirmed" ->
                    new FulfillmentEventsListener(shortPick, shipment, json, deadLetters)::on;
            default -> new InventoryEventsListener(inventory, json, deadLetters)::on;
        };
    }

    private static String event(String type, JsonNode payload) {
        return "{\"eventId\":\"%s\",\"eventType\":\"%s\",\"eventVersion\":1,\"payload\":%s}"
                .formatted(UUID.randomUUID(), type, payload);
    }

    private int useCaseCalls() {
        return List.of(confirm, reject, shortPick, shipment, inventory).stream()
                .mapToInt(m -> Mockito.mockingDetails(m).getInvocations().size()).sum();
    }

    @ParameterizedTest
    @ValueSource(strings = {"PaymentConfirmed", "PaymentRejected", "ShortPickReported", "ShipmentConfirmed",
            "PhysicalStockUpdated", "InventoryAdjusted"})
    void schemaAndListenerAgree(String type) {
        JsonNode schema = EventSchemas.read(type);
        var listener = listenerFor(type);
        int examples = 0;
        for (JsonNode example : schema.get("examples")) {
            assertThat(EventSchemas.violations(type, example.toString())).isEmpty();
            listener.accept(event(type, example));
            assertThat(useCaseCalls()).isEqualTo(++examples);
        }
        for (JsonNode required : schema.get("required")) {
            var incomplete = (ObjectNode) schema.get("examples").get(0).deepCopy();
            incomplete.remove(required.stringValue());
            assertThat(EventSchemas.violations(type, incomplete.toString())).isNotEmpty();
            assertThatThrownBy(() -> listener.accept(event(type, incomplete))).isInstanceOf(InvalidEventException.class);
        }
    }
}
