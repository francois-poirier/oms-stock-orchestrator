package com.retail.oms.infrastructure.messaging;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IncomingEventTest {
    private static final String ID = "7f8c2f0e-3f0b-4a53-9c1c-0d0a5c1a2b3c";
    private final JsonMapper json = new JsonMapper();

    @Test
    void readsAValidEnvelope() {
        var event = IncomingEvent.parse(json, """
                {"eventId":"%s","eventType":"X","eventVersion":1,"correlationId":"c","unknown":true,
                 "payload":{"sku":"A","quantity":3,"centerId":"M","safetyStock":null}}""".formatted(ID));
        assertThat(event.metadata().eventId()).hasToString(ID);
        assertThat(event.metadata().correlationId()).isEqualTo("c");
        assertThat(event.quantity().value()).isEqualTo(3);
        assertThat(event.optionalNumber("safetyStock")).isNull();
        assertThat(event.flag("releaseQuarantine")).isFalse();
        assertThatThrownBy(() -> event.text("orderId")).isInstanceOf(InvalidEventException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "not json", "", "[]",
            "{\"eventType\":\"X\",\"eventVersion\":1,\"payload\":{}}",
            "{\"eventId\":\"nope\",\"eventType\":\"X\",\"eventVersion\":1,\"payload\":{}}",
            "{\"eventId\":\"" + ID + "\",\"eventType\":\"X\",\"eventVersion\":2,\"payload\":{}}",
            "{\"eventId\":\"" + ID + "\",\"eventType\":\"X\",\"eventVersion\":1}"})
    void rejectsMalformedOrUnsupportedEnvelopes(String message) {
        assertThatThrownBy(() -> IncomingEvent.parse(json, message)).isInstanceOf(InvalidEventException.class);
    }
}
