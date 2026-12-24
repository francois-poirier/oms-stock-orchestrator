package com.retail.oms.infrastructure.contract;

import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** The published schemas in the repository's {@code contracts} directory. */
public final class EventSchemas {
    private static final Path DIRECTORY = Path.of("..", "contracts", "events");
    private static final JsonMapper JSON = new JsonMapper();

    private EventSchemas() {
    }

    public static JsonNode read(String eventType) {
        return JSON.readTree(text(eventType));
    }

    public static List<String> violations(String eventType, String payload) {
        return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12).getSchema(text(eventType))
                .validate(payload, InputFormat.JSON).stream().map(Object::toString).toList();
    }

    private static String text(String eventType) {
        try {
            return Files.readString(DIRECTORY.resolve(eventType + ".v1.json"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
