package com.fashion.common.messaging.envelope;

import java.time.Instant;
import java.util.UUID;

public record MessageEnvelope<T>(
        UUID messageId,
        String correlationId,
        String type,
        int schemaVersion,
        Instant occurredAt,
        T payload
) {
    public static final int DEFAULT_SCHEMA_VERSION = 1;

    public static <T> MessageEnvelope<T> of(String correlationId, String type, T payload) {
        return new MessageEnvelope<>(
                UUID.randomUUID(),
                correlationId,
                type,
                DEFAULT_SCHEMA_VERSION,
                Instant.now(),
                payload
        );
    }

    public static <T> MessageEnvelope<T> of(String correlationId, String type, int schemaVersion, T payload) {
        return new MessageEnvelope<>(
                UUID.randomUUID(),
                correlationId,
                type,
                schemaVersion,
                Instant.now(),
                payload
        );
    }
}
