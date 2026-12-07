package io.github.alitalhacoban.orderfulfillment.common.events;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record MessageMetadata(UUID messageId, UUID correlationId, String eventType, Instant occurredAt) {

    public MessageMetadata {
        Objects.requireNonNull(messageId, "messageId must not be null");
        Objects.requireNonNull(correlationId, "correlationId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (eventType.isBlank()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
    }

    public static MessageMetadata create(UUID correlationId, String eventType, Clock clock) {
        return new MessageMetadata(UUID.randomUUID(), correlationId, eventType, Instant.now(clock));
    }
}
