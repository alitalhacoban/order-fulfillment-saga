package io.github.alitalhacoban.orderfulfillment.common.events;

import java.util.Objects;

public record MessageEnvelope<T>(MessageMetadata metadata, T payload) {

    public MessageEnvelope {
        Objects.requireNonNull(metadata, "metadata must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
    }
}
