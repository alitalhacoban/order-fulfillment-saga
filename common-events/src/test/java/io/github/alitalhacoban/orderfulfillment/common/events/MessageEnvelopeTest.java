package io.github.alitalhacoban.orderfulfillment.common.events;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class MessageEnvelopeTest {

    @Test
    void constructor_nullPayload_throwsNullPointerException() {
        MessageMetadata metadata = MessageMetadata.create(UUID.randomUUID(), "StockReserved", Clock.systemUTC());

        assertThatThrownBy(() -> new MessageEnvelope<>(metadata, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("payload");
    }

    @Test
    void constructor_nullMetadata_throwsNullPointerException() {
        assertThatThrownBy(() -> new MessageEnvelope<>(null, "payload"))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("metadata");
    }
}
