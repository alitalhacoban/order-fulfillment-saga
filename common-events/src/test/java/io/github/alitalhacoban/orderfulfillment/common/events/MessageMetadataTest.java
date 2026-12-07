package io.github.alitalhacoban.orderfulfillment.common.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class MessageMetadataTest {

    private static final Instant NOW = Instant.parse("2026-12-07T10:15:30Z");

    @Test
    void create_validInput_generatesMessageIdAndOccurredAtFromClock() {
        UUID correlationId = UUID.randomUUID();

        MessageMetadata metadata = MessageMetadata.create(
                correlationId, "ReserveStockCommand", Clock.fixed(NOW, ZoneOffset.UTC));

        assertThat(metadata.messageId()).isNotNull();
        assertThat(metadata.correlationId()).isEqualTo(correlationId);
        assertThat(metadata.eventType()).isEqualTo("ReserveStockCommand");
        assertThat(metadata.occurredAt()).isEqualTo(NOW);
    }

    @Test
    void create_calledTwice_generatesDistinctMessageIds() {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        UUID correlationId = UUID.randomUUID();

        MessageMetadata first = MessageMetadata.create(correlationId, "StockReserved", clock);
        MessageMetadata second = MessageMetadata.create(correlationId, "StockReserved", clock);

        assertThat(first.messageId()).isNotEqualTo(second.messageId());
    }

    @Test
    void constructor_nullCorrelationId_throwsNullPointerException() {
        assertThatThrownBy(() -> new MessageMetadata(UUID.randomUUID(), null, "StockReserved", NOW))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("correlationId");
    }

    @Test
    void constructor_blankEventType_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> new MessageMetadata(UUID.randomUUID(), UUID.randomUUID(), "  ", NOW))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventType");
    }
}
