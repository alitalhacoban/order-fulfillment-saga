package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxStatus;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxWriterTest {

    @Mock
    private OutboxMessageRepository outboxMessageRepository;

    @Test
    void save_validEnvelope_persistsPendingMessageWithSerializedPayload() {
        OutboxWriter writer = new OutboxWriter(outboxMessageRepository, JsonMapper.builder().build());
        when(outboxMessageRepository.save(any(OutboxMessage.class))).thenAnswer(invocation -> invocation.getArgument(0));
        UUID aggregateId = UUID.randomUUID();
        MessageMetadata metadata = new MessageMetadata(
                UUID.randomUUID(), UUID.randomUUID(), "SamplePayload", Instant.parse("2026-12-07T10:15:30Z"));
        MessageEnvelope<SamplePayload> envelope = new MessageEnvelope<>(metadata, new SamplePayload("abc", 3));

        OutboxMessage saved = writer.save("test.sample.event.v1", "Order", aggregateId, envelope);

        assertThat(saved.getId()).isEqualTo(metadata.messageId());
        assertThat(saved.getAggregateType()).isEqualTo("Order");
        assertThat(saved.getAggregateId()).isEqualTo(aggregateId);
        assertThat(saved.getCorrelationId()).isEqualTo(metadata.correlationId());
        assertThat(saved.getTopic()).isEqualTo("test.sample.event.v1");
        assertThat(saved.getEventType()).isEqualTo("SamplePayload");
        assertThat(saved.getPayload()).isEqualTo("{\"name\":\"abc\",\"quantity\":3}");
        assertThat(saved.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(saved.getAttemptCount()).isZero();
        assertThat(saved.getCreatedAt()).isEqualTo(metadata.occurredAt());
        assertThat(saved.getPublishedAt()).isNull();
    }

    private record SamplePayload(String name, int quantity) {
    }
}
