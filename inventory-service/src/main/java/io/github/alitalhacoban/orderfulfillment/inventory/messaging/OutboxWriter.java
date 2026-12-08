package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxStatus;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class OutboxWriter {

    private final OutboxMessageRepository outboxMessageRepository;
    private final JsonMapper jsonMapper;

    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxMessage save(String topic, String aggregateType, UUID aggregateId, MessageEnvelope<?> envelope) {
        MessageMetadata metadata = envelope.metadata();
        OutboxMessage message = new OutboxMessage();
        message.setId(metadata.messageId());
        message.setAggregateType(aggregateType);
        message.setAggregateId(aggregateId);
        message.setCorrelationId(metadata.correlationId());
        message.setTopic(topic);
        message.setEventType(metadata.eventType());
        message.setPayload(jsonMapper.writeValueAsString(envelope.payload()));
        message.setStatus(OutboxStatus.PENDING);
        message.setAttemptCount(0);
        message.setCreatedAt(metadata.occurredAt());
        message.setNextAttemptAt(metadata.occurredAt());
        return outboxMessageRepository.save(message);
    }
}
