package io.github.alitalhacoban.orderfulfillment.inventory.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class OutboxRecordMapper {

    public ProducerRecord<String, String> toProducerRecord(OutboxMessage message) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(header(MessageHeaderNames.MESSAGE_ID, message.getId().toString()));
        headers.add(header(MessageHeaderNames.CORRELATION_ID, message.getCorrelationId().toString()));
        headers.add(header(MessageHeaderNames.EVENT_TYPE, message.getEventType()));
        headers.add(header(MessageHeaderNames.OCCURRED_AT, message.getCreatedAt().toString()));
        return new ProducerRecord<>(
                message.getTopic(),
                null,
                message.getAggregateId().toString(),
                message.getPayload(),
                headers);
    }

    private RecordHeader header(String name, String value) {
        return new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
