package io.github.alitalhacoban.orderfulfillment.inventory.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxStatus;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRecordMapperTest {

    private final OutboxRecordMapper mapper = new OutboxRecordMapper();

    @Test
    void toProducerRecord_message_setsKeyValueAndHeaders() {
        OutboxMessage message = new OutboxMessage();
        message.setId(UUID.randomUUID());
        message.setAggregateType("Order");
        message.setAggregateId(UUID.randomUUID());
        message.setCorrelationId(UUID.randomUUID());
        message.setTopic("test.sample.event.v1");
        message.setEventType("SampleEvent");
        message.setPayload("{\"name\":\"abc\"}");
        message.setStatus(OutboxStatus.PENDING);
        message.setCreatedAt(Instant.parse("2026-12-07T10:15:30.123456Z"));

        ProducerRecord<String, String> record = mapper.toProducerRecord(message);

        assertThat(record.topic()).isEqualTo("test.sample.event.v1");
        assertThat(record.partition()).isNull();
        assertThat(record.key()).isEqualTo(message.getAggregateId().toString());
        assertThat(record.value()).isEqualTo("{\"name\":\"abc\"}");
        assertThat(headerValue(record, MessageHeaderNames.MESSAGE_ID)).isEqualTo(message.getId().toString());
        assertThat(headerValue(record, MessageHeaderNames.CORRELATION_ID))
                .isEqualTo(message.getCorrelationId().toString());
        assertThat(headerValue(record, MessageHeaderNames.EVENT_TYPE)).isEqualTo("SampleEvent");
        assertThat(headerValue(record, MessageHeaderNames.OCCURRED_AT)).isEqualTo("2026-12-07T10:15:30.123456Z");
    }

    private String headerValue(ProducerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
