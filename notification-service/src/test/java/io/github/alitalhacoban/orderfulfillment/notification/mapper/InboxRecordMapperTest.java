package io.github.alitalhacoban.orderfulfillment.notification.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.notification.exception.InvalidMessageException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InboxRecordMapperTest {

    private static final String TOPIC = "test.sample.reply.v1";

    private final InboxRecordMapper mapper = new InboxRecordMapper(JsonMapper.builder().build());

    @Test
    void toEnvelope_validRecord_mapsHeadersAndPayload() {
        UUID messageId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        ConsumerRecord<String, String> record = record("{\"name\":\"abc\",\"quantity\":3}");
        addHeader(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        addHeader(record, MessageHeaderNames.CORRELATION_ID, correlationId.toString());
        addHeader(record, MessageHeaderNames.EVENT_TYPE, "SamplePayload");
        addHeader(record, MessageHeaderNames.OCCURRED_AT, "2026-12-07T10:15:30Z");

        MessageEnvelope<SamplePayload> envelope = mapper.toEnvelope(record, SamplePayload.class);

        assertThat(envelope.metadata().messageId()).isEqualTo(messageId);
        assertThat(envelope.metadata().correlationId()).isEqualTo(correlationId);
        assertThat(envelope.metadata().eventType()).isEqualTo("SamplePayload");
        assertThat(envelope.metadata().occurredAt()).isEqualTo(Instant.parse("2026-12-07T10:15:30Z"));
        assertThat(envelope.payload()).isEqualTo(new SamplePayload("abc", 3));
    }

    @Test
    void toEnvelope_missingHeader_throwsInvalidMessageException() {
        ConsumerRecord<String, String> record = record("{\"name\":\"abc\",\"quantity\":3}");
        addHeader(record, MessageHeaderNames.MESSAGE_ID, UUID.randomUUID().toString());
        addHeader(record, MessageHeaderNames.EVENT_TYPE, "SamplePayload");
        addHeader(record, MessageHeaderNames.OCCURRED_AT, "2026-12-07T10:15:30Z");

        assertThatThrownBy(() -> mapper.toEnvelope(record, SamplePayload.class))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining(MessageHeaderNames.CORRELATION_ID);
    }

    @Test
    void toEnvelope_invalidUuidHeader_throwsInvalidMessageException() {
        ConsumerRecord<String, String> record = validHeadersRecord("{\"name\":\"abc\",\"quantity\":3}");
        addHeader(record, MessageHeaderNames.MESSAGE_ID, "not-a-uuid");

        assertThatThrownBy(() -> mapper.toEnvelope(record, SamplePayload.class))
                .isInstanceOf(InvalidMessageException.class);
    }

    @Test
    void toEnvelope_invalidOccurredAtHeader_throwsInvalidMessageException() {
        ConsumerRecord<String, String> record = validHeadersRecord("{\"name\":\"abc\",\"quantity\":3}");
        addHeader(record, MessageHeaderNames.OCCURRED_AT, "yesterday");

        assertThatThrownBy(() -> mapper.toEnvelope(record, SamplePayload.class))
                .isInstanceOf(InvalidMessageException.class);
    }

    @Test
    void toEnvelope_malformedPayload_throwsInvalidMessageException() {
        ConsumerRecord<String, String> record = validHeadersRecord("{not json");

        assertThatThrownBy(() -> mapper.toEnvelope(record, SamplePayload.class))
                .isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining("SamplePayload");
    }

    @Test
    void toEnvelope_nullPayload_throwsInvalidMessageException() {
        ConsumerRecord<String, String> record = validHeadersRecord(null);

        assertThatThrownBy(() -> mapper.toEnvelope(record, SamplePayload.class))
                .isInstanceOf(InvalidMessageException.class);
    }

    private ConsumerRecord<String, String> validHeadersRecord(String value) {
        ConsumerRecord<String, String> record = record(value);
        addHeader(record, MessageHeaderNames.MESSAGE_ID, UUID.randomUUID().toString());
        addHeader(record, MessageHeaderNames.CORRELATION_ID, UUID.randomUUID().toString());
        addHeader(record, MessageHeaderNames.EVENT_TYPE, "SamplePayload");
        addHeader(record, MessageHeaderNames.OCCURRED_AT, "2026-12-07T10:15:30Z");
        return record;
    }

    private ConsumerRecord<String, String> record(String value) {
        return new ConsumerRecord<>(TOPIC, 0, 0L, "key", value);
    }

    private void addHeader(ConsumerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    record SamplePayload(String name, int quantity) {
    }
}
