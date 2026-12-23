package io.github.alitalhacoban.orderfulfillment.notification.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.notification.exception.InvalidMessageException;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class InboxRecordMapper {

    private final JsonMapper jsonMapper;

    public <T> MessageEnvelope<T> toEnvelope(ConsumerRecord<String, String> record, Class<T> payloadType) {
        MessageMetadata metadata = toMetadata(record);
        return new MessageEnvelope<>(metadata, toPayload(record, payloadType));
    }

    private MessageMetadata toMetadata(ConsumerRecord<String, String> record) {
        try {
            return new MessageMetadata(
                    UUID.fromString(header(record, MessageHeaderNames.MESSAGE_ID)),
                    UUID.fromString(header(record, MessageHeaderNames.CORRELATION_ID)),
                    header(record, MessageHeaderNames.EVENT_TYPE),
                    Instant.parse(header(record, MessageHeaderNames.OCCURRED_AT)));
        } catch (IllegalArgumentException | DateTimeParseException e) {
            throw new InvalidMessageException(
                    "Invalid message headers on topic " + record.topic() + ": " + e.getMessage(), e);
        }
    }

    private <T> T toPayload(ConsumerRecord<String, String> record, Class<T> payloadType) {
        if (record.value() == null) {
            throw new InvalidMessageException("Missing payload on topic " + record.topic());
        }
        try {
            return jsonMapper.readValue(record.value(), payloadType);
        } catch (JacksonException e) {
            throw new InvalidMessageException(
                    "Invalid payload for " + payloadType.getSimpleName() + " on topic " + record.topic(), e);
        }
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            throw new InvalidMessageException("Missing header " + name + " on topic " + record.topic());
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
