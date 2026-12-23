package io.github.alitalhacoban.orderfulfillment.notification.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.notification.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.notification.mapper.InboxRecordMapper;
import io.github.alitalhacoban.orderfulfillment.notification.repository.InboxMessageRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InboxProcessorTest {

    private static final String TOPIC = "test.sample.reply.v1";
    private static final Instant NOW = Instant.parse("2026-12-07T12:00:00Z");

    @Mock
    private InboxMessageRepository inboxMessageRepository;

    private InboxProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new InboxProcessor(
                inboxMessageRepository,
                new InboxRecordMapper(JsonMapper.builder().build()),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void process_newMessage_recordsInboxAndInvokesHandler() {
        UUID messageId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        when(inboxMessageRepository.insertIfAbsent(messageId, correlationId, "SamplePayload", TOPIC, NOW))
                .thenReturn(1);
        List<MessageEnvelope<SamplePayload>> handled = new ArrayList<>();

        boolean processed = processor.process(record(messageId, correlationId), SamplePayload.class, handled::add);

        assertThat(processed).isTrue();
        assertThat(handled).hasSize(1);
        assertThat(handled.getFirst().metadata().messageId()).isEqualTo(messageId);
        assertThat(handled.getFirst().payload()).isEqualTo(new SamplePayload("abc", 3));
        verify(inboxMessageRepository).insertIfAbsent(messageId, correlationId, "SamplePayload", TOPIC, NOW);
    }

    @Test
    void process_duplicateMessage_skipsHandler() {
        when(inboxMessageRepository.insertIfAbsent(any(), any(), any(), any(), any())).thenReturn(0);
        List<MessageEnvelope<SamplePayload>> handled = new ArrayList<>();

        boolean processed = processor.process(
                record(UUID.randomUUID(), UUID.randomUUID()), SamplePayload.class, handled::add);

        assertThat(processed).isFalse();
        assertThat(handled).isEmpty();
    }

    @Test
    void process_invalidRecord_throwsWithoutRecordingInbox() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 0, 0L, "key", "{}");
        List<MessageEnvelope<SamplePayload>> handled = new ArrayList<>();

        assertThatThrownBy(() -> processor.process(record, SamplePayload.class, handled::add))
                .isInstanceOf(InvalidMessageException.class);
        assertThat(handled).isEmpty();
        verifyNoInteractions(inboxMessageRepository);
    }

    private ConsumerRecord<String, String> record(UUID messageId, UUID correlationId) {
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>(TOPIC, 0, 0L, "key", "{\"name\":\"abc\",\"quantity\":3}");
        addHeader(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        addHeader(record, MessageHeaderNames.CORRELATION_ID, correlationId.toString());
        addHeader(record, MessageHeaderNames.EVENT_TYPE, "SamplePayload");
        addHeader(record, MessageHeaderNames.OCCURRED_AT, "2026-12-07T10:15:30Z");
        return record;
    }

    private void addHeader(ConsumerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    record SamplePayload(String name, int quantity) {
    }
}
