package io.github.alitalhacoban.orderfulfillment.notification.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.notification.mapper.InboxRecordMapper;
import io.github.alitalhacoban.orderfulfillment.notification.repository.InboxMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.function.Consumer;

@Slf4j
@Component
@RequiredArgsConstructor
public class InboxProcessor {

    private final InboxMessageRepository inboxMessageRepository;
    private final InboxRecordMapper inboxRecordMapper;
    private final Clock clock;

    @Transactional
    public <T> boolean process(
            ConsumerRecord<String, String> record, Class<T> payloadType, Consumer<MessageEnvelope<T>> handler) {
        MessageEnvelope<T> envelope = inboxRecordMapper.toEnvelope(record, payloadType);
        MessageMetadata metadata = envelope.metadata();
        int inserted = inboxMessageRepository.insertIfAbsent(
                metadata.messageId(),
                metadata.correlationId(),
                metadata.eventType(),
                record.topic(),
                Instant.now(clock));
        if (inserted == 0) {
            log.debug("Skipping duplicate message id={} eventType={} topic={}",
                    metadata.messageId(), metadata.eventType(), record.topic());
            return false;
        }
        handler.accept(envelope);
        return true;
    }
}
