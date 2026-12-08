package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.inventory.config.MessageCleanupProperties;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "message.cleanup", name = "enabled", havingValue = "true", matchIfMissing = true)
public class MessageCleanupJob {

    private final OutboxMessageRepository outboxMessageRepository;
    private final InboxMessageRepository inboxMessageRepository;
    private final MessageCleanupProperties properties;
    private final Clock clock;

    @Transactional
    @Scheduled(fixedDelayString = "${message.cleanup.interval}")
    public void deleteExpiredMessages() {
        Instant threshold = Instant.now(clock).minus(properties.retention());
        int outboxDeleted = outboxMessageRepository.deletePublishedBefore(threshold, properties.batchSize());
        int inboxDeleted = inboxMessageRepository.deleteProcessedBefore(threshold, properties.batchSize());
        if (outboxDeleted > 0 || inboxDeleted > 0) {
            log.info("Deleted expired messages outbox={} inbox={} threshold={}", outboxDeleted, inboxDeleted, threshold);
        }
    }
}
