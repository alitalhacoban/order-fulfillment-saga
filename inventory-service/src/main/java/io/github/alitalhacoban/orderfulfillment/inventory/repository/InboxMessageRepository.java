package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.entity.InboxMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

public interface InboxMessageRepository extends JpaRepository<InboxMessage, UUID> {

    @Modifying
    @NativeQuery("""
            INSERT INTO inbox_message (message_id, correlation_id, event_type, topic, processed_at)
            VALUES (:messageId, :correlationId, :eventType, :topic, :processedAt)
            ON CONFLICT (message_id) DO NOTHING
            """)
    int insertIfAbsent(
            @Param("messageId") UUID messageId,
            @Param("correlationId") UUID correlationId,
            @Param("eventType") String eventType,
            @Param("topic") String topic,
            @Param("processedAt") Instant processedAt);
}
