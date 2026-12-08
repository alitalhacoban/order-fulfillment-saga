package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxMessageRepository extends JpaRepository<OutboxMessage, UUID> {

    @NativeQuery("""
            SELECT * FROM outbox_message
            WHERE status = 'PENDING' AND next_attempt_at <= :now
            ORDER BY created_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
    List<OutboxMessage> findPendingForUpdate(@Param("now") Instant now, @Param("limit") int limit);

    @Modifying
    @NativeQuery("""
            DELETE FROM outbox_message
            WHERE id IN (
                SELECT id FROM outbox_message
                WHERE status = 'PUBLISHED' AND published_at < :threshold
                LIMIT :limit
            )
            """)
    int deletePublishedBefore(@Param("threshold") Instant threshold, @Param("limit") int limit);
}
