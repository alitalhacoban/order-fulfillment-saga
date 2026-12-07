package io.github.alitalhacoban.orderfulfillment.inventory.repository;

import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface OutboxMessageRepository extends JpaRepository<OutboxMessage, UUID> {

    @NativeQuery("""
            SELECT * FROM outbox_message
            WHERE status = 'PENDING'
            ORDER BY created_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
    List<OutboxMessage> findPendingForUpdate(@Param("limit") int limit);
}
