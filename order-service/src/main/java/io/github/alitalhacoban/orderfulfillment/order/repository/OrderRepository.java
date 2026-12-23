package io.github.alitalhacoban.orderfulfillment.order.repository;

import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.NativeQuery;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    @EntityGraph(attributePaths = "items")
    Optional<Order> findWithItemsById(UUID id);

    @EntityGraph(attributePaths = "items")
    Optional<Order> findWithItemsByIdAndCustomerId(UUID id, UUID customerId);

    @NativeQuery("""
            SELECT * FROM orders
            WHERE status IN ('PENDING', 'STOCK_RESERVED', 'PAID')
              AND updated_at < :cutoff
            ORDER BY updated_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
    List<Order> findTimedOutForUpdate(@Param("cutoff") Instant cutoff, @Param("limit") int limit);
}
