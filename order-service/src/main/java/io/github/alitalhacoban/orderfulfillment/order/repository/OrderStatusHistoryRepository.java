package io.github.alitalhacoban.orderfulfillment.order.repository;

import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatusHistory;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface OrderStatusHistoryRepository extends JpaRepository<OrderStatusHistory, UUID> {

    List<OrderStatusHistory> findByOrderIdOrderByOccurredAt(UUID orderId);
}
