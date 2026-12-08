package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatusHistory;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderStatusHistoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
@Transactional(propagation = Propagation.MANDATORY)
public class OrderStateMachine {

    private final OrderStatusHistoryRepository historyRepository;
    private final Clock clock;

    public void start(Order order) {
        historyRepository.save(OrderStatusHistory.create(
                order.getId(), null, order.getStatus(), null, order.getCreatedAt()));
    }

    public void transition(Order order, OrderStatus target, String reason) {
        OrderStatus from = order.getStatus();
        Instant now = Instant.now(clock);
        order.transitionTo(target, now);
        historyRepository.save(OrderStatusHistory.create(order.getId(), from, target, reason, now));
        log.info("Order {} transitioned from {} to {}", order.getId(), from, target);
    }
}
