package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.order.config.SagaTimeoutProperties;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

@Component
@RequiredArgsConstructor
public class SagaTimeoutChecker {

    private final OrderRepository orderRepository;
    private final OrderSagaOrchestrator orderSagaOrchestrator;
    private final SagaTimeoutProperties properties;
    private final Clock clock;

    @Transactional
    @Scheduled(fixedDelayString = "${saga.timeout.check-interval}")
    public void cancelTimedOutOrders() {
        Instant cutoff = Instant.now(clock).minus(properties.stepTimeout());
        List<Order> orders = orderRepository.findTimedOutForUpdate(cutoff, properties.batchSize());
        orders.forEach(orderSagaOrchestrator::onTimeout);
    }
}
