package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.order.config.SagaTimeoutProperties;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SagaTimeoutCheckerTest {

    private static final Instant NOW = Instant.parse("2026-12-08T10:00:00Z");

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OrderSagaOrchestrator orderSagaOrchestrator;

    private SagaTimeoutChecker checker;

    @BeforeEach
    void setUp() {
        checker = new SagaTimeoutChecker(
                orderRepository,
                orderSagaOrchestrator,
                new SagaTimeoutProperties(Duration.ofSeconds(60), 50),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void cancelTimedOutOrders_timedOutOrders_delegatesEachToOrchestrator() {
        Order first = Order.create(UUID.randomUUID(), "EUR", NOW);
        Order second = Order.create(UUID.randomUUID(), "EUR", NOW);
        when(orderRepository.findTimedOutForUpdate(NOW.minusSeconds(60), 50)).thenReturn(List.of(first, second));

        checker.cancelTimedOutOrders();

        verify(orderSagaOrchestrator).onTimeout(first);
        verify(orderSagaOrchestrator).onTimeout(second);
    }

    @Test
    void cancelTimedOutOrders_noTimedOutOrders_doesNothing() {
        when(orderRepository.findTimedOutForUpdate(NOW.minusSeconds(60), 50)).thenReturn(List.of());

        checker.cancelTimedOutOrders();

        verifyNoInteractions(orderSagaOrchestrator);
    }
}
