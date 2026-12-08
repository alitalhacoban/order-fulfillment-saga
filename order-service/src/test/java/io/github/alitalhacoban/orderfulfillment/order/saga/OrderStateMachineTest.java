package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatusHistory;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidStatusTransitionException;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderStatusHistoryRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class OrderStateMachineTest {

    private static final Instant CREATED_AT = Instant.parse("2026-12-08T10:00:00Z");
    private static final Instant NOW = Instant.parse("2026-12-08T10:00:05Z");

    @Mock
    private OrderStatusHistoryRepository historyRepository;

    private OrderStateMachine stateMachine;

    @BeforeEach
    void setUp() {
        stateMachine = new OrderStateMachine(historyRepository, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void start_newOrder_savesInitialHistoryEntry() {
        Order order = Order.create(UUID.randomUUID(), "EUR", CREATED_AT);

        stateMachine.start(order);

        OrderStatusHistory history = capturedHistory();
        assertThat(history.getId()).isNotNull();
        assertThat(history.getOrderId()).isEqualTo(order.getId());
        assertThat(history.getFromStatus()).isNull();
        assertThat(history.getToStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(history.getReason()).isNull();
        assertThat(history.getOccurredAt()).isEqualTo(CREATED_AT);
    }

    @Test
    void transition_allowedStatus_savesHistoryWithReason() {
        Order order = Order.create(UUID.randomUUID(), "EUR", CREATED_AT);
        order.transitionTo(OrderStatus.STOCK_RESERVED, CREATED_AT);

        stateMachine.transition(order, OrderStatus.CANCELLING, "DECLINED");

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLING);
        assertThat(order.getUpdatedAt()).isEqualTo(NOW);
        OrderStatusHistory history = capturedHistory();
        assertThat(history.getOrderId()).isEqualTo(order.getId());
        assertThat(history.getFromStatus()).isEqualTo(OrderStatus.STOCK_RESERVED);
        assertThat(history.getToStatus()).isEqualTo(OrderStatus.CANCELLING);
        assertThat(history.getReason()).isEqualTo("DECLINED");
        assertThat(history.getOccurredAt()).isEqualTo(NOW);
    }

    @Test
    void transition_forbiddenStatus_throwsAndSavesNothing() {
        Order order = Order.create(UUID.randomUUID(), "EUR", CREATED_AT);

        assertThatThrownBy(() -> stateMachine.transition(order, OrderStatus.PAID, null))
                .isInstanceOf(InvalidStatusTransitionException.class);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        verifyNoInteractions(historyRepository);
    }

    private OrderStatusHistory capturedHistory() {
        ArgumentCaptor<OrderStatusHistory> captor = ArgumentCaptor.forClass(OrderStatusHistory.class);
        verify(historyRepository).save(captor.capture());
        return captor.getValue();
    }
}
