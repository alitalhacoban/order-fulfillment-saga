package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatusHistory;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderStatusHistoryRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class OrderStateMachineIntegrationTest {

    @Autowired
    private OrderStateMachine stateMachine;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OrderStatusHistoryRepository historyRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        orderRepository.deleteAll();
    }

    @Test
    void liquibase_onStartup_createsOrderStatusHistoryTable() {
        assertThat(jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'order_status_history'",
                String.class))
                .containsExactlyInAnyOrder(
                        "id", "order_id", "from_status", "to_status", "reason", "version", "occurred_at");
    }

    @Test
    void transition_multipleSteps_persistsStatusAndHistoryInOrder() {
        UUID orderId = transactionTemplate.execute(status -> {
            Order order = Order.create(UUID.randomUUID(), "EUR", Instant.now());
            order.addItem(UUID.randomUUID(), 1, new BigDecimal("1.00"));
            orderRepository.save(order);
            stateMachine.start(order);
            return order.getId();
        });
        transactionTemplate.executeWithoutResult(status ->
                stateMachine.transition(orderRepository.findById(orderId).orElseThrow(),
                        OrderStatus.STOCK_RESERVED, null));
        transactionTemplate.executeWithoutResult(status ->
                stateMachine.transition(orderRepository.findById(orderId).orElseThrow(),
                        OrderStatus.CANCELLING, "DECLINED"));

        Order order = orderRepository.findById(orderId).orElseThrow();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLING);
        assertThat(order.getVersion()).isEqualTo(2L);
        List<OrderStatusHistory> history = historyRepository.findByOrderIdOrderByOccurredAt(orderId);
        assertThat(history)
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus,
                        OrderStatusHistory::getReason)
                .containsExactly(
                        tuple(null, OrderStatus.PENDING, null),
                        tuple(OrderStatus.PENDING, OrderStatus.STOCK_RESERVED, null),
                        tuple(OrderStatus.STOCK_RESERVED, OrderStatus.CANCELLING, "DECLINED"));
    }

    @Test
    void transition_withoutTransaction_throwsIllegalTransactionStateException() {
        Order order = Order.create(UUID.randomUUID(), "EUR", Instant.now());

        assertThatThrownBy(() -> stateMachine.transition(order, OrderStatus.STOCK_RESERVED, null))
                .isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void delete_order_removesHistory() {
        UUID orderId = transactionTemplate.execute(status -> {
            Order order = Order.create(UUID.randomUUID(), "EUR", Instant.now());
            orderRepository.save(order);
            stateMachine.start(order);
            return order.getId();
        });

        orderRepository.deleteById(orderId);

        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId)).isEmpty();
    }
}
