package io.github.alitalhacoban.orderfulfillment.order.repository;

import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderItem;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class OrderRepositoryIntegrationTest {

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        orderRepository.deleteAll();
    }

    @Test
    void liquibase_onStartup_createsOrdersAndOrderItemTables() {
        assertThat(columnsOf("orders")).containsExactlyInAnyOrder(
                "id", "customer_id", "status", "total_amount", "currency", "tracking_number", "version", "created_at",
                "updated_at");
        assertThat(columnsOf("order_item")).containsExactlyInAnyOrder(
                "id", "order_id", "product_id", "quantity", "unit_price");
    }

    @Test
    void save_orderWithItems_persistsAndLoadsWithItems() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        UUID customerId = UUID.randomUUID();
        UUID firstProductId = UUID.randomUUID();
        UUID secondProductId = UUID.randomUUID();
        Order order = Order.create(customerId, "EUR", now);
        order.addItem(firstProductId, 2, new BigDecimal("10.50"));
        order.addItem(secondProductId, 1, new BigDecimal("5.00"));

        orderRepository.save(order);

        Order loaded = orderRepository.findWithItemsById(order.getId()).orElseThrow();
        assertThat(loaded.getCustomerId()).isEqualTo(customerId);
        assertThat(loaded.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(loaded.getCurrency()).isEqualTo("EUR");
        assertThat(loaded.getTotalAmount()).isEqualByComparingTo("26.00");
        assertThat(loaded.getVersion()).isZero();
        assertThat(loaded.getCreatedAt()).isEqualTo(now);
        assertThat(loaded.getUpdatedAt()).isEqualTo(now);
        assertThat(loaded.getItems())
                .extracting(OrderItem::getProductId)
                .containsExactlyInAnyOrder(firstProductId, secondProductId);
        assertThat(loaded.getItems())
                .filteredOn(item -> item.getProductId().equals(firstProductId))
                .singleElement()
                .satisfies(item -> {
                    assertThat(item.getQuantity()).isEqualTo(2);
                    assertThat(item.getUnitPrice()).isEqualByComparingTo("10.50");
                });
    }

    @Test
    void save_staleVersion_throwsOptimisticLockingFailure() {
        Order order = Order.create(UUID.randomUUID(), "EUR", Instant.now());
        order.addItem(UUID.randomUUID(), 1, new BigDecimal("1.00"));
        orderRepository.save(order);

        Order firstCopy = orderRepository.findWithItemsById(order.getId()).orElseThrow();
        Order secondCopy = orderRepository.findWithItemsById(order.getId()).orElseThrow();
        firstCopy.setStatus(OrderStatus.STOCK_RESERVED);
        orderRepository.save(firstCopy);
        secondCopy.setStatus(OrderStatus.CANCELLED);

        assertThatThrownBy(() -> orderRepository.save(secondCopy))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
        Order current = orderRepository.findById(order.getId()).orElseThrow();
        assertThat(current.getStatus()).isEqualTo(OrderStatus.STOCK_RESERVED);
        assertThat(current.getVersion()).isEqualTo(1L);
    }

    @Test
    void delete_order_removesItems() {
        Order order = Order.create(UUID.randomUUID(), "EUR", Instant.now());
        order.addItem(UUID.randomUUID(), 1, new BigDecimal("1.00"));
        order.addItem(UUID.randomUUID(), 2, new BigDecimal("2.00"));
        orderRepository.save(order);

        orderRepository.deleteById(order.getId());

        assertThat(orderRepository.existsById(order.getId())).isFalse();
        Integer remainingItems = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM order_item WHERE order_id = ?", Integer.class, order.getId());
        assertThat(remainingItems).isZero();
    }

    private List<String> columnsOf(String table) {
        return jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = ?", String.class, table);
    }
}
