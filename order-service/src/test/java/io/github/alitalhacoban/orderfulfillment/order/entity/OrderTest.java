package io.github.alitalhacoban.orderfulfillment.order.entity;

import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidStatusTransitionException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderTest {

    private static final Instant NOW = Instant.parse("2026-12-07T10:15:30Z");

    @Test
    void create_newOrder_isPendingWithZeroTotal() {
        UUID customerId = UUID.randomUUID();

        Order order = Order.create(customerId, "EUR", NOW);

        assertThat(order.getId()).isNotNull();
        assertThat(order.getCustomerId()).isEqualTo(customerId);
        assertThat(order.getCurrency()).isEqualTo("EUR");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.getTotalAmount()).isEqualByComparingTo(BigDecimal.ZERO);
        assertThat(order.getCreatedAt()).isEqualTo(NOW);
        assertThat(order.getUpdatedAt()).isEqualTo(NOW);
        assertThat(order.getVersion()).isNull();
        assertThat(order.getItems()).isEmpty();
    }

    @Test
    void addItem_multipleItems_recalculatesTotalAmount() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);

        order.addItem(UUID.randomUUID(), 2, new BigDecimal("10.50"));
        order.addItem(UUID.randomUUID(), 3, new BigDecimal("4.25"));

        assertThat(order.getItems()).hasSize(2);
        assertThat(order.getTotalAmount()).isEqualByComparingTo("33.75");
    }

    @Test
    void addItem_newItem_setsBackReferenceToOrder() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        UUID productId = UUID.randomUUID();

        OrderItem item = order.addItem(productId, 1, new BigDecimal("9.99"));

        assertThat(item.getId()).isNotNull();
        assertThat(item.getOrder()).isSameAs(order);
        assertThat(item.getProductId()).isEqualTo(productId);
        assertThat(item.getQuantity()).isEqualTo(1);
        assertThat(item.lineTotal()).isEqualByComparingTo("9.99");
    }

    @Test
    void transitionTo_allowedStatus_updatesStatusAndUpdatedAt() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        Instant later = NOW.plusSeconds(5);

        order.transitionTo(OrderStatus.STOCK_RESERVED, later);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.STOCK_RESERVED);
        assertThat(order.getUpdatedAt()).isEqualTo(later);
        assertThat(order.getCreatedAt()).isEqualTo(NOW);
    }

    @Test
    void transitionTo_forbiddenStatus_throwsInvalidStatusTransitionException() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);

        assertThatThrownBy(() -> order.transitionTo(OrderStatus.CONFIRMED, NOW.plusSeconds(5)))
                .isInstanceOf(InvalidStatusTransitionException.class)
                .hasMessageContaining(order.getId().toString())
                .hasMessageContaining("PENDING")
                .hasMessageContaining("CONFIRMED");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.getUpdatedAt()).isEqualTo(NOW);
    }
}
