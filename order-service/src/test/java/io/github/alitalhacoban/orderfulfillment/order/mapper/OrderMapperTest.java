package io.github.alitalhacoban.orderfulfillment.order.mapper;

import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemResponse;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OrderMapperTest {

    private static final Instant NOW = Instant.parse("2026-12-07T10:15:30Z");

    private final OrderMapper mapper = new OrderMapper();

    @Test
    void toEntity_validRequest_createsPendingOrderWithInventoryPricesAndTotal() {
        UUID customerId = UUID.randomUUID();
        UUID firstProductId = UUID.randomUUID();
        UUID secondProductId = UUID.randomUUID();
        CreateOrderRequest request = new CreateOrderRequest(List.of(
                new OrderItemRequest(firstProductId, 2),
                new OrderItemRequest(secondProductId, 1)));
        Map<UUID, InventoryProduct> products = Map.of(
                firstProductId, new InventoryProduct(firstProductId, new BigDecimal("10.50"), "EUR", 100),
                secondProductId, new InventoryProduct(secondProductId, new BigDecimal("5.00"), "EUR", 100));

        Order order = mapper.toEntity(customerId, request, products, NOW);

        assertThat(order.getId()).isNotNull();
        assertThat(order.getCustomerId()).isEqualTo(customerId);
        assertThat(order.getCurrency()).isEqualTo("EUR");
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.getTotalAmount()).isEqualByComparingTo("26.00");
        assertThat(order.getCreatedAt()).isEqualTo(NOW);
        assertThat(order.getItems()).hasSize(2);
        assertThat(order.getItems().getFirst().getProductId()).isEqualTo(firstProductId);
        assertThat(order.getItems().getFirst().getUnitPrice()).isEqualByComparingTo("10.50");
        assertThat(order.getItems().getFirst().getOrder()).isSameAs(order);
    }

    @Test
    void toResponse_orderWithItems_mapsAllFields() {
        Order order = Order.create(UUID.randomUUID(), "USD", NOW);
        UUID productId = UUID.randomUUID();
        order.addItem(productId, 3, new BigDecimal("2.50"));

        OrderResponse response = mapper.toResponse(order);

        assertThat(response.id()).isEqualTo(order.getId());
        assertThat(response.customerId()).isEqualTo(order.getCustomerId());
        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(response.totalAmount()).isEqualByComparingTo("7.50");
        assertThat(response.currency()).isEqualTo("USD");
        assertThat(response.trackingNumber()).isNull();
        assertThat(response.createdAt()).isEqualTo(NOW);
        assertThat(response.updatedAt()).isEqualTo(NOW);
        OrderItemResponse item = response.items().getFirst();
        assertThat(item.id()).isEqualTo(order.getItems().getFirst().getId());
        assertThat(item.productId()).isEqualTo(productId);
        assertThat(item.quantity()).isEqualTo(3);
        assertThat(item.unitPrice()).isEqualByComparingTo("2.50");
        assertThat(item.lineTotal()).isEqualByComparingTo("7.50");
    }

    @Test
    void toReserveStockCommand_orderWithItems_containsOrderIdAndQuantities() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        UUID firstProductId = UUID.randomUUID();
        UUID secondProductId = UUID.randomUUID();
        order.addItem(firstProductId, 2, new BigDecimal("1.00"));
        order.addItem(secondProductId, 5, new BigDecimal("3.00"));

        ReserveStockCommand command = mapper.toReserveStockCommand(order);

        assertThat(command.orderId()).isEqualTo(order.getId());
        assertThat(command.items()).containsExactly(
                new ReserveStockCommand.Item(firstProductId, 2),
                new ReserveStockCommand.Item(secondProductId, 5));
    }

    @Test
    void toResponse_confirmedOrder_includesTrackingNumber() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        order.setTrackingNumber("SHP-0123456789AB");

        OrderResponse response = mapper.toResponse(order);

        assertThat(response.trackingNumber()).isEqualTo("SHP-0123456789AB");
    }

    @Test
    void toProcessPaymentCommand_order_containsTotalAmountAndCurrency() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        order.addItem(UUID.randomUUID(), 2, new BigDecimal("10.50"));

        ProcessPaymentCommand command = mapper.toProcessPaymentCommand(order);

        assertThat(command.orderId()).isEqualTo(order.getId());
        assertThat(command.amount()).isEqualByComparingTo("21.00");
        assertThat(command.currency()).isEqualTo("EUR");
    }

    @Test
    void toCreateShipmentCommand_orderWithItems_containsOrderIdAndQuantities() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        UUID firstProductId = UUID.randomUUID();
        UUID secondProductId = UUID.randomUUID();
        order.addItem(firstProductId, 2, new BigDecimal("1.00"));
        order.addItem(secondProductId, 5, new BigDecimal("3.00"));

        CreateShipmentCommand command = mapper.toCreateShipmentCommand(order);

        assertThat(command.orderId()).isEqualTo(order.getId());
        assertThat(command.items()).containsExactly(
                new CreateShipmentCommand.Item(firstProductId, 2),
                new CreateShipmentCommand.Item(secondProductId, 5));
    }

    @Test
    void toOrderConfirmed_confirmedOrder_containsCustomerAndTrackingNumber() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);
        order.setTrackingNumber("SHP-0123456789AB");

        OrderConfirmed event = mapper.toOrderConfirmed(order);

        assertThat(event).isEqualTo(new OrderConfirmed(order.getId(), order.getCustomerId(), "SHP-0123456789AB"));
    }

    @Test
    void toOrderCancelled_order_containsCustomer() {
        Order order = Order.create(UUID.randomUUID(), "EUR", NOW);

        OrderCancelled event = mapper.toOrderCancelled(order);

        assertThat(event).isEqualTo(new OrderCancelled(order.getId(), order.getCustomerId()));
    }
}
