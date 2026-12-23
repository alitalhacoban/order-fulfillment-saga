package io.github.alitalhacoban.orderfulfillment.order.service;

import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderResponse;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.exception.InvalidOrderException;
import io.github.alitalhacoban.orderfulfillment.order.exception.InventoryUnavailableException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderNotFoundException;
import io.github.alitalhacoban.orderfulfillment.order.exception.OrderRejectedException;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryClient;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import io.github.alitalhacoban.orderfulfillment.order.mapper.OrderMapper;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderSagaOrchestrator;
import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-07T10:15:30Z");
    private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OrderSagaOrchestrator orderSagaOrchestrator;

    @Mock
    private InventoryClient inventoryClient;

    private OrderService orderService;

    @BeforeEach
    void setUp() {
        orderService = new OrderService(orderRepository, new OrderMapper(), orderSagaOrchestrator, inventoryClient,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void createOrder_productsInStock_savesOrderWithInventoryPricesAndStartsSaga() {
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
        UUID keyboardId = UUID.randomUUID();
        UUID mouseId = UUID.randomUUID();
        when(inventoryClient.getProducts(Set.of(keyboardId, mouseId))).thenReturn(Map.of(
                keyboardId, product(keyboardId, "10.50", "EUR", 100),
                mouseId, product(mouseId, "5.00", "EUR", 100)));

        OrderResponse response = orderService.createOrder(CUSTOMER_ID, request(
                new OrderItemRequest(keyboardId, 2), new OrderItemRequest(mouseId, 1)));

        assertThat(response.customerId()).isEqualTo(CUSTOMER_ID);
        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(response.currency()).isEqualTo("EUR");
        assertThat(response.totalAmount()).isEqualByComparingTo("26.00");
        assertThat(response.createdAt()).isEqualTo(NOW);
        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderSagaOrchestrator).start(orderCaptor.capture());
        assertThat(orderCaptor.getValue().getId()).isEqualTo(response.id());
        assertThat(orderCaptor.getValue().getItems().getFirst().getProductId()).isEqualTo(keyboardId);
        assertThat(orderCaptor.getValue().getItems().getFirst().getUnitPrice()).isEqualByComparingTo("10.50");
    }

    @Test
    void createOrder_duplicateProduct_throwsInvalidOrderException() {
        UUID productId = UUID.randomUUID();
        CreateOrderRequest request = request(new OrderItemRequest(productId, 1), new OrderItemRequest(productId, 2));

        assertThatThrownBy(() -> orderService.createOrder(CUSTOMER_ID, request))
                .isInstanceOf(InvalidOrderException.class)
                .hasMessageContaining(productId.toString());
        verifyNoInteractions(inventoryClient, orderRepository, orderSagaOrchestrator);
    }

    @Test
    void createOrder_unknownProduct_throwsOrderRejectedException() {
        UUID productId = UUID.randomUUID();
        when(inventoryClient.getProducts(Set.of(productId))).thenReturn(Map.of());

        assertThatThrownBy(() -> orderService.createOrder(CUSTOMER_ID, request(new OrderItemRequest(productId, 1))))
                .isInstanceOf(OrderRejectedException.class)
                .hasMessage("Product " + productId + " not found");
        verifyNoInteractions(orderRepository, orderSagaOrchestrator);
    }

    @Test
    void createOrder_insufficientStock_throwsOrderRejectedException() {
        UUID productId = UUID.randomUUID();
        when(inventoryClient.getProducts(Set.of(productId)))
                .thenReturn(Map.of(productId, product(productId, "49.99", "EUR", 3)));

        assertThatThrownBy(() -> orderService.createOrder(CUSTOMER_ID, request(new OrderItemRequest(productId, 4))))
                .isInstanceOf(OrderRejectedException.class)
                .hasMessage("Insufficient stock for product " + productId + ": requested 4, available 3");
        verifyNoInteractions(orderRepository, orderSagaOrchestrator);
    }

    @Test
    void createOrder_mixedCurrencies_throwsOrderRejectedException() {
        UUID euroProductId = UUID.randomUUID();
        UUID dollarProductId = UUID.randomUUID();
        when(inventoryClient.getProducts(Set.of(euroProductId, dollarProductId))).thenReturn(Map.of(
                euroProductId, product(euroProductId, "10.00", "EUR", 10),
                dollarProductId, product(dollarProductId, "10.00", "USD", 10)));

        assertThatThrownBy(() -> orderService.createOrder(CUSTOMER_ID, request(
                new OrderItemRequest(euroProductId, 1), new OrderItemRequest(dollarProductId, 1))))
                .isInstanceOf(OrderRejectedException.class)
                .hasMessage("All products in an order must have the same currency");
        verifyNoInteractions(orderRepository, orderSagaOrchestrator);
    }

    @Test
    void createOrder_inventoryUnavailable_propagatesAndSavesNothing() {
        UUID productId = UUID.randomUUID();
        when(inventoryClient.getProducts(Set.of(productId)))
                .thenThrow(new InventoryUnavailableException(Status.UNAVAILABLE.asRuntimeException()));

        assertThatThrownBy(() -> orderService.createOrder(CUSTOMER_ID, request(new OrderItemRequest(productId, 1))))
                .isInstanceOf(InventoryUnavailableException.class);
        verifyNoInteractions(orderRepository, orderSagaOrchestrator);
    }

    @Test
    void getOrder_existingId_returnsMappedOrder() {
        Order order = Order.create(CUSTOMER_ID, "EUR", NOW);
        order.addItem(UUID.randomUUID(), 1, new BigDecimal("4.00"));
        when(orderRepository.findWithItemsByIdAndCustomerId(order.getId(), CUSTOMER_ID)).thenReturn(Optional.of(order));

        OrderResponse response = orderService.getOrder(CUSTOMER_ID, order.getId());

        assertThat(response.id()).isEqualTo(order.getId());
        assertThat(response.items()).hasSize(1);
    }

    @Test
    void getOrder_unknownId_throwsOrderNotFoundException() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findWithItemsByIdAndCustomerId(orderId, CUSTOMER_ID)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orderService.getOrder(CUSTOMER_ID, orderId))
                .isInstanceOf(OrderNotFoundException.class)
                .hasMessageContaining(orderId.toString());
    }

    private CreateOrderRequest request(OrderItemRequest... items) {
        return new CreateOrderRequest(List.of(items));
    }

    private InventoryProduct product(UUID id, String unitPrice, String currency, int availableQuantity) {
        return new InventoryProduct(id, new BigDecimal(unitPrice), currency, availableQuantity);
    }
}
