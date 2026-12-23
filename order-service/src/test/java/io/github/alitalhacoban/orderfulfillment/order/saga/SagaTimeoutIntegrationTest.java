package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CancelShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefunded;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReleased;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatusHistory;
import io.github.alitalhacoban.orderfulfillment.order.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryClient;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import io.github.alitalhacoban.orderfulfillment.order.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderStatusHistoryRepository;
import io.github.alitalhacoban.orderfulfillment.order.repository.OutboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.order.service.OrderService;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@Import({TestcontainersConfiguration.class, SagaTimeoutIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "saga.timeout.check-interval=1h"})
class SagaTimeoutIntegrationTest {

    @Autowired
    private SagaTimeoutChecker sagaTimeoutChecker;

    @Autowired
    private OrderService orderService;

    @MockitoBean
    private InventoryClient inventoryClient;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OrderStatusHistoryRepository historyRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private JsonMapper jsonMapper;

    @BeforeEach
    void setUp() {
        outboxMessageRepository.deleteAll();
        inboxMessageRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void cancelTimedOutOrders_stalePendingOrder_releasesStockAndCancels() throws Exception {
        UUID orderId = createOrder();
        makeStale(orderId, OrderStatus.PENDING);

        sagaTimeoutChecker.cancelTimedOutOrders();

        assertThat(status(orderId)).isEqualTo(OrderStatus.CANCELLING);
        List<OutboxMessage> messages = outboxOf(orderId);
        assertThat(messages)
                .extracting(OutboxMessage::getTopic, OutboxMessage::getEventType)
                .containsExactly(
                        tuple(Topics.INVENTORY_RESERVE_STOCK_COMMAND, ReserveStockCommand.EVENT_TYPE),
                        tuple(Topics.INVENTORY_RELEASE_STOCK_COMMAND, ReleaseStockCommand.EVENT_TYPE));
        assertThat(messages.get(1).getCorrelationId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(messages.get(1).getPayload(), ReleaseStockCommand.class))
                .isEqualTo(new ReleaseStockCommand(orderId));

        send(Topics.INVENTORY_STOCK_RELEASED_REPLY, orderId, StockReleased.EVENT_TYPE, new StockReleased(orderId));
        awaitStatus(orderId, OrderStatus.CANCELLED);

        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId))
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus,
                        OrderStatusHistory::getReason)
                .containsExactly(
                        tuple(null, OrderStatus.PENDING, null),
                        tuple(OrderStatus.PENDING, OrderStatus.CANCELLING, "TIMEOUT"),
                        tuple(OrderStatus.CANCELLING, OrderStatus.CANCELLED, null));
    }

    @Test
    void cancelTimedOutOrders_stalePaidOrder_cancelsShipmentThenRefundsAndReleases() throws Exception {
        UUID orderId = createOrder();
        makeStale(orderId, OrderStatus.PAID);

        sagaTimeoutChecker.cancelTimedOutOrders();

        assertThat(status(orderId)).isEqualTo(OrderStatus.CANCELLING);
        assertThat(jsonMapper.readValue(outboxOf(orderId).get(1).getPayload(), CancelShipmentCommand.class))
                .isEqualTo(new CancelShipmentCommand(orderId));
        send(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY, orderId,
                ShipmentCancelled.EVENT_TYPE, new ShipmentCancelled(orderId));
        await(() -> outboxOf(orderId).size() == 3);
        send(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY, orderId, PaymentRefunded.EVENT_TYPE, new PaymentRefunded(orderId));
        await(() -> outboxOf(orderId).size() == 4);
        send(Topics.INVENTORY_STOCK_RELEASED_REPLY, orderId, StockReleased.EVENT_TYPE, new StockReleased(orderId));
        awaitStatus(orderId, OrderStatus.CANCELLED);

        assertThat(outboxOf(orderId))
                .extracting(OutboxMessage::getTopic, OutboxMessage::getEventType)
                .containsExactly(
                        tuple(Topics.INVENTORY_RESERVE_STOCK_COMMAND, ReserveStockCommand.EVENT_TYPE),
                        tuple(Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND, CancelShipmentCommand.EVENT_TYPE),
                        tuple(Topics.PAYMENT_REFUND_PAYMENT_COMMAND, RefundPaymentCommand.EVENT_TYPE),
                        tuple(Topics.INVENTORY_RELEASE_STOCK_COMMAND, ReleaseStockCommand.EVENT_TYPE),
                        tuple(Topics.ORDER_ORDER_CANCELLED_EVENT, OrderCancelled.EVENT_TYPE));
    }

    @Test
    void cancelTimedOutOrders_staleStockReservedOrder_writesRefundPaymentCommand() throws Exception {
        UUID orderId = createOrder();
        makeStale(orderId, OrderStatus.STOCK_RESERVED);

        sagaTimeoutChecker.cancelTimedOutOrders();

        assertThat(status(orderId)).isEqualTo(OrderStatus.CANCELLING);
        assertThat(jsonMapper.readValue(outboxOf(orderId).get(1).getPayload(), RefundPaymentCommand.class))
                .isEqualTo(new RefundPaymentCommand(orderId));
    }

    @Test
    void cancelTimedOutOrders_recentOrder_leavesOrderUntouched() {
        UUID orderId = createOrder();

        sagaTimeoutChecker.cancelTimedOutOrders();

        assertThat(status(orderId)).isEqualTo(OrderStatus.PENDING);
        assertThat(outboxOf(orderId)).hasSize(1);
    }

    @Test
    void stockReserved_afterTimeout_resendsReleaseStockWithoutTransition() throws Exception {
        UUID orderId = createOrder();
        makeStale(orderId, OrderStatus.PENDING);
        sagaTimeoutChecker.cancelTimedOutOrders();

        send(Topics.INVENTORY_STOCK_RESERVED_REPLY, orderId, StockReserved.EVENT_TYPE, new StockReserved(orderId));
        await(() -> outboxOf(orderId).size() == 3);

        assertThat(status(orderId)).isEqualTo(OrderStatus.CANCELLING);
        assertThat(outboxOf(orderId))
                .extracting(OutboxMessage::getTopic)
                .containsExactly(
                        Topics.INVENTORY_RESERVE_STOCK_COMMAND,
                        Topics.INVENTORY_RELEASE_STOCK_COMMAND,
                        Topics.INVENTORY_RELEASE_STOCK_COMMAND);
    }

    private UUID createOrder() {
        UUID productId = UUID.randomUUID();
        when(inventoryClient.getProducts(any())).thenReturn(
                Map.of(productId, new InventoryProduct(productId, new BigDecimal("10.50"), "EUR", 100)));
        return orderService.createOrder(UUID.randomUUID(), new CreateOrderRequest(
                List.of(new OrderItemRequest(productId, 2)))).id();
    }

    private void makeStale(UUID orderId, OrderStatus status) {
        jdbcTemplate.update("UPDATE orders SET status = ?, updated_at = ? WHERE id = ?",
                status.name(), Timestamp.from(Instant.now().minus(Duration.ofMinutes(5))), orderId);
    }

    private OrderStatus status(UUID orderId) {
        return orderRepository.findById(orderId).orElseThrow().getStatus();
    }

    private void send(String topic, UUID orderId, String eventType, Object payload) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, orderId.toString(), jsonMapper.writeValueAsString(payload));
        header(record, MessageHeaderNames.MESSAGE_ID, UUID.randomUUID().toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, eventType);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private void awaitStatus(UUID orderId, OrderStatus expected) throws InterruptedException {
        await(() -> status(orderId) == expected);
        assertThat(status(orderId)).isEqualTo(expected);
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
    }

    private List<OutboxMessage> outboxOf(UUID orderId) {
        return outboxMessageRepository.findAll().stream()
                .filter(message -> message.getAggregateId().equals(orderId))
                .sorted(Comparator.comparing(OutboxMessage::getCreatedAt))
                .toList();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic stockReservedReplyTopic() {
            return TopicBuilder.name(Topics.INVENTORY_STOCK_RESERVED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic stockReleasedReplyTopic() {
            return TopicBuilder.name(Topics.INVENTORY_STOCK_RELEASED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic paymentRefundedReplyTopic() {
            return TopicBuilder.name(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic shipmentCancelledReplyTopic() {
            return TopicBuilder.name(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY).partitions(3).replicas(1).build();
        }
    }
}
