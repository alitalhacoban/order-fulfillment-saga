package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.RefundPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefundFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentRefunded;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCreated;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReleased;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReservationFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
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
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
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

@Import({TestcontainersConfiguration.class, OrderSagaIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class OrderSagaIntegrationTest {

    private static final UUID PRODUCT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");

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
    private JsonMapper jsonMapper;

    @BeforeEach
    void setUp() {
        outboxMessageRepository.deleteAll();
        inboxMessageRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void happyPath_allRepliesSucceed_confirmsOrderAndWritesCommandsAndEvent() throws Exception {
        UUID orderId = createOrder();

        send(Topics.INVENTORY_STOCK_RESERVED_REPLY, UUID.randomUUID(), orderId,
                StockReserved.EVENT_TYPE, new StockReserved(orderId));
        awaitStatus(orderId, OrderStatus.STOCK_RESERVED);
        send(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY, UUID.randomUUID(), orderId,
                PaymentCompleted.EVENT_TYPE, new PaymentCompleted(orderId));
        awaitStatus(orderId, OrderStatus.PAID);
        send(Topics.SHIPPING_SHIPMENT_CREATED_REPLY, UUID.randomUUID(), orderId,
                ShipmentCreated.EVENT_TYPE, new ShipmentCreated(orderId, "SHP-0123456789AB"));
        awaitStatus(orderId, OrderStatus.CONFIRMED);

        Order order = orderRepository.findById(orderId).orElseThrow();
        assertThat(order.getTrackingNumber()).isEqualTo("SHP-0123456789AB");

        List<OutboxMessage> messages = outboxOf(orderId);
        assertThat(messages)
                .extracting(OutboxMessage::getTopic, OutboxMessage::getEventType)
                .containsExactly(
                        tuple(Topics.INVENTORY_RESERVE_STOCK_COMMAND, ReserveStockCommand.EVENT_TYPE),
                        tuple(Topics.PAYMENT_PROCESS_PAYMENT_COMMAND, ProcessPaymentCommand.EVENT_TYPE),
                        tuple(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND, CreateShipmentCommand.EVENT_TYPE),
                        tuple(Topics.ORDER_ORDER_CONFIRMED_EVENT, OrderConfirmed.EVENT_TYPE));
        assertThat(messages).allSatisfy(message -> {
            assertThat(message.getAggregateType()).isEqualTo("Order");
            assertThat(message.getCorrelationId()).isEqualTo(orderId);
        });
        assertThat(jsonMapper.readValue(messages.get(1).getPayload(), ProcessPaymentCommand.class))
                .isEqualTo(new ProcessPaymentCommand(orderId, new BigDecimal("21.00"), "EUR"));
        assertThat(jsonMapper.readValue(messages.get(2).getPayload(), CreateShipmentCommand.class))
                .isEqualTo(new CreateShipmentCommand(orderId, List.of(new CreateShipmentCommand.Item(PRODUCT_ID, 2))));
        assertThat(jsonMapper.readValue(messages.get(3).getPayload(), OrderConfirmed.class))
                .isEqualTo(new OrderConfirmed(orderId, order.getCustomerId(), "SHP-0123456789AB"));

        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId))
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus)
                .containsExactly(
                        tuple(null, OrderStatus.PENDING),
                        tuple(OrderStatus.PENDING, OrderStatus.STOCK_RESERVED),
                        tuple(OrderStatus.STOCK_RESERVED, OrderStatus.PAID),
                        tuple(OrderStatus.PAID, OrderStatus.CONFIRMED));
    }

    @Test
    void stockReserved_resentWithNewMessageId_writesProcessPaymentCommandOnce() throws Exception {
        UUID orderId = createOrder();

        send(Topics.INVENTORY_STOCK_RESERVED_REPLY, UUID.randomUUID(), orderId,
                StockReserved.EVENT_TYPE, new StockReserved(orderId));
        awaitStatus(orderId, OrderStatus.STOCK_RESERVED);
        UUID resentMessageId = UUID.randomUUID();
        send(Topics.INVENTORY_STOCK_RESERVED_REPLY, resentMessageId, orderId,
                StockReserved.EVENT_TYPE, new StockReserved(orderId));
        await(() -> inboxMessageRepository.existsById(resentMessageId));

        assertThat(orderRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.STOCK_RESERVED);
        assertThat(outboxOf(orderId))
                .extracting(OutboxMessage::getTopic)
                .containsExactly(Topics.INVENTORY_RESERVE_STOCK_COMMAND, Topics.PAYMENT_PROCESS_PAYMENT_COMMAND);
    }

    @Test
    void stockReservationFailed_pendingOrder_cancelsWithoutCompensation() throws Exception {
        UUID orderId = createOrder();

        send(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY, UUID.randomUUID(), orderId,
                StockReservationFailed.EVENT_TYPE,
                new StockReservationFailed(orderId, StockReservationFailed.Reason.INSUFFICIENT_STOCK));
        awaitStatus(orderId, OrderStatus.CANCELLED);

        assertThat(outboxOf(orderId))
                .extracting(OutboxMessage::getTopic)
                .containsExactly(Topics.INVENTORY_RESERVE_STOCK_COMMAND, Topics.ORDER_ORDER_CANCELLED_EVENT);
        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId))
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus,
                        OrderStatusHistory::getReason)
                .containsExactly(
                        tuple(null, OrderStatus.PENDING, null),
                        tuple(OrderStatus.PENDING, OrderStatus.CANCELLED, "INSUFFICIENT_STOCK"));
    }

    @Test
    void paymentFailed_stockReservedOrder_releasesStockAndCancels() throws Exception {
        UUID orderId = createOrder();
        send(Topics.INVENTORY_STOCK_RESERVED_REPLY, UUID.randomUUID(), orderId,
                StockReserved.EVENT_TYPE, new StockReserved(orderId));
        awaitStatus(orderId, OrderStatus.STOCK_RESERVED);

        send(Topics.PAYMENT_PAYMENT_FAILED_REPLY, UUID.randomUUID(), orderId,
                PaymentFailed.EVENT_TYPE, new PaymentFailed(orderId, PaymentFailed.Reason.DECLINED));
        awaitStatus(orderId, OrderStatus.CANCELLING);
        send(Topics.INVENTORY_STOCK_RELEASED_REPLY, UUID.randomUUID(), orderId,
                StockReleased.EVENT_TYPE, new StockReleased(orderId));
        awaitStatus(orderId, OrderStatus.CANCELLED);

        List<OutboxMessage> messages = outboxOf(orderId);
        assertThat(messages)
                .extracting(OutboxMessage::getTopic, OutboxMessage::getEventType)
                .containsExactly(
                        tuple(Topics.INVENTORY_RESERVE_STOCK_COMMAND, ReserveStockCommand.EVENT_TYPE),
                        tuple(Topics.PAYMENT_PROCESS_PAYMENT_COMMAND, ProcessPaymentCommand.EVENT_TYPE),
                        tuple(Topics.INVENTORY_RELEASE_STOCK_COMMAND, ReleaseStockCommand.EVENT_TYPE),
                        tuple(Topics.ORDER_ORDER_CANCELLED_EVENT, OrderCancelled.EVENT_TYPE));
        assertThat(messages.get(2).getCorrelationId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(messages.get(2).getPayload(), ReleaseStockCommand.class))
                .isEqualTo(new ReleaseStockCommand(orderId));
        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId))
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus,
                        OrderStatusHistory::getReason)
                .containsExactly(
                        tuple(null, OrderStatus.PENDING, null),
                        tuple(OrderStatus.PENDING, OrderStatus.STOCK_RESERVED, null),
                        tuple(OrderStatus.STOCK_RESERVED, OrderStatus.CANCELLING, "DECLINED"),
                        tuple(OrderStatus.CANCELLING, OrderStatus.CANCELLED, null));
    }

    @Test
    void shipmentFailed_paidOrder_refundsPaymentThenReleasesStockAndCancels() throws Exception {
        UUID orderId = createPaidOrder();

        send(Topics.SHIPPING_SHIPMENT_FAILED_REPLY, UUID.randomUUID(), orderId,
                ShipmentFailed.EVENT_TYPE, new ShipmentFailed(orderId, ShipmentFailed.Reason.CAPACITY_EXCEEDED));
        awaitStatus(orderId, OrderStatus.CANCELLING);
        await(() -> outboxOf(orderId).size() == 4);
        send(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY, UUID.randomUUID(), orderId,
                PaymentRefunded.EVENT_TYPE, new PaymentRefunded(orderId));
        await(() -> outboxOf(orderId).size() == 5);
        send(Topics.INVENTORY_STOCK_RELEASED_REPLY, UUID.randomUUID(), orderId,
                StockReleased.EVENT_TYPE, new StockReleased(orderId));
        awaitStatus(orderId, OrderStatus.CANCELLED);

        List<OutboxMessage> messages = outboxOf(orderId);
        assertThat(messages)
                .extracting(OutboxMessage::getTopic, OutboxMessage::getEventType)
                .containsExactly(
                        tuple(Topics.INVENTORY_RESERVE_STOCK_COMMAND, ReserveStockCommand.EVENT_TYPE),
                        tuple(Topics.PAYMENT_PROCESS_PAYMENT_COMMAND, ProcessPaymentCommand.EVENT_TYPE),
                        tuple(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND, CreateShipmentCommand.EVENT_TYPE),
                        tuple(Topics.PAYMENT_REFUND_PAYMENT_COMMAND, RefundPaymentCommand.EVENT_TYPE),
                        tuple(Topics.INVENTORY_RELEASE_STOCK_COMMAND, ReleaseStockCommand.EVENT_TYPE),
                        tuple(Topics.ORDER_ORDER_CANCELLED_EVENT, OrderCancelled.EVENT_TYPE));
        assertThat(jsonMapper.readValue(messages.get(3).getPayload(), RefundPaymentCommand.class))
                .isEqualTo(new RefundPaymentCommand(orderId));
        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId))
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus,
                        OrderStatusHistory::getReason)
                .containsExactly(
                        tuple(null, OrderStatus.PENDING, null),
                        tuple(OrderStatus.PENDING, OrderStatus.STOCK_RESERVED, null),
                        tuple(OrderStatus.STOCK_RESERVED, OrderStatus.PAID, null),
                        tuple(OrderStatus.PAID, OrderStatus.CANCELLING, "CAPACITY_EXCEEDED"),
                        tuple(OrderStatus.CANCELLING, OrderStatus.CANCELLED, null));
    }

    @Test
    void paymentRefundFailed_cancellingOrder_marksCancellationFailedWithoutReleasingStock() throws Exception {
        UUID orderId = createPaidOrder();
        send(Topics.SHIPPING_SHIPMENT_FAILED_REPLY, UUID.randomUUID(), orderId,
                ShipmentFailed.EVENT_TYPE, new ShipmentFailed(orderId, ShipmentFailed.Reason.CAPACITY_EXCEEDED));
        awaitStatus(orderId, OrderStatus.CANCELLING);

        send(Topics.PAYMENT_PAYMENT_REFUND_FAILED_REPLY, UUID.randomUUID(), orderId,
                PaymentRefundFailed.EVENT_TYPE, new PaymentRefundFailed(orderId, PaymentRefundFailed.Reason.DECLINED));
        awaitStatus(orderId, OrderStatus.CANCELLATION_FAILED);

        assertThat(outboxOf(orderId))
                .extracting(OutboxMessage::getTopic)
                .containsExactly(
                        Topics.INVENTORY_RESERVE_STOCK_COMMAND,
                        Topics.PAYMENT_PROCESS_PAYMENT_COMMAND,
                        Topics.SHIPPING_CREATE_SHIPMENT_COMMAND,
                        Topics.PAYMENT_REFUND_PAYMENT_COMMAND);
        assertThat(historyRepository.findByOrderIdOrderByOccurredAt(orderId))
                .last()
                .extracting(OrderStatusHistory::getFromStatus, OrderStatusHistory::getToStatus,
                        OrderStatusHistory::getReason)
                .containsExactly(OrderStatus.CANCELLING, OrderStatus.CANCELLATION_FAILED, "DECLINED");
    }

    private UUID createPaidOrder() throws Exception {
        UUID orderId = createOrder();
        send(Topics.INVENTORY_STOCK_RESERVED_REPLY, UUID.randomUUID(), orderId,
                StockReserved.EVENT_TYPE, new StockReserved(orderId));
        awaitStatus(orderId, OrderStatus.STOCK_RESERVED);
        send(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY, UUID.randomUUID(), orderId,
                PaymentCompleted.EVENT_TYPE, new PaymentCompleted(orderId));
        awaitStatus(orderId, OrderStatus.PAID);
        return orderId;
    }

    private UUID createOrder() {
        when(inventoryClient.getProducts(any())).thenReturn(
                Map.of(PRODUCT_ID, new InventoryProduct(PRODUCT_ID, new BigDecimal("10.50"), "EUR", 100)));
        return orderService.createOrder(UUID.randomUUID(), new CreateOrderRequest(
                List.of(new OrderItemRequest(PRODUCT_ID, 2)))).id();
    }

    private void send(String topic, UUID messageId, UUID orderId, String eventType, Object payload) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, orderId.toString(), jsonMapper.writeValueAsString(payload));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, eventType);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private void awaitStatus(UUID orderId, OrderStatus expected) throws InterruptedException {
        await(() -> orderRepository.findById(orderId).orElseThrow().getStatus() == expected);
        assertThat(orderRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(expected);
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
        NewTopic paymentCompletedReplyTopic() {
            return TopicBuilder.name(Topics.PAYMENT_PAYMENT_COMPLETED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic shipmentCreatedReplyTopic() {
            return TopicBuilder.name(Topics.SHIPPING_SHIPMENT_CREATED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic stockReservationFailedReplyTopic() {
            return TopicBuilder.name(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic stockReleasedReplyTopic() {
            return TopicBuilder.name(Topics.INVENTORY_STOCK_RELEASED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic paymentFailedReplyTopic() {
            return TopicBuilder.name(Topics.PAYMENT_PAYMENT_FAILED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic paymentRefundedReplyTopic() {
            return TopicBuilder.name(Topics.PAYMENT_PAYMENT_REFUNDED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic paymentRefundFailedReplyTopic() {
            return TopicBuilder.name(Topics.PAYMENT_PAYMENT_REFUND_FAILED_REPLY).partitions(3).replicas(1).build();
        }

        @Bean
        NewTopic shipmentFailedReplyTopic() {
            return TopicBuilder.name(Topics.SHIPPING_SHIPMENT_FAILED_REPLY).partitions(3).replicas(1).build();
        }
    }
}
