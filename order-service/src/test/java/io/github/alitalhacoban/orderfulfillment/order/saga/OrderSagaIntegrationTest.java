package io.github.alitalhacoban.orderfulfillment.order.saga;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ProcessPaymentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.event.OrderConfirmed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.PaymentCompleted;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCreated;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.entity.Order;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatusHistory;
import io.github.alitalhacoban.orderfulfillment.order.entity.OutboxMessage;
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
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

@Import({TestcontainersConfiguration.class, OrderSagaIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class OrderSagaIntegrationTest {

    private static final UUID PRODUCT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");

    @Autowired
    private OrderService orderService;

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

    private UUID createOrder() {
        return orderService.createOrder(new CreateOrderRequest(UUID.randomUUID(), "EUR",
                List.of(new OrderItemRequest(PRODUCT_ID, 2, new BigDecimal("10.50"))))).id();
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
    }
}
