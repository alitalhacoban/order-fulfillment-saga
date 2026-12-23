package io.github.alitalhacoban.orderfulfillment.order.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.order.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.order.dto.CreateOrderRequest;
import io.github.alitalhacoban.orderfulfillment.order.dto.OrderItemRequest;
import io.github.alitalhacoban.orderfulfillment.order.entity.OrderStatus;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryClient;
import io.github.alitalhacoban.orderfulfillment.order.grpc.InventoryProduct;
import io.github.alitalhacoban.orderfulfillment.order.repository.OrderRepository;
import io.github.alitalhacoban.orderfulfillment.order.saga.OrderSagaOrchestrator;
import io.github.alitalhacoban.orderfulfillment.order.service.OrderService;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Import({TestcontainersConfiguration.class, DeadLetterIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class DeadLetterIntegrationTest {

    private static final String DEAD_LETTER_TOPIC = Topics.INVENTORY_STOCK_RESERVED_REPLY + "-dlt";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ConsumerFactory<String, String> consumerFactory;

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private JsonMapper jsonMapper;

    @MockitoSpyBean
    private OrderSagaOrchestrator orderSagaOrchestrator;

    @MockitoBean
    private InventoryClient inventoryClient;

    @Test
    void onMessage_missingHeaders_publishesRecordToDeadLetterTopic() throws Exception {
        String key = UUID.randomUUID().toString();
        kafkaTemplate.send(Topics.INVENTORY_STOCK_RESERVED_REPLY, key, "{}").get(10, TimeUnit.SECONDS);

        ConsumerRecord<String, String> deadLetter = awaitDeadLetter(key);

        assertThat(deadLetter.value()).isEqualTo("{}");
        assertThat(header(deadLetter, KafkaHeaders.DLT_ORIGINAL_TOPIC))
                .isEqualTo(Topics.INVENTORY_STOCK_RESERVED_REPLY);
        assertThat(header(deadLetter, KafkaHeaders.DLT_EXCEPTION_STACKTRACE))
                .contains("InvalidMessageException");
    }

    @Test
    void onMessage_transientFailure_processesRecordAfterRetry() throws Exception {
        doThrow(new TransientDataAccessResourceException("temporary failure"))
                .doCallRealMethod()
                .when(orderSagaOrchestrator).onStockReserved(any());
        UUID productId = UUID.randomUUID();
        when(inventoryClient.getProducts(any())).thenReturn(
                Map.of(productId, new InventoryProduct(productId, new BigDecimal("10.00"), "EUR", 100)));
        UUID orderId = orderService.createOrder(UUID.randomUUID(), new CreateOrderRequest(
                List.of(new OrderItemRequest(productId, 1)))).id();

        ProducerRecord<String, String> record = new ProducerRecord<>(Topics.INVENTORY_STOCK_RESERVED_REPLY,
                orderId.toString(), jsonMapper.writeValueAsString(new StockReserved(orderId)));
        addHeader(record, MessageHeaderNames.MESSAGE_ID, UUID.randomUUID().toString());
        addHeader(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        addHeader(record, MessageHeaderNames.EVENT_TYPE, StockReserved.EVENT_TYPE);
        addHeader(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);

        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (orderRepository.findById(orderId).orElseThrow().getStatus() != OrderStatus.STOCK_RESERVED
                && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(orderRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.STOCK_RESERVED);
        verify(orderSagaOrchestrator, atLeast(2)).onStockReserved(any());
    }

    private ConsumerRecord<String, String> awaitDeadLetter(String key) {
        try (Consumer<String, String> consumer =
                     consumerFactory.createConsumer("dead-letter-test-" + UUID.randomUUID(), null)) {
            consumer.subscribe(List.of(DEAD_LETTER_TOPIC));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key())) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("No dead letter with key " + key + " on " + DEAD_LETTER_TOPIC);
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private void addHeader(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic stockReservedReplyTopic() {
            return TopicBuilder.name(Topics.INVENTORY_STOCK_RESERVED_REPLY).partitions(3).replicas(1).build();
        }
    }
}
