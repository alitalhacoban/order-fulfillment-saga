package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReservationFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.StockReservation;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.ProductRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.StockReservationRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

@Import({TestcontainersConfiguration.class, ReserveStockIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class ReserveStockIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private StockReservationRepository stockReservationRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private JsonMapper jsonMapper;

    private final List<UUID> createdProductIds = new ArrayList<>();

    @AfterEach
    void tearDown() {
        stockReservationRepository.deleteAll(stockReservationRepository.findAll().stream()
                .filter(reservation -> createdProductIds.contains(reservation.getProductId()))
                .toList());
        productRepository.deleteAllById(createdProductIds);
    }

    @Test
    void reserveStockCommand_sufficientStock_reservesAndWritesStockReservedReply() throws Exception {
        Product keyboard = createProduct(10);
        Product mouse = createProduct(4);
        UUID orderId = UUID.randomUUID();
        ReserveStockCommand command = new ReserveStockCommand(orderId, List.of(
                new ReserveStockCommand.Item(keyboard.getId(), 3),
                new ReserveStockCommand.Item(mouse.getId(), 4)));

        send(UUID.randomUUID(), command);

        OutboxMessage reply = awaitSingleReply(orderId);
        assertThat(reply.getTopic()).isEqualTo(Topics.INVENTORY_STOCK_RESERVED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(StockReserved.EVENT_TYPE);
        assertThat(reply.getAggregateType()).isEqualTo("Order");
        assertThat(reply.getAggregateId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(reply.getPayload(), StockReserved.class)).isEqualTo(new StockReserved(orderId));
        assertThat(availableQuantity(keyboard)).isEqualTo(7);
        assertThat(availableQuantity(mouse)).isZero();
        assertThat(reservationsOf(orderId))
                .extracting(StockReservation::getProductId, StockReservation::getQuantity)
                .containsExactlyInAnyOrder(tuple(keyboard.getId(), 3), tuple(mouse.getId(), 4));
    }

    @Test
    void reserveStockCommand_insufficientStock_writesFailedReplyAndKeepsStock() throws Exception {
        Product keyboard = createProduct(10);
        Product webcam = createProduct(0);
        UUID orderId = UUID.randomUUID();
        ReserveStockCommand command = new ReserveStockCommand(orderId, List.of(
                new ReserveStockCommand.Item(keyboard.getId(), 1),
                new ReserveStockCommand.Item(webcam.getId(), 1)));

        send(UUID.randomUUID(), command);

        OutboxMessage reply = awaitSingleReply(orderId);
        assertThat(reply.getTopic()).isEqualTo(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(StockReservationFailed.EVENT_TYPE);
        assertThat(jsonMapper.readValue(reply.getPayload(), StockReservationFailed.class))
                .isEqualTo(new StockReservationFailed(orderId, StockReservationFailed.Reason.INSUFFICIENT_STOCK));
        assertThat(availableQuantity(keyboard)).isEqualTo(10);
        assertThat(availableQuantity(webcam)).isZero();
        assertThat(reservationsOf(orderId)).isEmpty();
    }

    @Test
    void reserveStockCommand_duplicateDelivery_reservesOnce() throws Exception {
        Product keyboard = createProduct(10);
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ReserveStockCommand command = new ReserveStockCommand(orderId, List.of(
                new ReserveStockCommand.Item(keyboard.getId(), 2)));

        send(messageId, command);
        send(messageId, command);
        UUID markerOrderId = UUID.randomUUID();
        send(UUID.randomUUID(), orderId.toString(), new ReserveStockCommand(markerOrderId, List.of(
                new ReserveStockCommand.Item(keyboard.getId(), 1))));

        awaitSingleReply(markerOrderId);
        assertThat(repliesOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        assertThat(availableQuantity(keyboard)).isEqualTo(7);
        assertThat(reservationsOf(orderId)).hasSize(1);
    }

    private void send(UUID messageId, ReserveStockCommand command) throws Exception {
        send(messageId, command.orderId().toString(), command);
    }

    private void send(UUID messageId, String key, ReserveStockCommand command) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                Topics.INVENTORY_RESERVE_STOCK_COMMAND, key, jsonMapper.writeValueAsString(command));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, command.orderId().toString());
        header(record, MessageHeaderNames.EVENT_TYPE, ReserveStockCommand.EVENT_TYPE);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private OutboxMessage awaitSingleReply(UUID orderId) throws InterruptedException {
        List<OutboxMessage> replies = awaitNonEmpty(() -> repliesOf(orderId));
        assertThat(replies).hasSize(1);
        return replies.getFirst();
    }

    private <T> List<T> awaitNonEmpty(Supplier<List<T>> query) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        List<T> result = query.get();
        while (result.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
            result = query.get();
        }
        return result;
    }

    private List<OutboxMessage> repliesOf(UUID orderId) {
        return outboxMessageRepository.findAll().stream()
                .filter(message -> message.getCorrelationId().equals(orderId))
                .toList();
    }

    private List<StockReservation> reservationsOf(UUID orderId) {
        return stockReservationRepository.findAll().stream()
                .filter(reservation -> reservation.getOrderId().equals(orderId))
                .toList();
    }

    private int availableQuantity(Product product) {
        return productRepository.findById(product.getId()).orElseThrow().getAvailableQuantity();
    }

    private Product createProduct(int availableQuantity) {
        Product product = new Product();
        product.setId(UUID.randomUUID());
        product.setSku("TEST-" + product.getId());
        product.setName("Test product");
        product.setUnitPrice(new BigDecimal("1.00"));
        product.setCurrency("EUR");
        product.setAvailableQuantity(availableQuantity);
        createdProductIds.add(product.getId());
        return productRepository.save(product);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic reserveStockCommandTopic() {
            return TopicBuilder.name(Topics.INVENTORY_RESERVE_STOCK_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
