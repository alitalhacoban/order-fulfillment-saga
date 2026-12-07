package io.github.alitalhacoban.orderfulfillment.inventory.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReleased;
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

@Import({TestcontainersConfiguration.class, ReleaseStockIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class ReleaseStockIntegrationTest {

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
    void releaseStockCommand_afterReservation_restoresStockAndWritesStockReleasedReply() throws Exception {
        Product keyboard = createProduct(7);
        Product mouse = createProduct(0);
        UUID orderId = UUID.randomUUID();
        createReservation(orderId, keyboard, 3);
        createReservation(orderId, mouse, 4);

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.INVENTORY_STOCK_RELEASED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(StockReleased.EVENT_TYPE);
        assertThat(reply.getAggregateType()).isEqualTo("Order");
        assertThat(reply.getAggregateId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(reply.getPayload(), StockReleased.class)).isEqualTo(new StockReleased(orderId));
        assertThat(availableQuantity(keyboard)).isEqualTo(10);
        assertThat(availableQuantity(mouse)).isEqualTo(4);
        assertThat(reservationsOf(orderId)).allSatisfy(reservation -> assertThat(reservation.getReleasedAt()).isNotNull());
    }

    @Test
    void releaseStockCommand_duplicateDelivery_releasesOnce() throws Exception {
        Product keyboard = createProduct(7);
        UUID orderId = UUID.randomUUID();
        createReservation(orderId, keyboard, 3);
        UUID messageId = UUID.randomUUID();

        send(messageId, orderId);
        send(messageId, orderId);
        UUID markerOrderId = UUID.randomUUID();
        send(UUID.randomUUID(), orderId.toString(), markerOrderId);

        awaitReplies(markerOrderId, 1);
        assertThat(repliesOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        assertThat(availableQuantity(keyboard)).isEqualTo(10);
    }

    @Test
    void releaseStockCommand_resentWithNewMessageId_doesNotReleaseTwice() throws Exception {
        Product keyboard = createProduct(7);
        UUID orderId = UUID.randomUUID();
        createReservation(orderId, keyboard, 3);

        send(UUID.randomUUID(), orderId);
        send(UUID.randomUUID(), orderId);

        List<OutboxMessage> replies = awaitReplies(orderId, 2);
        assertThat(replies).extracting(OutboxMessage::getTopic)
                .containsOnly(Topics.INVENTORY_STOCK_RELEASED_REPLY);
        assertThat(availableQuantity(keyboard)).isEqualTo(10);
    }

    @Test
    void releaseStockCommand_unknownOrder_writesStockReleasedReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.INVENTORY_STOCK_RELEASED_REPLY);
        assertThat(jsonMapper.readValue(reply.getPayload(), StockReleased.class)).isEqualTo(new StockReleased(orderId));
    }

    private void send(UUID messageId, UUID orderId) throws Exception {
        send(messageId, orderId.toString(), orderId);
    }

    private void send(UUID messageId, String key, UUID orderId) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                Topics.INVENTORY_RELEASE_STOCK_COMMAND, key, jsonMapper.writeValueAsString(new ReleaseStockCommand(orderId)));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, ReleaseStockCommand.EVENT_TYPE);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private List<OutboxMessage> awaitReplies(UUID orderId, int expectedCount) throws InterruptedException {
        List<OutboxMessage> replies = await(() -> repliesOf(orderId), expectedCount);
        assertThat(replies).hasSize(expectedCount);
        return replies;
    }

    private <T> List<T> await(Supplier<List<T>> query, int expectedCount) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        List<T> result = query.get();
        while (result.size() < expectedCount && System.nanoTime() < deadline) {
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

    private void createReservation(UUID orderId, Product product, int quantity) {
        stockReservationRepository.save(StockReservation.create(orderId, product.getId(), quantity, Instant.now()));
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
        NewTopic releaseStockCommandTopic() {
            return TopicBuilder.name(Topics.INVENTORY_RELEASE_STOCK_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
