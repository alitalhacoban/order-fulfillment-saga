package io.github.alitalhacoban.orderfulfillment.shipping.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCreated;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentFailed;
import io.github.alitalhacoban.orderfulfillment.shipping.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.shipping.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.shipping.entity.Shipment;
import io.github.alitalhacoban.orderfulfillment.shipping.repository.InboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.shipping.repository.OutboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.shipping.repository.ShipmentRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import({TestcontainersConfiguration.class, CreateShipmentIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "shipping.max-items-per-shipment=10"})
class CreateShipmentIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ShipmentRepository shipmentRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

    @Autowired
    private InboxMessageRepository inboxMessageRepository;

    @Autowired
    private JsonMapper jsonMapper;

    @Test
    void createShipmentCommand_withinLimit_savesShipmentAndWritesShipmentCreatedReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, 10);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        Shipment shipment = shipmentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(reply.getTopic()).isEqualTo(Topics.SHIPPING_SHIPMENT_CREATED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(ShipmentCreated.EVENT_TYPE);
        assertThat(reply.getAggregateType()).isEqualTo("Order");
        assertThat(reply.getAggregateId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(reply.getPayload(), ShipmentCreated.class))
                .isEqualTo(new ShipmentCreated(orderId, shipment.getTrackingNumber()));
        assertThat(shipment.getTrackingNumber()).matches("SHP-[0-9A-F]{12}");
    }

    @Test
    void createShipmentCommand_exceedsLimit_writesShipmentFailedReplyWithoutShipment() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, 11);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.SHIPPING_SHIPMENT_FAILED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(ShipmentFailed.EVENT_TYPE);
        assertThat(jsonMapper.readValue(reply.getPayload(), ShipmentFailed.class))
                .isEqualTo(new ShipmentFailed(orderId, ShipmentFailed.Reason.CAPACITY_EXCEEDED));
        assertThat(shipmentRepository.findByOrderId(orderId)).isEmpty();
    }

    @Test
    void createShipmentCommand_duplicateDelivery_processesOnce() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();

        send(messageId, orderId, 2);
        send(messageId, orderId, 2);
        UUID markerOrderId = UUID.randomUUID();
        send(UUID.randomUUID(), orderId.toString(), markerOrderId, 1);

        awaitReplies(markerOrderId, 1);
        assertThat(repliesOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
        assertThat(shipmentRepository.findByOrderId(orderId)).isPresent();
    }

    @Test
    void createShipmentCommand_resentWithNewMessageId_createsOnceAndRepliesWithSameTrackingNumber() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId, 2);
        send(UUID.randomUUID(), orderId, 2);

        List<OutboxMessage> replies = awaitReplies(orderId, 2);
        String trackingNumber = shipmentRepository.findByOrderId(orderId).orElseThrow().getTrackingNumber();
        assertThat(replies).extracting(OutboxMessage::getTopic)
                .containsOnly(Topics.SHIPPING_SHIPMENT_CREATED_REPLY);
        assertThat(replies).extracting(reply -> jsonMapper.readValue(reply.getPayload(), ShipmentCreated.class))
                .containsOnly(new ShipmentCreated(orderId, trackingNumber));
        assertThat(shipmentRepository.findAll())
                .filteredOn(shipment -> shipment.getOrderId().equals(orderId))
                .hasSize(1);
    }

    private void send(UUID messageId, UUID orderId, int quantity) throws Exception {
        send(messageId, orderId.toString(), orderId, quantity);
    }

    private void send(UUID messageId, String key, UUID orderId, int quantity) throws Exception {
        CreateShipmentCommand command = new CreateShipmentCommand(
                orderId, List.of(new CreateShipmentCommand.Item(UUID.randomUUID(), quantity)));
        ProducerRecord<String, String> record = new ProducerRecord<>(
                Topics.SHIPPING_CREATE_SHIPMENT_COMMAND, key, jsonMapper.writeValueAsString(command));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, CreateShipmentCommand.EVENT_TYPE);
        header(record, MessageHeaderNames.OCCURRED_AT, Instant.now().toString());
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }

    private void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private List<OutboxMessage> awaitReplies(UUID orderId, int expectedCount) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        List<OutboxMessage> replies = repliesOf(orderId);
        while (replies.size() < expectedCount && System.nanoTime() < deadline) {
            Thread.sleep(100);
            replies = repliesOf(orderId);
        }
        assertThat(replies).hasSize(expectedCount);
        return replies;
    }

    private List<OutboxMessage> repliesOf(UUID orderId) {
        return outboxMessageRepository.findAll().stream()
                .filter(message -> message.getCorrelationId().equals(orderId))
                .toList();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic createShipmentCommandTopic() {
            return TopicBuilder.name(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
