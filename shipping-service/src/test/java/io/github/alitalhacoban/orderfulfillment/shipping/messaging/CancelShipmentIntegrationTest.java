package io.github.alitalhacoban.orderfulfillment.shipping.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageHeaderNames;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CancelShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCancelled;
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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import({TestcontainersConfiguration.class, CancelShipmentIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class CancelShipmentIntegrationTest {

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
    void cancelShipmentCommand_activeShipment_setsCancelledAtAndWritesShipmentCancelledReply() throws Exception {
        UUID orderId = createShipment();

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY);
        assertThat(reply.getEventType()).isEqualTo(ShipmentCancelled.EVENT_TYPE);
        assertThat(reply.getAggregateType()).isEqualTo("Order");
        assertThat(reply.getAggregateId()).isEqualTo(orderId);
        assertThat(jsonMapper.readValue(reply.getPayload(), ShipmentCancelled.class))
                .isEqualTo(new ShipmentCancelled(orderId));
        assertThat(shipmentRepository.findByOrderId(orderId).orElseThrow().getCancelledAt()).isNotNull();
    }

    @Test
    void cancelShipmentCommand_duplicateDelivery_processesOnce() throws Exception {
        UUID orderId = createShipment();
        UUID messageId = UUID.randomUUID();

        send(messageId, orderId);
        send(messageId, orderId);
        UUID markerOrderId = UUID.randomUUID();
        send(UUID.randomUUID(), orderId.toString(), markerOrderId);

        awaitReplies(markerOrderId, 1);
        assertThat(repliesOf(orderId)).hasSize(1);
        assertThat(inboxMessageRepository.existsById(messageId)).isTrue();
    }

    @Test
    void cancelShipmentCommand_resentWithNewMessageId_keepsCancelledAtAndRepliesTwice() throws Exception {
        UUID orderId = createShipment();

        send(UUID.randomUUID(), orderId);
        awaitReplies(orderId, 1);
        Instant cancelledAt = shipmentRepository.findByOrderId(orderId).orElseThrow().getCancelledAt();
        send(UUID.randomUUID(), orderId);

        List<OutboxMessage> replies = awaitReplies(orderId, 2);
        assertThat(replies).extracting(OutboxMessage::getTopic)
                .containsOnly(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY);
        Shipment shipment = shipmentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(shipment.getCancelledAt()).isEqualTo(cancelledAt);
        assertThat(shipment.getVersion()).isEqualTo(1L);
    }

    @Test
    void cancelShipmentCommand_noShipment_writesShipmentCancelledReply() throws Exception {
        UUID orderId = UUID.randomUUID();

        send(UUID.randomUUID(), orderId);

        OutboxMessage reply = awaitReplies(orderId, 1).getFirst();
        assertThat(reply.getTopic()).isEqualTo(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY);
        assertThat(jsonMapper.readValue(reply.getPayload(), ShipmentCancelled.class))
                .isEqualTo(new ShipmentCancelled(orderId));
        assertThat(shipmentRepository.findByOrderId(orderId)).isEmpty();
    }

    private UUID createShipment() {
        UUID orderId = UUID.randomUUID();
        String trackingNumber = "SHP-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12).toUpperCase();
        shipmentRepository.saveAndFlush(
                Shipment.create(orderId, trackingNumber, Instant.now().truncatedTo(ChronoUnit.MICROS)));
        return orderId;
    }

    private void send(UUID messageId, UUID orderId) throws Exception {
        send(messageId, orderId.toString(), orderId);
    }

    private void send(UUID messageId, String key, UUID orderId) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND, key,
                jsonMapper.writeValueAsString(new CancelShipmentCommand(orderId)));
        header(record, MessageHeaderNames.MESSAGE_ID, messageId.toString());
        header(record, MessageHeaderNames.CORRELATION_ID, orderId.toString());
        header(record, MessageHeaderNames.EVENT_TYPE, CancelShipmentCommand.EVENT_TYPE);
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
        NewTopic cancelShipmentCommandTopic() {
            return TopicBuilder.name(Topics.SHIPPING_CANCEL_SHIPMENT_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
