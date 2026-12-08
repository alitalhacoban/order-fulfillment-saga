package io.github.alitalhacoban.orderfulfillment.shipping.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CancelShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.CreateShipmentCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCancelled;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentCreated;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.ShipmentFailed;
import io.github.alitalhacoban.orderfulfillment.shipping.entity.Shipment;
import io.github.alitalhacoban.orderfulfillment.shipping.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.shipping.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.shipping.repository.ShipmentRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.HashSet;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Slf4j
@Service
public class ShipmentService {

    static final String AGGREGATE_TYPE = "Order";
    static final String TRACKING_NUMBER_PREFIX = "SHP-";
    static final int TRACKING_NUMBER_SUFFIX_LENGTH = 12;

    private final ShipmentRepository shipmentRepository;
    private final OutboxWriter outboxWriter;
    private final Clock clock;
    private final int maxItemsPerShipment;

    public ShipmentService(
            ShipmentRepository shipmentRepository,
            OutboxWriter outboxWriter,
            Clock clock,
            @Value("${shipping.max-items-per-shipment}") int maxItemsPerShipment) {
        this.shipmentRepository = shipmentRepository;
        this.outboxWriter = outboxWriter;
        this.clock = clock;
        this.maxItemsPerShipment = maxItemsPerShipment;
    }

    @Transactional
    public void create(MessageEnvelope<CreateShipmentCommand> envelope) {
        CreateShipmentCommand command = envelope.payload();
        long totalQuantity = totalQuantity(command);
        UUID orderId = command.orderId();

        Optional<Shipment> existing = shipmentRepository.findByOrderId(orderId);
        if (existing.isPresent()) {
            log.info("Shipment already created for order id={} trackingNumber={}",
                    orderId, existing.get().getTrackingNumber());
            replyCreated(envelope, existing.get());
            return;
        }

        if (totalQuantity > maxItemsPerShipment) {
            log.info("Shipment capacity exceeded for order id={} quantity={} max={}",
                    orderId, totalQuantity, maxItemsPerShipment);
            reply(envelope, orderId, Topics.SHIPPING_SHIPMENT_FAILED_REPLY, ShipmentFailed.EVENT_TYPE,
                    new ShipmentFailed(orderId, ShipmentFailed.Reason.CAPACITY_EXCEEDED));
            return;
        }

        Shipment shipment = shipmentRepository.save(
                Shipment.create(orderId, newTrackingNumber(), Instant.now(clock)));
        log.info("Created shipment for order id={} trackingNumber={}", orderId, shipment.getTrackingNumber());
        replyCreated(envelope, shipment);
    }

    @Transactional
    public void cancel(MessageEnvelope<CancelShipmentCommand> envelope) {
        UUID orderId = envelope.payload().orderId();
        if (orderId == null) {
            throw new InvalidMessageException("CancelShipmentCommand requires orderId");
        }

        Optional<Shipment> active = shipmentRepository.findWithLockByOrderId(orderId)
                .filter(shipment -> shipment.getCancelledAt() == null);
        if (active.isEmpty()) {
            log.info("No active shipment to cancel for order id={}", orderId);
        } else {
            active.get().cancel(Instant.now(clock));
            log.info("Cancelled shipment for order id={} trackingNumber={}",
                    orderId, active.get().getTrackingNumber());
        }
        reply(envelope, orderId, Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY, ShipmentCancelled.EVENT_TYPE,
                new ShipmentCancelled(orderId));
    }

    private long totalQuantity(CreateShipmentCommand command) {
        if (command.orderId() == null || command.items() == null || command.items().isEmpty()) {
            throw new InvalidMessageException("CreateShipmentCommand requires orderId and at least one item");
        }
        Set<UUID> productIds = new HashSet<>();
        long total = 0;
        for (CreateShipmentCommand.Item item : command.items()) {
            if (item.productId() == null || item.quantity() == null || item.quantity() < 1) {
                throw new InvalidMessageException(
                        "CreateShipmentCommand item requires productId and quantity >= 1 for order "
                                + command.orderId());
            }
            if (!productIds.add(item.productId())) {
                throw new InvalidMessageException(
                        "Duplicate product " + item.productId() + " in CreateShipmentCommand for order "
                                + command.orderId());
            }
            total += item.quantity();
        }
        return total;
    }

    private String newTrackingNumber() {
        String hex = UUID.randomUUID().toString().replace("-", "").toUpperCase(Locale.ROOT);
        return TRACKING_NUMBER_PREFIX + hex.substring(0, TRACKING_NUMBER_SUFFIX_LENGTH);
    }

    private void replyCreated(MessageEnvelope<CreateShipmentCommand> envelope, Shipment shipment) {
        reply(envelope, shipment.getOrderId(), Topics.SHIPPING_SHIPMENT_CREATED_REPLY, ShipmentCreated.EVENT_TYPE,
                new ShipmentCreated(shipment.getOrderId(), shipment.getTrackingNumber()));
    }

    private void reply(MessageEnvelope<?> command, UUID orderId, String topic, String eventType, Object payload) {
        MessageMetadata metadata = MessageMetadata.create(command.metadata().correlationId(), eventType, clock);
        outboxWriter.save(topic, AGGREGATE_TYPE, orderId, new MessageEnvelope<>(metadata, payload));
    }
}
