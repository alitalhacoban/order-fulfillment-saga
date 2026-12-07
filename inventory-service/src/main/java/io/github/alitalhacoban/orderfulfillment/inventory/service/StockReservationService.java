package io.github.alitalhacoban.orderfulfillment.inventory.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReleaseStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReleased;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReservationFailed;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReserved;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.StockReservation;
import io.github.alitalhacoban.orderfulfillment.inventory.exception.InvalidMessageException;
import io.github.alitalhacoban.orderfulfillment.inventory.messaging.OutboxWriter;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.ProductRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.StockReservationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class StockReservationService {

    static final String AGGREGATE_TYPE = "Order";

    private final ProductRepository productRepository;
    private final StockReservationRepository stockReservationRepository;
    private final OutboxWriter outboxWriter;
    private final Clock clock;

    @Transactional
    public void reserve(MessageEnvelope<ReserveStockCommand> envelope) {
        ReserveStockCommand command = envelope.payload();
        Map<UUID, Integer> requestedQuantities = requestedQuantities(command);
        List<Product> products = productRepository.findByIdInOrderById(requestedQuantities.keySet());

        if (products.size() != requestedQuantities.size()) {
            replyFailed(envelope, StockReservationFailed.Reason.PRODUCT_NOT_FOUND);
            return;
        }
        if (products.stream().anyMatch(product -> !product.hasAvailable(requestedQuantities.get(product.getId())))) {
            replyFailed(envelope, StockReservationFailed.Reason.INSUFFICIENT_STOCK);
            return;
        }

        Instant now = Instant.now(clock);
        for (Product product : products) {
            int quantity = requestedQuantities.get(product.getId());
            product.reserve(quantity);
            stockReservationRepository.save(StockReservation.create(command.orderId(), product.getId(), quantity, now));
        }
        log.info("Reserved stock for order id={}", command.orderId());
        reply(envelope, command.orderId(), Topics.INVENTORY_STOCK_RESERVED_REPLY, StockReserved.EVENT_TYPE,
                new StockReserved(command.orderId()));
    }

    @Transactional
    public void release(MessageEnvelope<ReleaseStockCommand> envelope) {
        UUID orderId = envelope.payload().orderId();
        if (orderId == null) {
            throw new InvalidMessageException("ReleaseStockCommand requires orderId");
        }

        List<StockReservation> reservations = stockReservationRepository.findByOrderIdAndReleasedAtIsNull(orderId);
        if (reservations.isEmpty()) {
            log.info("No active stock reservation to release for order id={}", orderId);
        } else {
            releaseReservations(reservations);
            log.info("Released stock for order id={}", orderId);
        }
        reply(envelope, orderId, Topics.INVENTORY_STOCK_RELEASED_REPLY, StockReleased.EVENT_TYPE,
                new StockReleased(orderId));
    }

    private void releaseReservations(List<StockReservation> reservations) {
        Map<UUID, Product> productsById = productRepository.findByIdInOrderById(
                        reservations.stream().map(StockReservation::getProductId).toList())
                .stream()
                .collect(Collectors.toMap(Product::getId, Function.identity()));
        Instant now = Instant.now(clock);
        for (StockReservation reservation : reservations) {
            productsById.get(reservation.getProductId()).release(reservation.getQuantity());
            reservation.release(now);
        }
    }

    private Map<UUID, Integer> requestedQuantities(ReserveStockCommand command) {
        if (command.orderId() == null || command.items() == null || command.items().isEmpty()) {
            throw new InvalidMessageException("ReserveStockCommand requires orderId and at least one item");
        }
        Map<UUID, Integer> quantities = new HashMap<>();
        for (ReserveStockCommand.Item item : command.items()) {
            if (item.productId() == null || item.quantity() == null || item.quantity() < 1) {
                throw new InvalidMessageException(
                        "ReserveStockCommand item requires productId and quantity >= 1 for order " + command.orderId());
            }
            if (quantities.putIfAbsent(item.productId(), item.quantity()) != null) {
                throw new InvalidMessageException(
                        "Duplicate product " + item.productId() + " in ReserveStockCommand for order " + command.orderId());
            }
        }
        return quantities;
    }

    private void replyFailed(MessageEnvelope<ReserveStockCommand> envelope, StockReservationFailed.Reason reason) {
        UUID orderId = envelope.payload().orderId();
        log.info("Stock reservation failed for order id={} reason={}", orderId, reason);
        reply(envelope, orderId, Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY, StockReservationFailed.EVENT_TYPE,
                new StockReservationFailed(orderId, reason));
    }

    private void reply(MessageEnvelope<?> command, UUID orderId, String topic, String eventType, Object payload) {
        MessageMetadata metadata = MessageMetadata.create(command.metadata().correlationId(), eventType, clock);
        outboxWriter.save(topic, AGGREGATE_TYPE, orderId, new MessageEnvelope<>(metadata, payload));
    }
}
