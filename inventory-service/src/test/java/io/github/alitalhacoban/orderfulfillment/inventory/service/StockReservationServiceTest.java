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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class StockReservationServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-07T10:15:30Z");
    private static final UUID ORDER_ID = UUID.randomUUID();
    private static final UUID CORRELATION_ID = UUID.randomUUID();

    @Mock
    private ProductRepository productRepository;

    @Mock
    private StockReservationRepository stockReservationRepository;

    @Mock
    private OutboxWriter outboxWriter;

    private StockReservationService stockReservationService;

    @BeforeEach
    void setUp() {
        stockReservationService = new StockReservationService(
                productRepository, stockReservationRepository, outboxWriter, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void reserve_sufficientStock_decrementsStockAndWritesStockReservedReply() {
        Product keyboard = product(10);
        Product mouse = product(5);
        when(productRepository.findByIdInOrderById(Set.of(keyboard.getId(), mouse.getId())))
                .thenReturn(List.of(keyboard, mouse));

        stockReservationService.reserve(envelope(item(keyboard, 3), item(mouse, 5)));

        assertThat(keyboard.getAvailableQuantity()).isEqualTo(7);
        assertThat(mouse.getAvailableQuantity()).isZero();
        ArgumentCaptor<StockReservation> reservationCaptor = ArgumentCaptor.forClass(StockReservation.class);
        verify(stockReservationRepository, times(2)).save(reservationCaptor.capture());
        assertThat(reservationCaptor.getAllValues())
                .extracting(StockReservation::getOrderId, StockReservation::getProductId,
                        StockReservation::getQuantity, StockReservation::getCreatedAt)
                .containsExactlyInAnyOrder(
                        tuple(ORDER_ID, keyboard.getId(), 3, NOW),
                        tuple(ORDER_ID, mouse.getId(), 5, NOW));
        MessageEnvelope<?> reply = captureReply(Topics.INVENTORY_STOCK_RESERVED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(StockReserved.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(new StockReserved(ORDER_ID));
    }

    @Test
    void reserve_insufficientStockOnOneItem_writesFailedReplyAndChangesNothing() {
        Product keyboard = product(10);
        Product mouse = product(1);
        when(productRepository.findByIdInOrderById(Set.of(keyboard.getId(), mouse.getId())))
                .thenReturn(List.of(keyboard, mouse));

        stockReservationService.reserve(envelope(item(keyboard, 3), item(mouse, 2)));

        assertThat(keyboard.getAvailableQuantity()).isEqualTo(10);
        assertThat(mouse.getAvailableQuantity()).isEqualTo(1);
        verifyNoInteractions(stockReservationRepository);
        MessageEnvelope<?> reply = captureReply(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(StockReservationFailed.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(
                new StockReservationFailed(ORDER_ID, StockReservationFailed.Reason.INSUFFICIENT_STOCK));
    }

    @Test
    void reserve_unknownProduct_writesProductNotFoundReply() {
        Product keyboard = product(10);
        UUID unknownProductId = UUID.randomUUID();
        when(productRepository.findByIdInOrderById(Set.of(keyboard.getId(), unknownProductId)))
                .thenReturn(List.of(keyboard));

        stockReservationService.reserve(envelope(
                item(keyboard, 1), new ReserveStockCommand.Item(unknownProductId, 1)));

        assertThat(keyboard.getAvailableQuantity()).isEqualTo(10);
        verifyNoInteractions(stockReservationRepository);
        MessageEnvelope<?> reply = captureReply(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY);
        assertThat(reply.payload()).isEqualTo(
                new StockReservationFailed(ORDER_ID, StockReservationFailed.Reason.PRODUCT_NOT_FOUND));
    }

    @Test
    void reserve_invalidPayload_throwsInvalidMessageException() {
        UUID productId = UUID.randomUUID();

        assertThatThrownBy(() -> stockReservationService.reserve(wrap(new ReserveStockCommand(ORDER_ID, List.of()))))
                .isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> stockReservationService.reserve(
                wrap(new ReserveStockCommand(null, List.of(new ReserveStockCommand.Item(productId, 1))))))
                .isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> stockReservationService.reserve(
                envelope(new ReserveStockCommand.Item(productId, 0))))
                .isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> stockReservationService.reserve(
                envelope(new ReserveStockCommand.Item(productId, 1), new ReserveStockCommand.Item(productId, 2))))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(productRepository, stockReservationRepository, outboxWriter);
    }

    @Test
    void release_activeReservations_restoresStockAndWritesStockReleasedReply() {
        Product keyboard = product(7);
        Product mouse = product(0);
        StockReservation keyboardReservation = StockReservation.create(ORDER_ID, keyboard.getId(), 3, NOW);
        StockReservation mouseReservation = StockReservation.create(ORDER_ID, mouse.getId(), 5, NOW);
        when(stockReservationRepository.findByOrderIdAndReleasedAtIsNull(ORDER_ID))
                .thenReturn(List.of(keyboardReservation, mouseReservation));
        when(productRepository.findByIdInOrderById(List.of(keyboard.getId(), mouse.getId())))
                .thenReturn(List.of(keyboard, mouse));

        stockReservationService.release(releaseEnvelope(ORDER_ID));

        assertThat(keyboard.getAvailableQuantity()).isEqualTo(10);
        assertThat(mouse.getAvailableQuantity()).isEqualTo(5);
        assertThat(keyboardReservation.getReleasedAt()).isEqualTo(NOW);
        assertThat(mouseReservation.getReleasedAt()).isEqualTo(NOW);
        MessageEnvelope<?> reply = captureReply(Topics.INVENTORY_STOCK_RELEASED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(StockReleased.EVENT_TYPE);
        assertThat(reply.payload()).isEqualTo(new StockReleased(ORDER_ID));
    }

    @Test
    void release_noActiveReservation_writesStockReleasedReplyWithoutChangingStock() {
        when(stockReservationRepository.findByOrderIdAndReleasedAtIsNull(ORDER_ID)).thenReturn(List.of());

        stockReservationService.release(releaseEnvelope(ORDER_ID));

        verifyNoInteractions(productRepository);
        MessageEnvelope<?> reply = captureReply(Topics.INVENTORY_STOCK_RELEASED_REPLY);
        assertThat(reply.payload()).isEqualTo(new StockReleased(ORDER_ID));
    }

    @Test
    void release_nullOrderId_throwsInvalidMessageException() {
        assertThatThrownBy(() -> stockReservationService.release(releaseEnvelope(null)))
                .isInstanceOf(InvalidMessageException.class);
        verifyNoInteractions(productRepository, stockReservationRepository, outboxWriter);
    }

    private MessageEnvelope<ReleaseStockCommand> releaseEnvelope(UUID orderId) {
        MessageMetadata metadata = new MessageMetadata(UUID.randomUUID(), CORRELATION_ID, ReleaseStockCommand.EVENT_TYPE, NOW);
        return new MessageEnvelope<>(metadata, new ReleaseStockCommand(orderId));
    }

    private MessageEnvelope<?> captureReply(String topic) {
        ArgumentCaptor<MessageEnvelope<?>> captor = ArgumentCaptor.captor();
        verify(outboxWriter).save(eq(topic), eq("Order"), eq(ORDER_ID), captor.capture());
        MessageEnvelope<?> reply = captor.getValue();
        assertThat(reply.metadata().correlationId()).isEqualTo(CORRELATION_ID);
        assertThat(reply.metadata().occurredAt()).isEqualTo(NOW);
        return reply;
    }

    private MessageEnvelope<ReserveStockCommand> envelope(ReserveStockCommand.Item... items) {
        return wrap(new ReserveStockCommand(ORDER_ID, List.of(items)));
    }

    private MessageEnvelope<ReserveStockCommand> wrap(ReserveStockCommand command) {
        MessageMetadata metadata = new MessageMetadata(UUID.randomUUID(), CORRELATION_ID, ReserveStockCommand.EVENT_TYPE, NOW);
        return new MessageEnvelope<>(metadata, command);
    }

    private ReserveStockCommand.Item item(Product product, int quantity) {
        return new ReserveStockCommand.Item(product.getId(), quantity);
    }

    private Product product(int availableQuantity) {
        Product product = new Product();
        product.setId(UUID.randomUUID());
        product.setSku("SKU-" + product.getId());
        product.setName("Test product");
        product.setUnitPrice(new BigDecimal("1.00"));
        product.setCurrency("EUR");
        product.setAvailableQuantity(availableQuantity);
        return product;
    }
}
