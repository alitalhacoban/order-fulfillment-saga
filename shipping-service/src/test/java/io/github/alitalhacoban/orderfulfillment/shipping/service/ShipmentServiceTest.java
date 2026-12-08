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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ShipmentServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-08T10:15:30Z");
    private static final UUID ORDER_ID = UUID.randomUUID();
    private static final UUID CORRELATION_ID = UUID.randomUUID();
    private static final int MAX_ITEMS = 10;

    @Mock
    private ShipmentRepository shipmentRepository;

    @Mock
    private OutboxWriter outboxWriter;

    private ShipmentService shipmentService;

    @BeforeEach
    void setUp() {
        shipmentService = new ShipmentService(
                shipmentRepository, outboxWriter, Clock.fixed(NOW, ZoneOffset.UTC), MAX_ITEMS);
    }

    @Test
    void create_withinLimit_savesShipmentAndWritesShipmentCreatedReply() {
        when(shipmentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.empty());
        when(shipmentRepository.save(any(Shipment.class))).thenAnswer(invocation -> invocation.getArgument(0));

        shipmentService.create(envelope(command(item(3), item(2))));

        Shipment saved = captureSavedShipment();
        assertThat(saved.getOrderId()).isEqualTo(ORDER_ID);
        assertThat(saved.getCreatedAt()).isEqualTo(NOW);
        assertThat(saved.getTrackingNumber()).matches("SHP-[0-9A-F]{12}");
        MessageEnvelope<?> reply = captureReply(Topics.SHIPPING_SHIPMENT_CREATED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(ShipmentCreated.EVENT_TYPE);
        assertThat(reply.metadata().correlationId()).isEqualTo(CORRELATION_ID);
        assertThat(reply.metadata().occurredAt()).isEqualTo(NOW);
        assertThat(reply.payload()).isEqualTo(new ShipmentCreated(ORDER_ID, saved.getTrackingNumber()));
    }

    @Test
    void create_exactlyAtLimit_createsShipment() {
        when(shipmentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.empty());
        when(shipmentRepository.save(any(Shipment.class))).thenAnswer(invocation -> invocation.getArgument(0));

        shipmentService.create(envelope(command(item(6), item(4))));

        captureSavedShipment();
        assertThat(captureReply(Topics.SHIPPING_SHIPMENT_CREATED_REPLY).payload())
                .isInstanceOf(ShipmentCreated.class);
    }

    @Test
    void create_exceedsLimit_writesShipmentFailedReplyWithoutSaving() {
        when(shipmentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.empty());

        shipmentService.create(envelope(command(item(6), item(5))));

        verify(shipmentRepository, never()).save(any());
        MessageEnvelope<?> reply = captureReply(Topics.SHIPPING_SHIPMENT_FAILED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(ShipmentFailed.EVENT_TYPE);
        assertThat(reply.metadata().correlationId()).isEqualTo(CORRELATION_ID);
        assertThat(reply.payload())
                .isEqualTo(new ShipmentFailed(ORDER_ID, ShipmentFailed.Reason.CAPACITY_EXCEEDED));
    }

    @Test
    void create_existingShipment_repliesWithSameTrackingNumberWithoutSaving() {
        Shipment existing = Shipment.create(ORDER_ID, "SHP-0123456789AB", NOW);
        when(shipmentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.of(existing));

        shipmentService.create(envelope(command(item(1))));

        verify(shipmentRepository, never()).save(any());
        assertThat(captureReply(Topics.SHIPPING_SHIPMENT_CREATED_REPLY).payload())
                .isEqualTo(new ShipmentCreated(ORDER_ID, "SHP-0123456789AB"));
    }

    @ParameterizedTest
    @MethodSource("invalidCommands")
    void create_invalidCommand_throwsInvalidMessageException(CreateShipmentCommand command) {
        assertThatThrownBy(() -> shipmentService.create(envelope(command)))
                .isInstanceOf(InvalidMessageException.class);

        verifyNoInteractions(shipmentRepository, outboxWriter);
    }

    @Test
    void cancel_activeShipment_setsCancelledAtAndWritesShipmentCancelledReply() {
        Shipment shipment = Shipment.create(ORDER_ID, "SHP-0123456789AB", NOW.minusSeconds(60));
        when(shipmentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.of(shipment));

        shipmentService.cancel(cancelEnvelope(new CancelShipmentCommand(ORDER_ID)));

        assertThat(shipment.getCancelledAt()).isEqualTo(NOW);
        MessageEnvelope<?> reply = captureReply(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY);
        assertThat(reply.metadata().eventType()).isEqualTo(ShipmentCancelled.EVENT_TYPE);
        assertThat(reply.metadata().correlationId()).isEqualTo(CORRELATION_ID);
        assertThat(reply.metadata().occurredAt()).isEqualTo(NOW);
        assertThat(reply.payload()).isEqualTo(new ShipmentCancelled(ORDER_ID));
    }

    @Test
    void cancel_alreadyCancelled_keepsCancelledAtAndRepliesCancelled() {
        Instant cancelledAt = NOW.minusSeconds(30);
        Shipment shipment = Shipment.create(ORDER_ID, "SHP-0123456789AB", NOW.minusSeconds(60));
        shipment.cancel(cancelledAt);
        when(shipmentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.of(shipment));

        shipmentService.cancel(cancelEnvelope(new CancelShipmentCommand(ORDER_ID)));

        assertThat(shipment.getCancelledAt()).isEqualTo(cancelledAt);
        assertThat(captureReply(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY).payload())
                .isEqualTo(new ShipmentCancelled(ORDER_ID));
    }

    @Test
    void cancel_noShipment_repliesCancelledWithoutChanges() {
        when(shipmentRepository.findWithLockByOrderId(ORDER_ID)).thenReturn(Optional.empty());

        shipmentService.cancel(cancelEnvelope(new CancelShipmentCommand(ORDER_ID)));

        verify(shipmentRepository, never()).save(any());
        assertThat(captureReply(Topics.SHIPPING_SHIPMENT_CANCELLED_REPLY).payload())
                .isEqualTo(new ShipmentCancelled(ORDER_ID));
    }

    @Test
    void cancel_nullOrderId_throwsInvalidMessageException() {
        assertThatThrownBy(() -> shipmentService.cancel(cancelEnvelope(new CancelShipmentCommand(null))))
                .isInstanceOf(InvalidMessageException.class);

        verifyNoInteractions(shipmentRepository, outboxWriter);
    }

    static Stream<Arguments> invalidCommands() {
        UUID productId = UUID.randomUUID();
        return Stream.of(
                Arguments.of(new CreateShipmentCommand(null, List.of(item(1)))),
                Arguments.of(new CreateShipmentCommand(ORDER_ID, null)),
                Arguments.of(new CreateShipmentCommand(ORDER_ID, List.of())),
                Arguments.of(command(new CreateShipmentCommand.Item(null, 1))),
                Arguments.of(command(new CreateShipmentCommand.Item(productId, null))),
                Arguments.of(command(new CreateShipmentCommand.Item(productId, 0))),
                Arguments.of(command(
                        new CreateShipmentCommand.Item(productId, 1), new CreateShipmentCommand.Item(productId, 2))));
    }

    private static CreateShipmentCommand command(CreateShipmentCommand.Item... items) {
        return new CreateShipmentCommand(ORDER_ID, Arrays.asList(items));
    }

    private static CreateShipmentCommand.Item item(int quantity) {
        return new CreateShipmentCommand.Item(UUID.randomUUID(), quantity);
    }

    private MessageEnvelope<CreateShipmentCommand> envelope(CreateShipmentCommand command) {
        MessageMetadata metadata = new MessageMetadata(
                UUID.randomUUID(), CORRELATION_ID, CreateShipmentCommand.EVENT_TYPE, NOW);
        return new MessageEnvelope<>(metadata, command);
    }

    private MessageEnvelope<CancelShipmentCommand> cancelEnvelope(CancelShipmentCommand command) {
        MessageMetadata metadata = new MessageMetadata(
                UUID.randomUUID(), CORRELATION_ID, CancelShipmentCommand.EVENT_TYPE, NOW);
        return new MessageEnvelope<>(metadata, command);
    }

    private Shipment captureSavedShipment() {
        ArgumentCaptor<Shipment> captor = ArgumentCaptor.forClass(Shipment.class);
        verify(shipmentRepository).save(captor.capture());
        return captor.getValue();
    }

    private MessageEnvelope<?> captureReply(String topic) {
        ArgumentCaptor<MessageEnvelope<?>> captor = ArgumentCaptor.captor();
        verify(outboxWriter).save(eq(topic), eq("Order"), eq(ORDER_ID), captor.capture());
        return captor.getValue();
    }
}
