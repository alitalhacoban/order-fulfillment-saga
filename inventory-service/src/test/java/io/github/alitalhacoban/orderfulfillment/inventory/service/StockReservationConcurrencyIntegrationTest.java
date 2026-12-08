package io.github.alitalhacoban.orderfulfillment.inventory.service;

import io.github.alitalhacoban.orderfulfillment.common.events.MessageEnvelope;
import io.github.alitalhacoban.orderfulfillment.common.events.MessageMetadata;
import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.common.events.command.ReserveStockCommand;
import io.github.alitalhacoban.orderfulfillment.common.events.reply.StockReservationFailed;
import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.OutboxMessage;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.StockReservation;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.OutboxMessageRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.ProductRepository;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.StockReservationRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class StockReservationConcurrencyIntegrationTest {

    private static final int THREAD_COUNT = 10;

    @Autowired
    private StockReservationService stockReservationService;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private StockReservationRepository stockReservationRepository;

    @Autowired
    private OutboxMessageRepository outboxMessageRepository;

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
    void reserve_parallelOrdersExceedingStock_neverOversells() throws Exception {
        Product product = createProduct(10);
        List<ReserveStockCommand> commands = IntStream.range(0, 20)
                .mapToObj(i -> new ReserveStockCommand(UUID.randomUUID(), List.of(
                        new ReserveStockCommand.Item(product.getId(), 1))))
                .toList();

        reserveInParallel(commands);

        Set<UUID> orderIds = orderIdsOf(commands);
        List<OutboxMessage> replies = repliesOf(orderIds);
        assertThat(replies).hasSize(20);
        Set<UUID> reservedOrderIds = replies.stream()
                .filter(reply -> reply.getTopic().equals(Topics.INVENTORY_STOCK_RESERVED_REPLY))
                .map(OutboxMessage::getAggregateId)
                .collect(Collectors.toSet());
        List<OutboxMessage> failedReplies = replies.stream()
                .filter(reply -> reply.getTopic().equals(Topics.INVENTORY_STOCK_RESERVATION_FAILED_REPLY))
                .toList();
        assertThat(reservedOrderIds).hasSize(10);
        assertThat(failedReplies).hasSize(10)
                .allSatisfy(reply -> assertThat(jsonMapper.readValue(reply.getPayload(), StockReservationFailed.class)
                        .reason()).isEqualTo(StockReservationFailed.Reason.INSUFFICIENT_STOCK));
        assertThat(availableQuantity(product)).isZero();
        List<StockReservation> reservations = reservationsOf(orderIds);
        assertThat(reservations).extracting(StockReservation::getQuantity).containsOnly(1).hasSize(10);
        assertThat(reservations).extracting(StockReservation::getOrderId)
                .containsExactlyInAnyOrderElementsOf(reservedOrderIds);
    }

    @Test
    void reserve_parallelOrdersLockingProductsInReverseOrder_completeWithoutDeadlock() throws Exception {
        Product keyboard = createProduct(100);
        Product mouse = createProduct(100);
        List<ReserveStockCommand> commands = IntStream.range(0, 20)
                .mapToObj(i -> {
                    ReserveStockCommand.Item keyboardItem = new ReserveStockCommand.Item(keyboard.getId(), 1);
                    ReserveStockCommand.Item mouseItem = new ReserveStockCommand.Item(mouse.getId(), 1);
                    List<ReserveStockCommand.Item> items = i % 2 == 0
                            ? List.of(keyboardItem, mouseItem)
                            : List.of(mouseItem, keyboardItem);
                    return new ReserveStockCommand(UUID.randomUUID(), items);
                })
                .toList();

        reserveInParallel(commands);

        assertThat(repliesOf(orderIdsOf(commands)))
                .hasSize(20)
                .extracting(OutboxMessage::getTopic)
                .containsOnly(Topics.INVENTORY_STOCK_RESERVED_REPLY);
        assertThat(availableQuantity(keyboard)).isEqualTo(80);
        assertThat(availableQuantity(mouse)).isEqualTo(80);
        assertThat(reservationsOf(orderIdsOf(commands))).hasSize(40);
    }

    private void reserveInParallel(List<ReserveStockCommand> commands) throws Exception {
        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        try {
            List<Future<?>> futures = commands.stream()
                    .<Future<?>>map(command -> executor.submit(() -> {
                        startGate.await();
                        stockReservationService.reserve(envelope(command));
                        return null;
                    }))
                    .toList();
            startGate.countDown();
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private MessageEnvelope<ReserveStockCommand> envelope(ReserveStockCommand command) {
        MessageMetadata metadata = MessageMetadata.create(
                command.orderId(), ReserveStockCommand.EVENT_TYPE, Clock.systemUTC());
        return new MessageEnvelope<>(metadata, command);
    }

    private Set<UUID> orderIdsOf(List<ReserveStockCommand> commands) {
        return commands.stream().map(ReserveStockCommand::orderId).collect(Collectors.toSet());
    }

    private List<OutboxMessage> repliesOf(Set<UUID> orderIds) {
        return outboxMessageRepository.findAll().stream()
                .filter(message -> orderIds.contains(message.getCorrelationId()))
                .toList();
    }

    private List<StockReservation> reservationsOf(Set<UUID> orderIds) {
        return stockReservationRepository.findAll().stream()
                .filter(reservation -> orderIds.contains(reservation.getOrderId()))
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
}
