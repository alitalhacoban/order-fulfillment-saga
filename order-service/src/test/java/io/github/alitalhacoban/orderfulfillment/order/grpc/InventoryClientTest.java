package io.github.alitalhacoban.orderfulfillment.order.grpc;

import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsRequest;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsResponse;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.Product;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.ProductServiceGrpc;
import io.github.alitalhacoban.orderfulfillment.order.exception.InventoryUnavailableException;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InventoryClientTest {

    private final FakeProductService productService = new FakeProductService();

    private Server server;
    private ManagedChannel channel;
    private InventoryClient inventoryClient;

    @BeforeEach
    void setUp() throws IOException {
        String serverName = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(serverName).directExecutor().addService(productService).build().start();
        channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
        inventoryClient = new InventoryClient(ProductServiceGrpc.newBlockingStub(channel));
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Test
    void getProducts_productsFound_returnsProductsById() {
        UUID keyboardId = UUID.randomUUID();
        UUID unknownId = UUID.randomUUID();
        productService.respondWith(Product.newBuilder()
                .setId(keyboardId.toString())
                .setUnitPrice("10.50")
                .setCurrency("EUR")
                .setAvailableQuantity(100)
                .build());

        Map<UUID, InventoryProduct> products = inventoryClient.getProducts(List.of(keyboardId, unknownId));

        assertThat(products).containsExactly(
                Map.entry(keyboardId, new InventoryProduct(keyboardId, new BigDecimal("10.50"), "EUR", 100)));
        assertThat(productService.lastRequest.getProductIdsList())
                .containsExactly(keyboardId.toString(), unknownId.toString());
    }

    @Test
    void getProducts_anyCall_setsTwoSecondDeadline() {
        inventoryClient.getProducts(List.of(UUID.randomUUID()));

        assertThat(productService.lastDeadline).isNotNull();
        assertThat(productService.lastDeadline.timeRemaining(TimeUnit.MILLISECONDS)).isBetween(1L, 2000L);
    }

    @Test
    void getProducts_serverDown_throwsInventoryUnavailableException() {
        server.shutdownNow();

        assertThatThrownBy(() -> inventoryClient.getProducts(List.of(UUID.randomUUID())))
                .isInstanceOf(InventoryUnavailableException.class)
                .hasCauseInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void getProducts_deadlineExceeded_throwsInventoryUnavailableException() {
        productService.failWith(Status.DEADLINE_EXCEEDED);

        assertThatThrownBy(() -> inventoryClient.getProducts(List.of(UUID.randomUUID())))
                .isInstanceOf(InventoryUnavailableException.class);
    }

    @Test
    void getProducts_invalidArgument_propagatesStatusRuntimeException() {
        productService.failWith(Status.INVALID_ARGUMENT);

        assertThatThrownBy(() -> inventoryClient.getProducts(List.of(UUID.randomUUID())))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(Status.fromThrowable(ex).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    private static class FakeProductService extends ProductServiceGrpc.ProductServiceImplBase {

        private List<Product> products = List.of();
        private Status failure;
        private GetProductsRequest lastRequest;
        private Deadline lastDeadline;

        void respondWith(Product... products) {
            this.products = List.of(products);
        }

        void failWith(Status failure) {
            this.failure = failure;
        }

        @Override
        public void getProducts(GetProductsRequest request, StreamObserver<GetProductsResponse> responseObserver) {
            lastRequest = request;
            lastDeadline = Context.current().getDeadline();
            if (failure != null) {
                responseObserver.onError(failure.asRuntimeException());
                return;
            }
            responseObserver.onNext(GetProductsResponse.newBuilder().addAllProducts(products).build());
            responseObserver.onCompleted();
        }
    }
}
