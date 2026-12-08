package io.github.alitalhacoban.orderfulfillment.inventory.grpc;

import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsRequest;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsResponse;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.Product;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.ProductServiceGrpc;
import io.github.alitalhacoban.orderfulfillment.inventory.TestcontainersConfiguration;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.AutoConfigureTestGrpcTransport;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.grpc.client.GrpcChannelFactory;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

@Import(TestcontainersConfiguration.class)
@AutoConfigureTestGrpcTransport
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class ProductGrpcIntegrationTest {

    private static final String KEYBOARD_ID = "22222222-2222-2222-2222-222222222222";
    private static final String WEBCAM_ID = "66666666-6666-6666-6666-666666666666";

    @Autowired
    private GrpcChannelFactory channelFactory;

    private ProductServiceGrpc.ProductServiceBlockingStub stub;

    @BeforeEach
    void setUp() {
        stub = ProductServiceGrpc.newBlockingStub(channelFactory.createChannel("inventory"));
    }

    @Test
    void getProducts_seededProducts_returnsPriceCurrencyAndStock() {
        GetProductsResponse response = stub.getProducts(GetProductsRequest.newBuilder()
                .addProductIds(KEYBOARD_ID)
                .addProductIds(WEBCAM_ID)
                .addProductIds(UUID.randomUUID().toString())
                .build());

        assertThat(response.getProductsList())
                .extracting(Product::getId, Product::getUnitPrice, Product::getCurrency, Product::getAvailableQuantity)
                .containsExactlyInAnyOrder(
                        tuple(KEYBOARD_ID, "10.50", "EUR", 100),
                        tuple(WEBCAM_ID, "39.00", "EUR", 0));
    }

    @Test
    void getProducts_invalidUuid_returnsInvalidArgument() {
        GetProductsRequest request = GetProductsRequest.newBuilder().addProductIds("not-a-uuid").build();

        assertThatThrownBy(() -> stub.getProducts(request))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(Status.fromThrowable(ex).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }
}
