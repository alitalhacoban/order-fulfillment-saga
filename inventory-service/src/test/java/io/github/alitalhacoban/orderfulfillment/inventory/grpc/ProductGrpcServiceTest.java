package io.github.alitalhacoban.orderfulfillment.inventory.grpc;

import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsRequest;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsResponse;
import io.github.alitalhacoban.orderfulfillment.inventory.entity.Product;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.ProductMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.service.ProductService;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductGrpcServiceTest {

    @Mock
    private ProductService productService;

    @Mock
    private StreamObserver<GetProductsResponse> responseObserver;

    private ProductGrpcService productGrpcService;

    @BeforeEach
    void setUp() {
        productGrpcService = new ProductGrpcService(productService, new ProductMapper());
    }

    @Test
    void getProducts_knownIds_returnsProducts() {
        Product keyboard = product(new BigDecimal("10.50"), 100);
        when(productService.findProducts(List.of(keyboard.getId()))).thenReturn(List.of(keyboard));

        productGrpcService.getProducts(request(keyboard.getId().toString()), responseObserver);

        GetProductsResponse response = capturedResponse();
        assertThat(response.getProductsList()).hasSize(1);
        assertThat(response.getProducts(0).getId()).isEqualTo(keyboard.getId().toString());
        assertThat(response.getProducts(0).getUnitPrice()).isEqualTo("10.50");
        assertThat(response.getProducts(0).getCurrency()).isEqualTo("EUR");
        assertThat(response.getProducts(0).getAvailableQuantity()).isEqualTo(100);
        verify(responseObserver).onCompleted();
    }

    @Test
    void getProducts_unknownId_returnsOnlyFound() {
        Product keyboard = product(new BigDecimal("10.50"), 100);
        UUID unknownId = UUID.randomUUID();
        when(productService.findProducts(List.of(keyboard.getId(), unknownId))).thenReturn(List.of(keyboard));

        productGrpcService.getProducts(request(keyboard.getId().toString(), unknownId.toString()), responseObserver);

        assertThat(capturedResponse().getProductsList())
                .extracting(io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.Product::getId)
                .containsExactly(keyboard.getId().toString());
        verify(responseObserver).onCompleted();
    }

    @Test
    void getProducts_invalidUuid_returnsInvalidArgument() {
        productGrpcService.getProducts(request("not-a-uuid"), responseObserver);

        ArgumentCaptor<Throwable> error = ArgumentCaptor.forClass(Throwable.class);
        verify(responseObserver).onError(error.capture());
        assertThat(error.getValue()).isInstanceOf(StatusRuntimeException.class);
        assertThat(Status.fromThrowable(error.getValue()).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        verify(responseObserver, never()).onNext(any());
        verifyNoInteractions(productService);
    }

    private GetProductsRequest request(String... productIds) {
        return GetProductsRequest.newBuilder().addAllProductIds(List.of(productIds)).build();
    }

    private GetProductsResponse capturedResponse() {
        ArgumentCaptor<GetProductsResponse> response = ArgumentCaptor.forClass(GetProductsResponse.class);
        verify(responseObserver).onNext(response.capture());
        return response.getValue();
    }

    private Product product(BigDecimal unitPrice, int availableQuantity) {
        Product product = new Product();
        product.setId(UUID.randomUUID());
        product.setSku("SKU-KEYBOARD");
        product.setName("Mechanical Keyboard");
        product.setUnitPrice(unitPrice);
        product.setCurrency("EUR");
        product.setAvailableQuantity(availableQuantity);
        return product;
    }
}
