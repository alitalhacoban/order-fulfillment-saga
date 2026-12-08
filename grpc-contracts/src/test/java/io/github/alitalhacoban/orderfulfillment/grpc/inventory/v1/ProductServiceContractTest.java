package io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.MethodDescriptor;
import io.grpc.ServiceDescriptor;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

class ProductServiceContractTest {

    private static final String KEYBOARD_ID = "22222222-2222-2222-2222-222222222222";

    @Test
    void getProducts_serializedRequestAndResponse_roundTripsUnchanged() throws InvalidProtocolBufferException {
        GetProductsRequest request = GetProductsRequest.newBuilder()
                .addProductIds(KEYBOARD_ID)
                .build();
        GetProductsResponse response = GetProductsResponse.newBuilder()
                .addProducts(Product.newBuilder()
                        .setId(KEYBOARD_ID)
                        .setUnitPrice("10.50")
                        .setCurrency("EUR")
                        .setAvailableQuantity(100))
                .build();

        GetProductsRequest parsedRequest = GetProductsRequest.parseFrom(request.toByteArray());
        GetProductsResponse parsedResponse = GetProductsResponse.parseFrom(response.toByteArray());

        assertThat(parsedRequest).isEqualTo(request);
        assertThat(parsedResponse).isEqualTo(response);
        assertThat(new BigDecimal(parsedResponse.getProducts(0).getUnitPrice())).isEqualByComparingTo("10.50");
    }

    @Test
    void getServiceDescriptor_productService_exposesGetProductsMethod() {
        ServiceDescriptor descriptor = ProductServiceGrpc.getServiceDescriptor();

        assertThat(descriptor.getName()).isEqualTo("orderfulfillment.inventory.v1.ProductService");
        assertThat(descriptor.getMethods())
                .extracting(MethodDescriptor::getFullMethodName)
                .containsExactly("orderfulfillment.inventory.v1.ProductService/GetProducts");
        assertThat(ProductServiceGrpc.getGetProductsMethod().getType()).isEqualTo(MethodDescriptor.MethodType.UNARY);
    }
}
