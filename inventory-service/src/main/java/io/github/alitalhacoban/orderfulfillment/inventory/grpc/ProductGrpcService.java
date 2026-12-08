package io.github.alitalhacoban.orderfulfillment.inventory.grpc;

import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsRequest;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.GetProductsResponse;
import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.ProductServiceGrpc;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.ProductMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.service.ProductService;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class ProductGrpcService extends ProductServiceGrpc.ProductServiceImplBase {

    private final ProductService productService;
    private final ProductMapper productMapper;

    @Override
    public void getProducts(GetProductsRequest request, StreamObserver<GetProductsResponse> responseObserver) {
        List<UUID> productIds = new ArrayList<>();
        for (String productId : request.getProductIdsList()) {
            try {
                productIds.add(UUID.fromString(productId));
            } catch (IllegalArgumentException ex) {
                responseObserver.onError(Status.INVALID_ARGUMENT
                        .withDescription("Invalid product id: " + productId)
                        .asRuntimeException());
                return;
            }
        }
        GetProductsResponse response = GetProductsResponse.newBuilder()
                .addAllProducts(productService.findProducts(productIds).stream()
                        .map(productMapper::toGrpcProduct)
                        .toList())
                .build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
