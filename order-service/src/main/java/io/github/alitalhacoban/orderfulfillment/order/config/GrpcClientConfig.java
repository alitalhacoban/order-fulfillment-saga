package io.github.alitalhacoban.orderfulfillment.order.config;

import io.github.alitalhacoban.orderfulfillment.grpc.inventory.v1.ProductServiceGrpc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.grpc.client.GrpcChannelFactory;

@Configuration(proxyBeanMethods = false)
public class GrpcClientConfig {

    @Bean
    ProductServiceGrpc.ProductServiceBlockingStub productServiceStub(GrpcChannelFactory channelFactory) {
        return ProductServiceGrpc.newBlockingStub(channelFactory.createChannel("inventory"));
    }
}
