package io.github.alitalhacoban.orderfulfillment.inventory.service;

import io.github.alitalhacoban.orderfulfillment.inventory.dto.ProductResponse;
import io.github.alitalhacoban.orderfulfillment.inventory.mapper.ProductMapper;
import io.github.alitalhacoban.orderfulfillment.inventory.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class ProductService {

    private final ProductRepository productRepository;
    private final ProductMapper productMapper;

    @Transactional(readOnly = true)
    public Page<ProductResponse> listProducts(Pageable pageable) {
        return productRepository.findAll(pageable).map(productMapper::toResponse);
    }
}
