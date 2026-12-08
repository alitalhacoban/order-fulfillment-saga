package io.github.alitalhacoban.orderfulfillment.payment.repository;

import io.github.alitalhacoban.orderfulfillment.payment.TestcontainersConfiguration;
import io.github.alitalhacoban.orderfulfillment.payment.entity.Payment;
import io.github.alitalhacoban.orderfulfillment.payment.entity.PaymentStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class PaymentRepositoryIntegrationTest {

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        paymentRepository.deleteAll();
    }

    @Test
    void liquibase_onStartup_createsPaymentTable() {
        List<String> columns = jdbcTemplate.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'payment'",
                String.class);

        assertThat(columns).containsExactlyInAnyOrder(
                "id", "order_id", "amount", "currency", "status", "version", "created_at", "refunded_at");
    }

    @Test
    void save_newPayment_persistsAndFindsByOrderId() {
        Payment payment = paymentRepository.saveAndFlush(payment(UUID.randomUUID(), new BigDecimal("26.00")));

        Payment found = paymentRepository.findByOrderId(payment.getOrderId()).orElseThrow();

        assertThat(found.getId()).isEqualTo(payment.getId());
        assertThat(found.getAmount()).isEqualByComparingTo("26.00");
        assertThat(found.getCurrency()).isEqualTo("EUR");
        assertThat(found.getStatus()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(found.getVersion()).isZero();
    }

    @Test
    void findByOrderId_unknownOrder_returnsEmpty() {
        assertThat(paymentRepository.findByOrderId(UUID.randomUUID())).isEmpty();
    }

    @Test
    void save_secondPaymentForSameOrder_violatesUniqueConstraint() {
        UUID orderId = UUID.randomUUID();
        paymentRepository.saveAndFlush(payment(orderId, new BigDecimal("26.00")));

        assertThatThrownBy(() -> paymentRepository.saveAndFlush(payment(orderId, new BigDecimal("26.00"))))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void save_nonPositiveAmount_violatesCheckConstraint() {
        assertThatThrownBy(() -> paymentRepository.saveAndFlush(payment(UUID.randomUUID(), BigDecimal.ZERO)))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    private Payment payment(UUID orderId, BigDecimal amount) {
        return Payment.create(orderId, amount, "EUR", PaymentStatus.APPROVED,
                Instant.now().truncatedTo(ChronoUnit.MICROS));
    }
}
