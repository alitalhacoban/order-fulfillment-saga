package io.github.alitalhacoban.orderfulfillment.shipping.messaging;

import io.github.alitalhacoban.orderfulfillment.common.events.Topics;
import io.github.alitalhacoban.orderfulfillment.shipping.TestcontainersConfiguration;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import({TestcontainersConfiguration.class, DeadLetterIntegrationTest.TopicConfiguration.class})
@SpringBootTest(properties = "outbox.publisher.enabled=false")
class DeadLetterIntegrationTest {

    private static final String DEAD_LETTER_TOPIC = Topics.SHIPPING_CREATE_SHIPMENT_COMMAND + "-dlt";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ConsumerFactory<String, String> consumerFactory;

    @Test
    void onMessage_missingHeaders_publishesRecordToDeadLetterTopic() throws Exception {
        String key = UUID.randomUUID().toString();
        kafkaTemplate.send(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND, key, "{}").get(10, TimeUnit.SECONDS);

        ConsumerRecord<String, String> deadLetter = awaitDeadLetter(key);

        assertThat(deadLetter.value()).isEqualTo("{}");
        assertThat(header(deadLetter, KafkaHeaders.DLT_ORIGINAL_TOPIC))
                .isEqualTo(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND);
        assertThat(header(deadLetter, KafkaHeaders.DLT_EXCEPTION_STACKTRACE))
                .contains("InvalidMessageException");
    }

    private ConsumerRecord<String, String> awaitDeadLetter(String key) {
        try (Consumer<String, String> consumer =
                     consumerFactory.createConsumer("dead-letter-test-" + UUID.randomUUID(), null)) {
            consumer.subscribe(List.of(DEAD_LETTER_TOPIC));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key())) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("No dead letter with key " + key + " on " + DEAD_LETTER_TOPIC);
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicConfiguration {

        @Bean
        NewTopic createShipmentCommandTopic() {
            return TopicBuilder.name(Topics.SHIPPING_CREATE_SHIPMENT_COMMAND).partitions(3).replicas(1).build();
        }
    }
}
